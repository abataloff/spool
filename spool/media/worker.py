"""Выкачка вложений из очереди media_files.

Зачем отдельный воркер: в архиве от вложения остаётся только описание с
file_id, а он не вечен - через год текст будет на месте, а картинки по нему
уже не достать. Коллектор качать не может, иначе поллинг вставал бы на каждом
файле, поэтому вложения ставятся в очередь, а файлы тянет этот процесс.

Устройство - как в outbox: в SQLite нет SELECT ... FOR UPDATE SKIP LOCKED,
поэтому запись «арендуется» атомарным UPDATE (pending -> downloading), а сама
закачка идёт уже вне транзакции. Это не стилистика: писатель в SQLite один на
всю базу, и открытая на время закачки транзакция заблокировала бы коллектор,
API и outbox на всё время скачивания - секунды на каждый файл.
"""

import asyncio
import logging
import mimetypes
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

import aiosqlite

from spool import repository
from spool.collector import build_sources
from spool.config import settings
from spool.db import connect, transaction
from spool.migrate import ensure_schema
from spool.sources.base import Source
from spool.sources.telegram.client import FileTooLargeError, TelegramError

log = logging.getLogger(__name__)

BATCH_SIZE = 10

# Сколько запись может числиться в downloading, прежде чем считать аренду
# протухшей. Заметно больше самой долгой закачки: 20 МБ (потолок Bot API) с
# учётом внутренних повторов клиента укладываются в единицы минут.
DOWNLOADING_LEASE = timedelta(minutes=15)

# Как часто перепроверять протухшие аренды на ходу. Одной проверки на старте не
# хватает: воркер, убитый через десять секунд после аренды, поднимается
# быстрее, чем истекает DOWNLOADING_LEASE, - на старте запись ещё «свежая», и
# без повторной проверки она осталась бы в downloading навсегда. Ровно эта
# регрессия чинилась в outbox как issue #3.
STALE_CHECK_INTERVAL = 60.0

# Расширение по типу вложения - на случай, когда mime_type не пришёл. У photo,
# sticker и video_note Telegram его не присылает вовсе, но формат у них
# фиксированный, так что угадывать нечего.
TYPE_EXTENSIONS = {
    "photo": ".jpg",
    "voice": ".ogg",
    "video": ".mp4",
    "video_note": ".mp4",
    "animation": ".mp4",
    "sticker": ".webp",
}

# Точечные поправки к таблице mimetypes: для audio/ogg она отдаёт .oga, а
# голосовые Telegram везде известны как .ogg - файл с чужим расширением не
# откроется двойным щелчком, ради чего расширение и нужно.
MIME_EXTENSIONS = {
    "audio/ogg": ".ogg",
}

# Символы, из которых состоит file_unique_id (Telegram отдаёт base64url).
# Всё остальное вычищаем: id попадает в имя файла, и точка или слэш из чужого
# источника увели бы запись из каталога медиа куда угодно.
_SAFE_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
)


def guess_extension(mime_type: str | None, media_type: str | None) -> str:
    """Расширение файла: по mime_type, иначе по типу вложения, иначе никакого.

    Пустая строка - нормальный результат: расширение нужно людям и просмотрщикам,
    а не сервису, и выдумывать его наугад хуже, чем оставить файл без него.
    """
    if mime_type:
        mime = mime_type.split(";")[0].strip().lower()
        if mime in MIME_EXTENSIONS:
            return MIME_EXTENSIONS[mime]
        guessed = mimetypes.guess_extension(mime)
        if guessed:
            return guessed
    return TYPE_EXTENSIONS.get(media_type or "", "")


def relative_path(file_unique_id: str, mime_type: str | None, media_type: str | None) -> Path:
    """Путь файла относительно каталога медиа: <xx>/<file_unique_id><расширение>.

    Шардирование по первым двум символам file_unique_id - не украшение: без
    него в одном каталоге со временем окажутся десятки тысяч файлов, что плохо
    и для файловой системы, и для любой утилиты, которая по нему пройдётся.

    Относительный, а не абсолютный: именно он уходит в БД (см. store_result).
    """
    safe = "".join(ch if ch in _SAFE_CHARS else "_" for ch in file_unique_id)
    # id теоретически может оказаться короче двух символов - тогда каталог
    # дополняем, иначе шардирование развалится на пустое имя.
    shard = (safe + "__")[:2]
    return Path(shard) / f"{safe}{guess_extension(mime_type, media_type)}"


def media_root() -> Path:
    return settings.media_root


async def _requeue_stale_logged(conn: aiosqlite.Connection) -> None:
    async with transaction(conn):
        requeued, failed = await repository.requeue_stale_media(conn, DOWNLOADING_LEASE)
    if requeued:
        log.warning("Возвращено в очередь после протухшей аренды: %s", requeued)
    if failed:
        log.error("Помечено failed, аренда протухала слишком много раз: %s", failed)


async def _claim_batch(conn: aiosqlite.Connection, limit: int = BATCH_SIZE) -> list[dict[str, Any]]:
    async with transaction(conn):
        return await repository.claim_media_batch(conn, limit)


async def _record_done(
    conn: aiosqlite.Connection, row: dict[str, Any], local_path: Path, size: int
) -> None:
    # В БД уходит путь ОТНОСИТЕЛЬНО settings.media_dir. Абсолютный привязал бы
    # архив к машине: перенос каталога (или тот же архив, смонтированный в
    # контейнер по другому пути) сломал бы разом все ссылки на файлы.
    async with transaction(conn):
        await repository.mark_media_done(conn, row["id"], local_path.as_posix(), size)


async def _record_failure(
    conn: aiosqlite.Connection, row: dict[str, Any], error: str, retry: bool
) -> None:
    async with transaction(conn):
        await repository.mark_media_failed(conn, row["id"], row["attempts"], error, retry)


async def _download(row: dict[str, Any], source: Source, destination: Path) -> int:
    """Собственно закачка - единственное место, где воркер ходит в сеть."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    return await source.download_file(row["file_id"], destination, settings.media_max_size)


async def process_once(conn: aiosqlite.Connection, sources: dict[str, Source]) -> int:
    """Один проход: короткая транзакция «арендовать» -> сеть -> короткая «зафиксировать»."""
    downloaded = 0
    for row in await _claim_batch(conn):
        label = row.get("account_label")
        if label is None:
            # claim_media_batch не нашёл ни одного сообщения с этим файлом, а
            # file_id действителен только для конкретного бота: качать нечем.
            await _record_failure(
                conn, row, "Не найдено сообщение с этим файлом: неизвестно, чьим ботом качать",
                retry=False,
            )
            continue

        source = sources.get(label)
        if source is None:
            # Бота убрали из SPOOL_TELEGRAM_BOT_TOKENS. Ретрай тут ничего не
            # изменит: конфиг сам собой не поменяется, а в last_error видно,
            # какую метку вернуть, чтобы файлы догрузились.
            await _record_failure(conn, row, f"Нет источника с меткой {label}", retry=False)
            continue

        relative = relative_path(row["file_unique_id"], row["mime_type"], row["type"])
        destination = media_root() / relative
        try:
            size = await _download(row, source, destination)
        except FileTooLargeError as exc:
            # Наше собственное решение не тянуть файл дальше лимита - от
            # повтора он меньше не станет.
            log.warning("Файл #%s не влез в лимит: %s", row["id"], exc)
            await _record_failure(conn, row, str(exc), retry=False)
        except TelegramError as exc:
            # 4xx (кроме 429) - постоянная ошибка: файл удалён с серверов
            # Telegram или file_id протух. Для старых сообщений это штатный
            # исход, а не сбой: запись уходит в failed с понятной причиной,
            # чтобы не занимать очередь бесконечными повторами.
            retry = exc.code >= 500 or exc.code == 429
            error = str(exc) if retry else f"{exc}. Файл недоступен: удалён или file_id протух"
            log.warning("Не скачан #%s: %s", row["id"], error)
            await _record_failure(conn, row, error, retry=retry)
        except NotImplementedError as exc:
            # Источник в принципе не умеет качать файлы - повторять нечего.
            await _record_failure(conn, row, str(exc), retry=False)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Сетевые обрывы, таймауты, ошибки записи на диск - всё временное.
            log.exception("Сбой скачивания #%s", row["id"])
            await _record_failure(conn, row, str(exc), retry=True)
        else:
            await _record_done(conn, row, relative, size)
            downloaded += 1
            log.info("Скачан файл #%s -> %s (%s байт)", row["id"], relative.as_posix(), size)
    return downloaded


async def run() -> None:
    if not settings.media_enabled:
        # Крутиться вхолостую незачем: при выключенной выкачке коллектор и в
        # очередь ничего не ставит, так что воркеру нечего было бы делать.
        log.warning("Выкачка вложений выключена (SPOOL_MEDIA_ENABLED=false), воркер не запущен")
        return

    sources = {s.label: s for s in build_sources()}
    if not sources:
        raise SystemExit("Не настроен ни один источник: заполни SPOOL_TELEGRAM_BOT_TOKENS")

    log.info("Media-воркер запущен, источников: %s, каталог %s", len(sources), media_root())
    try:
        # Соединение одно на весь цикл: закачка идёт вне транзакций, так что
        # долгоживущее соединение ничего не блокирует.
        async with connect() as conn:
            # Забытый или недокаченный `spool migrate` иначе всплывает
            # невнятным «no such table» на первом же запросе, да ещё и в вечном
            # цикле перезапусков. Дублирует проверку из `spool ...` в cli.py:
            # эта страхует запуск воркера мимо CLI.
            await ensure_schema(conn)

            await _requeue_stale_logged(conn)
            last_stale_check = time.monotonic()

            while True:
                try:
                    # Отсчёт по часам, а не по числу итераций: частота итераций
                    # зависит от потока вложений и о прошедшем времени ничего
                    # не говорит. Каждую итерацию не проверяем - цикл крутится
                    # часто, а запрос по индексу всё равно не бесплатный.
                    if time.monotonic() - last_stale_check >= STALE_CHECK_INTERVAL:
                        last_stale_check = time.monotonic()
                        await _requeue_stale_logged(conn)

                    if await process_once(conn, sources) == 0:
                        await asyncio.sleep(settings.media_poll_interval)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("Ошибка в цикле выкачки, продолжаю")
                    await asyncio.sleep(settings.media_poll_interval)
    finally:
        for source in sources.values():
            await source.close()
