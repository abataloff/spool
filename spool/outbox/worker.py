"""Отправка исходящих.

Всё исходящее идёт через очередь, а не напрямую из потребителей: так на всех
один рейт-лимит, ретраи переживают падение, а отправленное попадает в ту же
историю сообщений, что и входящее - иначе диалог в архиве односторонний.

В SQLite нет SELECT ... FOR UPDATE SKIP LOCKED, поэтому запись «арендуется»:
атомарный UPDATE переводит её из pending в sending, и с этого момента другой
воркер её не увидит. Отправка идёт уже вне транзакции - HTTP-запрос к Telegram
внутри открытой транзакции заблокировал бы запись во всю базу на секунды.
"""

import asyncio
import logging
import math
import time
from collections import deque
from datetime import UTC, datetime, timedelta
from typing import Any

import aiosqlite

from spool import repository
from spool.collector import build_sources
from spool.config import settings
from spool.db import connect, now_db_time, to_db_time, transaction
from spool.migrate import ensure_schema
from spool.models import NormalizedMessage
from spool.sources.base import Source
from spool.sources.telegram.client import TelegramError

log = logging.getLogger(__name__)

# Bot API: не больше ~30 сообщений в секунду суммарно и 20 в минуту в одну группу.
# Держим заметный запас - штраф за превышение хуже, чем лишняя задержка.
GLOBAL_INTERVAL = 0.05

BATCH_SIZE = 10

# Второй лимит Bot API - на чат: 20 сообщений в минуту в одну группу.
CHAT_RATE_LIMIT = 20
CHAT_RATE_WINDOW = 60.0

# Оконный лимит нужен не каждому чату: 20/минуту у Telegram - это про группы, в
# личке потолок заметно выше. Основной сценарий spool - бот-ассистент в личке,
# и там окно только вредило бы: 21-е сообщение подряд откладывалось бы почти на
# минуту, не нарушая ни одного лимита. Держим список исключений, а не список
# ограничиваемых типов: незнакомый тип чата безопаснее придержать, лишняя
# задержка дешевле серии 429. Канал в исключения не попал сознательно - по
# лимитам он ведёт себя как группа, а поста в канал никто не ждёт в диалоге,
# так что здесь мы охотнее переплатим задержкой.
WINDOW_FREE_CHAT_TYPES = frozenset({"private"})

# Сколько запись может числиться в sending, прежде чем считать аренду протухшей.
# Заметно больше самой долгой отправки (таймаут HTTP-клиента - десятки секунд).
SENDING_LEASE = timedelta(minutes=5)

# Как часто перепроверять протухшие аренды на ходу. Одной проверки на старте не
# хватает: воркер, убитый через десять секунд после аренды, поднимается быстрее,
# чем истекает SENDING_LEASE, - на старте запись ещё «свежая», и без повторной
# проверки она осталась бы в sending навсегда.
STALE_CHECK_INTERVAL = 60.0


class ChatRateLimiter:
    """Скользящее окно отправок по каждому чату, в памяти процесса.

    Лимит на чат нельзя выдержать общей паузой между отправками: 20 сообщений в
    минуту в один чат мы упрёмся задолго до общего лимита в ~30 в секунду.

    Состояние живёт только в процессе и рестарт не переживает: контейнер
    поднимается за секунды, то есть в ту же минуту в тот же чат могут уйти ещё
    20 сообщений и мы кратковременно превысим лимит. Размен осознанный -
    последствие мягкое (429 и ретраи по нему уже есть), а хранить счётчики в БД
    значило бы лишнюю запись на каждую отправку.

    Ничего не знает про типы чатов: какие из них ограничивать - решает
    process_once, см. WINDOW_FREE_CHAT_TYPES.
    """

    def __init__(self, limit: int = CHAT_RATE_LIMIT, window: float = CHAT_RATE_WINDOW) -> None:
        self._limit = limit
        self._window = window
        # monotonic, а не wall clock: перевод часов не должен открывать лимит.
        self._sent: dict[int, deque[float]] = {}

    def retry_after(self, chat_id: int, now: float | None = None) -> float:
        """0.0, если чату можно слать прямо сейчас, иначе секунды до свободного слота."""
        now = time.monotonic() if now is None else now
        stamps = self._prune(chat_id, now)
        if len(stamps) < self._limit:
            return 0.0
        return max(0.0, stamps[0] + self._window - now)

    def record(self, chat_id: int, now: float | None = None) -> None:
        """Отмечает занятый слот чата."""
        now = time.monotonic() if now is None else now
        self._sent.setdefault(chat_id, deque()).append(now)

    def sweep(self, now: float | None = None) -> None:
        """Выбрасывает чаты, из которых давно не слали.

        Без этого словарь рос бы на каждый новый chat_id и не уменьшался никогда.
        """
        now = time.monotonic() if now is None else now
        for chat_id in list(self._sent):
            self._prune(chat_id, now)

    def _prune(self, chat_id: int, now: float) -> deque[float]:
        stamps = self._sent.get(chat_id)
        if stamps is None:
            return deque()
        while stamps and stamps[0] <= now - self._window:
            stamps.popleft()
        if not stamps:
            del self._sent[chat_id]
        return stamps


async def requeue_stale(conn: aiosqlite.Connection) -> tuple[int, int]:
    """Снимает протухшие аренды. Возвращает (вернули в pending, пометили failed).

    Воркер, убитый между арендой и фиксацией результата, оставляет запись в
    sending навсегда: снять её некому. У арендованной записи next_attempt_at -
    это момент аренды (его ставит _claim_batch), так что протухшие находятся
    тем же индексом, что и обычная очередь, без правок схемы.

    Возврат считается попыткой: запись, роняющая воркер на отправке, иначе
    крутилась бы вечно мимо outbox_max_attempts - аренда протухала бы снова и
    снова, а attempts оставался нулём.

    Запись могла быть уже доставлена в Telegram - тогда повтор даст дубль. Это
    осознанный размен: молча потерять исходящее хуже, чем отправить дважды.
    """
    deadline = to_db_time(datetime.now(UTC) - SENDING_LEASE)
    async with transaction(conn):
        async with conn.execute(
            """
            UPDATE outbox
            SET attempts = attempts + 1,
                status = CASE WHEN attempts + 1 >= :max THEN 'failed' ELSE 'pending' END,
                last_error = 'Аренда отправки протухла, попыток: ' || (attempts + 1)
                    || '. Воркер не довёл отправку до конца: перезапуск, падение'
                    || ' или зависание процесса'
            WHERE status = 'sending' AND next_attempt_at <= :deadline
            RETURNING status
            """,
            {"max": settings.outbox_max_attempts, "deadline": deadline},
        ) as cursor:
            statuses = [row["status"] for row in await cursor.fetchall()]
    failed = sum(1 for status in statuses if status == "failed")
    return len(statuses) - failed, failed


async def _requeue_stale_logged(conn: aiosqlite.Connection) -> None:
    requeued, failed = await requeue_stale(conn)
    if requeued:
        log.warning("Возвращено в очередь после протухшей аренды: %s", requeued)
    if failed:
        log.error("Помечено failed, аренда протухала слишком много раз: %s", failed)


async def _claim_batch(conn: aiosqlite.Connection, limit: int = BATCH_SIZE) -> list[dict[str, Any]]:
    """Арендует батч: pending -> sending одним UPDATE, чтобы два воркера не слали дважды."""
    now = now_db_time()
    async with transaction(conn):
        async with conn.execute(
            """
            UPDATE outbox SET status = 'sending', next_attempt_at = ?
            WHERE id IN (
                SELECT id FROM outbox
                WHERE status = 'pending' AND next_attempt_at <= ?
                ORDER BY id
                LIMIT ?
            )
            RETURNING id, chat_id, text, reply_to_external_id, parse_mode, attempts
            """,
            (now, now, limit),
        ) as cursor:
            rows = [dict(row) for row in await cursor.fetchall()]
        if not rows:
            return []

        # RETURNING в SQLite отдаёт только колонки изменяемой таблицы, join в него
        # не вписать - адресата и тип чата дочитываем отдельным запросом в той же
        # транзакции: тип нужен, чтобы не вешать оконный лимит на личку.
        chat_ids = sorted({row["chat_id"] for row in rows})
        placeholders = ", ".join("?" * len(chat_ids))
        async with conn.execute(
            f"""
            SELECT c.id AS chat_id, c.external_chat_id, c.type AS chat_type,
                   c.account_id, a.label AS account_label
            FROM chats c
            JOIN accounts a ON a.id = c.account_id
            WHERE c.id IN ({placeholders})
            """,
            chat_ids,
        ) as cursor:
            chats = {row["chat_id"]: dict(row) for row in await cursor.fetchall()}

    for row in rows:
        row.update(chats[row["chat_id"]])
    return rows


async def _record_sent(
    conn: aiosqlite.Connection, row: dict[str, Any], source: Source, message: NormalizedMessage
) -> None:
    """Фиксирует успех: отправленное ложится в общую историю сообщений."""
    async with transaction(conn):
        await repository.store_message(conn, row["account_id"], source.name, message)
        await conn.execute(
            """
            UPDATE outbox SET status = 'sent', external_message_id = ?, sent_at = ?
            WHERE id = ?
            """,
            (message.external_message_id, now_db_time(), row["id"]),
        )


async def _record_failure(
    conn: aiosqlite.Connection, row: dict[str, Any], error: str, retry: bool
) -> None:
    """Снимает аренду: обратно в pending с отложенной попыткой либо в failed насовсем."""
    attempts = row["attempts"] + 1
    async with transaction(conn):
        if retry and attempts < settings.outbox_max_attempts:
            # Экспоненциальная пауза: 2, 4, 8, ... секунды.
            next_attempt_at = to_db_time(datetime.now(UTC) + timedelta(seconds=2**attempts))
            await conn.execute(
                """
                UPDATE outbox
                SET status = 'pending', attempts = ?, last_error = ?, next_attempt_at = ?
                WHERE id = ?
                """,
                (attempts, error, next_attempt_at, row["id"]),
            )
        else:
            await conn.execute(
                "UPDATE outbox SET status = 'failed', attempts = ?, last_error = ? WHERE id = ?",
                (attempts, error, row["id"]),
            )


async def _defer(conn: aiosqlite.Connection, row: dict[str, Any], delay: float) -> None:
    """Возвращает запись в очередь из-за нашего же троттлинга, без штрафа.

    Это не ошибка отправки, поэтому attempts и last_error не трогаем: иначе
    многословный чат сам сжигал бы попытки и записи уходили бы в failed, ни
    разу не дойдя до Telegram. Держать их в sending до конца окна тоже нельзя -
    это ровно та подвешенная аренда, от которой лечит requeue_stale.

    Задержку округляем вверх и не берём меньше секунды: время в БД хранится с
    точностью до секунды, и доля секунды дала бы next_attempt_at «сейчас», то
    есть холостую перезапись записи на каждом проходе.
    """
    seconds = max(1, math.ceil(delay))
    next_attempt_at = to_db_time(datetime.now(UTC) + timedelta(seconds=seconds))
    async with transaction(conn):
        await conn.execute(
            "UPDATE outbox SET status = 'pending', next_attempt_at = ? WHERE id = ?",
            (next_attempt_at, row["id"]),
        )


async def process_once(
    conn: aiosqlite.Connection, sources: dict[str, Source], limiter: ChatRateLimiter
) -> int:
    """Один проход: короткая транзакция «арендовать» -> сеть -> короткая «зафиксировать»."""
    sent = 0
    for row in await _claim_batch(conn):
        source = sources.get(row["account_label"])
        if source is None:
            await _record_failure(
                conn, row, f"Нет источника с меткой {row['account_label']}", retry=False
            )
            continue

        # Тип чата приезжает из _claim_batch тем же запросом, что и адресат.
        windowed = row["chat_type"] not in WINDOW_FREE_CHAT_TYPES
        if windowed:
            delay = limiter.retry_after(row["chat_id"])
            if delay > 0:
                await _defer(conn, row, delay)
                continue

            # Слот занимаем по факту попытки, а не успеха: отвергнутый запрос всё
            # равно израсходован на стороне Telegram, и 429 в ответ на ретрай
            # ничем не лучше 429 на первой отправке.
            limiter.record(row["chat_id"])
        try:
            message = await source.send_message(
                row["external_chat_id"],
                row["text"],
                row["reply_to_external_id"],
                row["parse_mode"],
            )
        except TelegramError as exc:
            # 4xx кроме 429 - постоянная ошибка: бот заблокирован, чата нет.
            retry = exc.code >= 500 or exc.code == 429
            log.warning("Не отправлено #%s: %s", row["id"], exc)
            await _record_failure(conn, row, str(exc), retry=retry)
        except Exception as exc:
            log.exception("Сбой отправки #%s", row["id"])
            await _record_failure(conn, row, str(exc), retry=True)
        else:
            await _record_sent(conn, row, source, message)
            sent += 1
        finally:
            # Пауза после любой попытки, а не только удачной: отвергнутый
            # запрос расходует ту же квоту, и серия 429 - ровно тот случай,
            # когда притормозить полезнее всего.
            await asyncio.sleep(GLOBAL_INTERVAL)
    return sent


async def run() -> None:
    sources = {s.label: s for s in build_sources()}
    if not sources:
        raise SystemExit("Не настроен ни один источник: заполни SPOOL_TELEGRAM_BOT_TOKENS")

    limiter = ChatRateLimiter()
    log.info("Outbox-воркер запущен, источников: %s", len(sources))
    try:
        # Соединение одно на весь цикл: отправка идёт вне транзакций, так что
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
                    # зависит от потока сообщений и о прошедшем времени ничего
                    # не говорит. Каждую итерацию не проверяем - цикл крутится
                    # часто, а запрос по индексу всё равно не бесплатный.
                    if time.monotonic() - last_stale_check >= STALE_CHECK_INTERVAL:
                        last_stale_check = time.monotonic()
                        await _requeue_stale_logged(conn)
                        limiter.sweep()

                    if await process_once(conn, sources, limiter) == 0:
                        await asyncio.sleep(settings.outbox_poll_interval)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("Ошибка в цикле outbox, продолжаю")
                    await asyncio.sleep(settings.outbox_poll_interval)
    finally:
        for source in sources.values():
            await source.close()
