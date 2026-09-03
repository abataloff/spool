"""Общие фикстуры и заглушки.

Два правила на весь набор тестов:

- никакой сети: Telegram подменяется на уровне интерфейса `Source`, а не
  httpx, - подмена на границе контракта не ломается при смене HTTP-клиента;
- никакой общей базы: у каждого теста свой файл в tmp_path.
"""

import asyncio
import logging
import shutil
import time
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import aiosqlite
import pytest

from spool import repository
from spool.config import settings
from spool.db import connect
from spool.migrate import migrate
from spool.models import NormalizedChat, NormalizedMessage, NormalizedPerson, NormalizedUpdate
from spool.sources.base import Source

#: Токен для API-тестов. Только латиница: заголовки HTTP кириллицу не принимают,
#: httpx отказывается кодировать её ещё до отправки запроса.
API_TOKEN = "test-token-latin-only"

BASE_TIME = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def logging_restored() -> Iterator[None]:
    """Возвращает состояние logging после каждого теста.

    Настройка журнала - единственная глобальная переменная, которую тест не
    может увести к себе в tmp_path: она живёт в модуле logging на весь процесс.
    Любая команда CLI зовёт `_setup_logging`, а он делает basicConfig(force=True)
    - тот снимает и **закрывает** все обработчики корня, включая четыре
    собственных обработчика pytest, и вешает свой на текущий sys.stderr, то есть
    на буфер CliRunner, который закроется через миг после теста.

    Без восстановления это не «немного грязно», а испорченный набор: caplog
    после первой же команды перестаёт ловить записи, раздел «Captured log» у
    упавшего теста пустеет, а каждая следующая запись в наборе тихо проваливается
    в мёртвый обработчик - `pytest -s` печатал на это 2931 строку «--- Logging
    error ---». Молча: logging глотает такие сбои сам. Если сделать
    Handler.handleError фатальным, набор рассыпается - 21 упавший тест и 299
    ошибок, - и видно, что зелёным он был случайно: спасало только то, что
    следующая команда успевала перепривязать обработчик первой.

    Снимок берётся со всех существующих логгеров, а не с одного корня: uvicorn
    при своей конфигурации ставит `uvicorn.access` и соседям propagate=False
    навсегда, а `_setup_logging` меняет уровень чужим логгерам (см.
    SECRET_LEAKING_LOGGERS). Логгеры, заведённые во время теста, возвращаются к
    умолчаниям - для них «как было» означает «как будто их не было».
    """
    root = logging.getLogger()
    saved = {
        logger: (logger.handlers[:], logger.level, logger.propagate)
        for logger in (root, *root.manager.loggerDict.values())
        if isinstance(logger, logging.Logger)
    }
    yield
    for logger in (root, *root.manager.loggerDict.values()):
        if not isinstance(logger, logging.Logger):
            continue
        handlers, level, propagate = saved.get(logger, ([], logging.NOTSET, True))
        logger.handlers[:] = handlers
        logger.setLevel(level)
        logger.propagate = propagate


@pytest.fixture(autouse=True)
def database_file(tmp_path, monkeypatch) -> Iterator[str]:
    """Переводит весь код на временную базу.

    Одной переменной окружения тут мало: `spool.config.settings` - это
    экземпляр, созданный при импорте модуля, и он уже прочитал окружение.
    Все обращения к пути идут через `spool.db.db_path()`, а тот читает
    `settings.database_path` в момент вызова, - поэтому подменяем атрибут
    самого экземпляра, и этого достаточно для любого места в коде.
    """
    path = tmp_path / "spool.db"
    monkeypatch.setattr(settings, "database_path", str(path))
    yield str(path)


@pytest.fixture(autouse=True)
def media_directory(tmp_path, monkeypatch) -> Iterator[Path]:
    """Уводит каталог вложений во временный - по той же причине, что и базу.

    Autouse не для удобства: без подмены любой тест, дошедший до выкачки,
    писал бы файлы в боевой ./data/media, а проверки на выход за каталог
    медиа сравнивались бы с каталогом разработчика.
    """
    path = tmp_path / "media"
    monkeypatch.setattr(settings, "media_dir", str(path))
    yield path


@pytest.fixture(autouse=True)
def integration_key_use_throttle() -> Iterator[None]:
    """Обнуляет счётчик отметок использования ключей между тестами.

    Счётчик живёт в памяти процесса и ключуется id ключа, а база у каждого
    теста своя - и в ней снова ключ #1. Без сброса следующий тест видел бы
    «этот ключ уже отмечали минуту назад» и не дождался бы записи, которую
    проверяет; порядок тестов при этом решал бы исход.
    """
    from spool import auth

    auth._use_marked_at.clear()
    yield
    auth._use_marked_at.clear()


@pytest.fixture
def migrated(database_file: str) -> str:
    """База с накаченной схемой. Синхронная - нужна и sync-тестам API."""
    asyncio.run(migrate())
    return database_file


#: Миграции, которые фикстура partially_migrated намеренно не накатывает.
#: Список, а не число: тексты отказов проверяются по именам файлов.
#: 006 обязана быть в этом списке не только ради полноты: она ALTER'ит
#: admin_sessions, которую заводит 004, - оставшись в каталоге без неё, она
#: упала бы на «no such table» вместо той поломки, которую фикстура изображает.
#:
#: Длина списка значима: test_migration_from_the_future_does_not_hide_a_missing_one
#: подделывает ровно столько миграций «из будущего», сколько здесь имён, чтобы
#: счётчики применённых и ожидаемых сошлись, - иначе сравнение по количеству
#: вместо сравнения множеств имён отказало бы само, и тест перестал бы ловить
#: то, ради чего написан. Считается это от списка, так что новое имя ничего там
#: не ломает; ломала правка, когда число подделок было записано руками.
MIGRATIONS_LEFT_UNAPPLIED = (
    "004_admin.sql",
    "005_integration_keys.sql",
    "006_admin_sessions_last_seen.sql",
)


@pytest.fixture
def partially_migrated(database_file: str, tmp_path, monkeypatch) -> str:
    """База, докаченная до 003: 004, 005 и 006 не применены.

    Ровно та установка, из-за которой заведены #12 и #32: `spool migrate` в
    образе отработал не до конца, часть таблиц на месте, - и старая проверка
    схемы такую базу пропускала, а сервис падал позже, на первом запросе к
    таблице из новой миграции. Живёт в conftest, потому что нужна и тестам
    самой проверки, и тестам входов, которые обязаны на ней не стартовать.
    """
    from spool import migrate as migrate_module

    all_migrations = migrate_module.MIGRATIONS_DIR
    partial = tmp_path / "migrations_before_004"
    partial.mkdir()
    for path in all_migrations.glob("*.sql"):
        if path.name in MIGRATIONS_LEFT_UNAPPLIED:
            continue
        shutil.copy(path, partial)
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", partial)
    asyncio.run(migrate())
    # Именно setattr, а не monkeypatch.undo(): undo откатил бы заодно подмену
    # пути к базе из фикстуры database_file - тест уехал бы на боевой файл.
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", all_migrations)
    return database_file


@pytest.fixture
async def conn(migrated: str) -> Any:
    async with connect() as connection:
        yield connection


# --- Фабрики нормализованных объектов -------------------------------------


def make_message(
    external_message_id: int = 1,
    *,
    external_chat_id: str = "100",
    chat_type: str = "private",
    chat_title: str | None = "Тестовый чат",
    text: str | None = "привет",
    direction: str = "in",
    sent_at: datetime | None = None,
    edited_at: datetime | None = None,
    with_sender: bool = True,
    reply_to_external_id: int | None = None,
    entities: list[dict[str, Any]] | None = None,
    media: dict[str, Any] | None = None,
) -> NormalizedMessage:
    return NormalizedMessage(
        chat=NormalizedChat(
            external_chat_id=external_chat_id, type=chat_type, title=chat_title
        ),
        external_message_id=external_message_id,
        direction=direction,
        sent_at=sent_at or BASE_TIME + timedelta(seconds=external_message_id),
        sender=(
            NormalizedPerson(external_user_id="777", username="user", first_name="Иван")
            if with_sender
            else None
        ),
        text=text,
        reply_to_external_id=reply_to_external_id,
        entities=entities,
        media=media,
        edited_at=edited_at,
    )


def make_update(
    external_update_id: int = 1, messages: list[NormalizedMessage] | None = None
) -> NormalizedUpdate:
    messages = [make_message(external_update_id)] if messages is None else messages
    return NormalizedUpdate(
        external_update_id=external_update_id,
        payload={"update_id": external_update_id},
        messages=messages,
    )


def make_media(
    file_unique_id: str | None = "uniq-1",
    *,
    media_type: str = "photo",
    file_id: str = "file-id-1",
    file_size: int | None = 1024,
    mime_type: str | None = None,
    payload: Any = None,
) -> dict[str, Any]:
    """Описание вложения в том виде, в каком его отдаёт normalize._media.

    file_unique_id=None - вложение без файла (location, contact): описание в
    архив попадает, а скачивать нечего.
    """
    return {
        "type": media_type,
        "payload": payload if payload is not None else {"file_id": file_id},
        "caption": None,
        "has_file": file_unique_id is not None,
        "file_id": file_id if file_unique_id is not None else None,
        "file_unique_id": file_unique_id,
        "file_size": file_size,
        "mime_type": mime_type,
    }


# --- Заглушка источника ---------------------------------------------------


class FakeSource(Source):
    """Источник без сети: апдейты и результаты отправки заданы списками.

    Поведение поллинга повторяет Bot API в главном: отдаются только апдейты
    начиная с offset из курсора, а неподтверждённые приходят снова.
    """

    name = "telegram_bot"

    def __init__(
        self,
        label: str = "bot",
        updates: list[NormalizedUpdate] | None = None,
        *,
        poll_error: BaseException | None = None,
        poll_error_after: int = 0,
        send_effects: list[BaseException] | None = None,
    ) -> None:
        self.label = label
        self._updates = list(updates or [])
        self._poll_error = poll_error
        self._poll_error_after = poll_error_after
        # Очередь исходов send_message: исключение - сбой отправки, всё
        # остальное (в том числе пустая очередь) - успех.
        self._send_effects = list(send_effects or [])
        self.sent: list[dict[str, Any]] = []
        self.polled_from: list[dict[str, Any]] = []
        self.closed = False
        self._next_external_message_id = 9000

    async def identify(self) -> dict[str, Any]:
        return {"external_id": "42", "username": "test_bot"}

    async def poll(self, cursor_state: dict[str, Any]):
        self.polled_from.append(dict(cursor_state))
        offset = cursor_state.get("offset", 0)
        delivered = 0
        for update in self._updates:
            if update.external_update_id < offset:
                continue
            if self._poll_error is not None and delivered == self._poll_error_after:
                raise self._poll_error
            yield update
            delivered += 1
        if self._poll_error is not None and delivered == self._poll_error_after:
            raise self._poll_error

    def advance_cursor(
        self, cursor_state: dict[str, Any], update: NormalizedUpdate
    ) -> dict[str, Any]:
        return {**cursor_state, "offset": update.external_update_id + 1}

    async def send_message(
        self,
        external_chat_id: str,
        text: str,
        reply_to_external_id: int | None = None,
        parse_mode: str | None = None,
    ) -> NormalizedMessage:
        self.sent.append(
            {
                "external_chat_id": external_chat_id,
                "text": text,
                "reply_to_external_id": reply_to_external_id,
                "parse_mode": parse_mode,
            }
        )
        if self._send_effects:
            effect = self._send_effects.pop(0)
            if isinstance(effect, BaseException):
                raise effect
        self._next_external_message_id += 1
        return make_message(
            self._next_external_message_id,
            external_chat_id=external_chat_id,
            chat_title=None,
            text=text,
            direction="out",
            with_sender=False,
            reply_to_external_id=reply_to_external_id,
        )

    async def close(self) -> None:
        self.closed = True


class DownloadingSource(FakeSource):
    """FakeSource, который умеет «скачивать»: пишет заданные байты в destination.

    Подмена сделана на границе `Source.download_file`, а не на уровне httpx:
    воркер медиа общается с источником только через этот метод, так что тесты
    очереди проверяют её собственную логику и не зависят от HTTP. Настоящая
    закачка по сети проверяется отдельно, в тестах клиента.
    """

    def __init__(
        self,
        label: str = "bot",
        *,
        content: bytes = "содержимое файла".encode(),
        download_effects: list[BaseException] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(label=label, **kwargs)
        self.content = content
        # Очередь исходов download_file: исключение - сбой закачки, пустая
        # очередь - успех. Тот же приём, что и у send_effects.
        self._download_effects = list(download_effects or [])
        self.downloaded: list[tuple[str, Path, int | None]] = []

    async def download_file(
        self, file_id: str, destination: Path, max_size: int | None = None
    ) -> int:
        self.downloaded.append((file_id, Path(destination), max_size))
        if self._download_effects:
            effect = self._download_effects.pop(0)
            if isinstance(effect, BaseException):
                raise effect
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(self.content)
        return len(self.content)


# --- Наполнение базы ------------------------------------------------------


@dataclass(frozen=True)
class Seeded:
    account_id: int
    chat_id: int
    external_chat_id: str


async def seed_chat(
    conn: aiosqlite.Connection,
    label: str = "bot",
    external_chat_id: str = "100",
    title: str = "Тестовый чат",
    chat_type: str = "private",
) -> Seeded:
    """Аккаунт и чат без сообщений - минимум, на котором работает очередь.

    Тип чата вынесен в параметр: оконный лимит 20/минуту применяется только к
    группам, поэтому тесты про троттлинг обязаны заводить именно группу.
    """
    account = await repository.upsert_account(conn, "telegram_bot", label)
    async with conn.execute(
        """
        INSERT INTO chats (account_id, source, external_chat_id, type, title)
        VALUES (?, 'telegram_bot', ?, ?, ?)
        RETURNING id
        """,
        (account["id"], external_chat_id, chat_type, title),
    ) as cursor:
        row = await cursor.fetchone()
    return Seeded(account["id"], row["id"], external_chat_id)


async def scalar(conn: aiosqlite.Connection, sql: str, params: Any = ()) -> Any:
    async with conn.execute(sql, params) as cursor:
        row = await cursor.fetchone()
    return row[0] if row else None


async def wait_until(
    predicate: Callable[[], Awaitable[bool]], timeout: float = 3.0, interval: float = 0.01
) -> bool:
    """Ждёт условия, опрашивая его часто и недолго.

    Нужен там, где проверяется фоновый цикл: фиксированная пауза сделала бы
    тест либо медленным, либо плавающим.
    """
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await predicate():
            return True
        await asyncio.sleep(interval)
    return False
