"""Слой доступа к SQLite.

Настройки соединения важны для этого сервиса: коллектор пишет непрерывно, а
API, MCP и CLI читают параллельно. WAL разводит читателей и писателя, а
busy_timeout заставляет второго писателя подождать вместо мгновенного
"database is locked".
"""

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiosqlite

from spool.config import settings

#: Формат хранения времени: UTC, без смещения, лексикографически сортируемый.
TIME_FORMAT = "%Y-%m-%d %H:%M:%S"

#: Сколько ждать освобождения блокировки записи, прежде чем падать
#: `database is locked`. Вынесено из PRAGMAS отдельным именем, потому что одно
#: место его временно снимает: отметка использования ключа интеграции ждать не
#: имеет права - см. spool/auth.py.
BUSY_TIMEOUT_MS = 10000

PRAGMAS = (
    "PRAGMA journal_mode = WAL",         # читатели не блокируют писателя
    "PRAGMA synchronous = NORMAL",       # с WAL безопасно и заметно быстрее FULL
    "PRAGMA foreign_keys = ON",
    f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}",  # ждать блокировку, а не падать
)


def db_path() -> Path:
    path = Path(settings.database_path).expanduser()
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


@asynccontextmanager
async def connect() -> AsyncIterator[aiosqlite.Connection]:
    """Соединение с применёнными прагмами и построчным доступом по имени."""
    conn = await aiosqlite.connect(db_path(), isolation_level=None)
    conn.row_factory = aiosqlite.Row
    try:
        for pragma in PRAGMAS:
            await conn.execute(pragma)
        yield conn
    finally:
        await conn.close()


@asynccontextmanager
async def transaction(conn: aiosqlite.Connection) -> AsyncIterator[aiosqlite.Connection]:
    """Явная транзакция: isolation_level=None отключает неявные из driver'а.

    IMMEDIATE берёт блокировку записи сразу, а не при первой записи - иначе две
    транзакции, начавшие с чтения, получат SQLITE_BUSY на апгрейде блокировки.
    """
    await conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except BaseException:
        await conn.execute("ROLLBACK")
        raise
    else:
        await conn.execute("COMMIT")


def to_db_time(value: datetime | None) -> str | None:
    """datetime -> строка хранения. Наивное время считается уже UTC."""
    if value is None:
        return None
    if value.tzinfo is not None:
        value = value.astimezone(UTC)
    return value.strftime(TIME_FORMAT)


def from_db_time(value: str | None) -> datetime | None:
    if value is None:
        return None
    return datetime.strptime(value, TIME_FORMAT).replace(tzinfo=UTC)


def now_db_time() -> str:
    return datetime.now(UTC).strftime(TIME_FORMAT)


def dump_json(value: Any) -> str | None:
    return json.dumps(value, ensure_ascii=False) if value is not None else None


def load_json(value: str | None) -> Any:
    return json.loads(value) if value else None


def row_to_dict(row: aiosqlite.Row, json_fields: tuple[str, ...] = ()) -> dict[str, Any]:
    """Row -> dict с распакованными JSON-полями."""
    result = dict(row)
    for field in json_fields:
        if field in result:
            result[field] = load_json(result[field])
    return result


async def ensure_schema(conn: aiosqlite.Connection) -> None:
    """Падает с внятным текстом, если миграции не накачены.

    Без этой проверки процесс умирает на первом же запросе с `no such table`,
    а у коллектора это ещё и превращается в вечный цикл перезапусков.
    """
    row = await conn.execute_fetchall(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'messages'"
    )
    if not row:
        raise RuntimeError(
            f"В базе {db_path()} нет таблицы messages. Выполните `spool migrate` перед запуском."
        )
