"""Простейший накатчик миграций: нумерованные .sql из migrations/ по порядку."""

import logging
from pathlib import Path

from spool.db import connect

log = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"


async def migrate() -> None:
    async with connect() as conn:
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " name TEXT PRIMARY KEY,"
            " applied_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')))"
        )
        cursor = await conn.execute("SELECT name FROM schema_migrations")
        applied = {row["name"] for row in await cursor.fetchall()}

        for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
            if path.name in applied:
                continue
            log.info("Применяю миграцию %s", path.name)
            # Файл миграции - несколько выражений, поэтому executescript.
            # Оборачивать его в transaction() нельзя: executescript коммитит
            # открытую транзакцию перед выполнением скрипта, так что BEGIN
            # ушёл бы впустую, а парный COMMIT упал бы без активной транзакции.
            # Поэтому скрипт выполняется как есть, а запись в schema_migrations
            # идёт следом отдельным автокоммитным выражением: упавшая на
            # середине миграция просто не будет отмечена применённой.
            await conn.executescript(path.read_text())
            await conn.execute(
                "INSERT INTO schema_migrations (name) VALUES (?)", (path.name,)
            )
    log.info("Миграции применены")
