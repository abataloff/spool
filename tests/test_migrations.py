"""Миграции: накат на непустую базу и повторный прогон."""

import shutil

from spool import migrate as migrate_module
from spool.db import connect
from spool.migrate import migrate
from tests.conftest import scalar


def migration_files() -> list[str]:
    return sorted(path.name for path in migrate_module.MIGRATIONS_DIR.glob("*.sql"))


async def columns(conn, table: str) -> set[str]:
    async with conn.execute(f"PRAGMA table_info({table})") as cursor:
        return {row["name"] for row in await cursor.fetchall()}


async def seed_rows(conn) -> None:
    """Данные, которые обязаны пережить накат следующей миграции."""
    await conn.execute(
        "INSERT INTO accounts (id, source, label) VALUES (1, 'telegram_bot', 'bot')"
    )
    await conn.execute(
        "INSERT INTO chats (id, account_id, source, external_chat_id, type, title)"
        " VALUES (1, 1, 'telegram_bot', '100', 'private', 'Старый чат')"
    )
    await conn.execute(
        "INSERT INTO messages (chat_id, account_id, external_message_id, direction, text, sent_at)"
        " VALUES (1, 1, 10, 'in', 'сообщение до миграции', '2026-01-01 12:00:00')"
    )
    await conn.execute(
        "INSERT INTO outbox (chat_id, text, idempotency_key) VALUES (1, 'ещё не ушло', 'key-1')"
    )


async def test_migration_on_non_empty_database_keeps_data(database_file, tmp_path, monkeypatch):
    """002 накатывается на живую базу с данными и ничего не теряет."""
    all_migrations = migrate_module.MIGRATIONS_DIR
    only_first = tmp_path / "migrations_001"
    only_first.mkdir()
    shutil.copy(all_migrations / "001_init.sql", only_first)
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", only_first)

    await migrate()
    async with connect() as conn:
        await seed_rows(conn)
        assert "parse_mode" not in await columns(conn, "outbox")

    # Возвращаем полный каталог: теперь накатится всё, чего ещё не было.
    # Именно setattr, а не monkeypatch.undo(): undo откатил бы заодно и подмену
    # пути к базе из фикстуры database_file - тест уехал бы на боевой файл.
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", all_migrations)
    await migrate()

    async with connect() as conn:
        assert "parse_mode" in await columns(conn, "outbox"), "002 не применилась"
        assert await scalar(conn, "SELECT COUNT(*) FROM messages") == 1
        assert await scalar(conn, "SELECT text FROM messages") == "сообщение до миграции"
        assert await scalar(conn, "SELECT text FROM outbox") == "ещё не ушло"
        assert await scalar(conn, "SELECT parse_mode FROM outbox") is None, (
            "старым записям очереди приписалась разметка, которой у них не было"
        )
        assert await scalar(conn, "SELECT COUNT(*) FROM schema_migrations") == len(
            migration_files()
        )
        # Индекс FTS пережил накат: старое сообщение всё ещё находится.
        assert await scalar(
            conn, "SELECT COUNT(*) FROM messages_fts WHERE messages_fts MATCH 'сообщение'"
        ) == 1


async def test_migrate_is_idempotent(database_file):
    """Повторный прогон не должен ни падать, ни трогать данные."""
    await migrate()
    async with connect() as conn:
        await seed_rows(conn)

    await migrate()
    await migrate()

    async with connect() as conn:
        async with conn.execute("SELECT name FROM schema_migrations ORDER BY name") as cursor:
            applied = [row["name"] for row in await cursor.fetchall()]
        assert applied == migration_files(), "миграции записаны не по разу"
        assert await scalar(conn, "SELECT COUNT(*) FROM messages") == 1
        assert await scalar(conn, "SELECT COUNT(*) FROM outbox") == 1


async def test_migrate_creates_full_schema(database_file):
    await migrate()
    async with connect() as conn:
        async with conn.execute(
            "SELECT name FROM sqlite_master WHERE type IN ('table', 'view')"
        ) as cursor:
            names = {row["name"] for row in await cursor.fetchall()}

    assert {"accounts", "people", "chats", "raw_updates", "messages", "cursors", "outbox"} <= names
