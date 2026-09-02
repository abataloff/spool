"""Миграции: накат на непустую базу и повторный прогон."""

import shutil
from importlib import resources
from pathlib import Path

import aiosqlite
import pytest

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


async def test_media_migration_on_database_with_history_keeps_data(
    database_file, tmp_path, monkeypatch
):
    """003 накатывается на архив, собранный до появления выкачки вложений.

    Это и есть боевой сценарий: база у пользователя уже год как наполняется,
    и обновление сервиса не имеет права ни потерять сообщения, ни оставить
    поиск без индекса.
    """
    all_migrations = migrate_module.MIGRATIONS_DIR
    before_media = tmp_path / "migrations_before_media"
    before_media.mkdir()
    for name in ("001_init.sql", "002_outbox_parse_mode.sql"):
        shutil.copy(all_migrations / name, before_media)
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", before_media)

    await migrate()
    async with connect() as conn:
        await seed_rows(conn)
        assert "media_file_id" not in await columns(conn, "messages")

    # См. комментарий в тесте выше: именно setattr, а не monkeypatch.undo().
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", all_migrations)
    await migrate()

    async with connect() as conn:
        assert "media_file_id" in await columns(conn, "messages"), "003 не применилась"
        assert await scalar(conn, "SELECT COUNT(*) FROM media_files") == 0
        assert await scalar(conn, "SELECT COUNT(*) FROM messages") == 1
        assert await scalar(conn, "SELECT text FROM messages") == "сообщение до миграции"
        assert await scalar(conn, "SELECT media_file_id FROM messages") is None, (
            "старым сообщениям приписался несуществующий файл"
        )
        assert await scalar(conn, "SELECT text FROM outbox") == "ещё не ушло"
        # Индекс FTS живёт отдельной таблицей и от ALTER TABLE messages
        # разъехаться не должен: молча потерянный поиск заметят нескоро.
        assert await scalar(
            conn, "SELECT COUNT(*) FROM messages_fts WHERE messages_fts MATCH 'сообщение'"
        ) == 1

        # Схема после наката рабочая: новое сообщение и пишется, и находится.
        await conn.execute(
            "INSERT INTO messages (chat_id, account_id, external_message_id, direction,"
            " text, sent_at) VALUES (1, 1, 11, 'in', 'сообщение после миграции',"
            " '2026-01-02 12:00:00')"
        )
        assert await scalar(
            conn, "SELECT COUNT(*) FROM messages_fts WHERE messages_fts MATCH 'после'"
        ) == 1


async def test_integration_keys_migration_on_populated_database_keeps_data(
    database_file, tmp_path, monkeypatch
):
    """005 накатывается на заполненную базу и ничего не теряет.

    Боевой сценарий тот же, что у 003: архив уже год как наполняется, в панель
    кто-то вошёл, - и обновление сервиса не имеет права ни потерять сообщения,
    ни выкинуть человека из панели, ни оставить поиск без индекса.
    """
    all_migrations = migrate_module.MIGRATIONS_DIR
    before_keys = tmp_path / "migrations_before_keys"
    before_keys.mkdir()
    for name in migration_files():
        if name.startswith("005_"):
            continue
        shutil.copy(all_migrations / name, before_keys)
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", before_keys)

    await migrate()
    async with connect() as conn:
        await seed_rows(conn)
        await conn.execute(
            "INSERT INTO admin_sessions (token_hash, csrf_token, expires_at)"
            " VALUES ('hash-1', 'csrf-1', '2099-01-01 00:00:00')"
        )

    # См. комментарий в тесте выше: именно setattr, а не monkeypatch.undo().
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", all_migrations)
    await migrate()

    async with connect() as conn:
        assert await scalar(
            conn,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'"
            " AND name = 'integration_keys'",
        ) == 1, "005 не применилась"
        assert await scalar(conn, "SELECT COUNT(*) FROM integration_keys") == 0
        assert await scalar(conn, "SELECT COUNT(*) FROM messages") == 1
        assert await scalar(conn, "SELECT text FROM messages") == "сообщение до миграции"
        assert await scalar(conn, "SELECT text FROM outbox") == "ещё не ушло"
        # Сессия панели пережила накат: иначе обновление сервиса выкидывало бы
        # человека из панели, а причину он искал бы в своём браузере.
        assert await scalar(conn, "SELECT COUNT(*) FROM admin_sessions") == 1
        assert await scalar(
            conn, "SELECT COUNT(*) FROM messages_fts WHERE messages_fts MATCH 'сообщение'"
        ) == 1

        # Схема после наката рабочая: ключ и пишется, и читается.
        await conn.execute(
            "INSERT INTO integration_keys (name, key_hash, prefix)"
            " VALUES ('после миграции', 'hash-key-1', 'hash-key')"
        )
        assert await scalar(conn, "SELECT scope FROM integration_keys") == "write"
        assert await scalar(conn, "SELECT created_at FROM integration_keys") is not None


async def test_integration_keys_scope_check_rejects_unknown_scope(migrated):
    """CHECK на область - защита от опечатки, которая иначе выдала бы ключу
    права, которых нет ни у read, ни у write."""
    async with connect() as conn:
        with pytest.raises(aiosqlite.IntegrityError):
            await conn.execute(
                "INSERT INTO integration_keys (name, key_hash, prefix, scope)"
                " VALUES ('ключ', 'hash-1', 'hash-1', 'admin')"
            )


@pytest.mark.parametrize("name", ["", "   "])
async def test_integration_key_name_must_not_be_empty(migrated, name):
    """Схема страхует от записи мимо repository: имя - единственный способ
    понять, чей это ключ, а писателем скоро станет и панель (#29)."""
    async with connect() as conn:
        with pytest.raises(aiosqlite.IntegrityError):
            await conn.execute(
                "INSERT INTO integration_keys (name, key_hash, prefix)"
                " VALUES (?, 'hash-1', 'hash-1')",
                (name,),
            )


async def test_integration_key_hash_is_unique(migrated):
    """Один хеш - один ключ: иначе отзыв одной строки оставлял бы вторую живой."""
    async with connect() as conn:
        await conn.execute(
            "INSERT INTO integration_keys (name, key_hash, prefix)"
            " VALUES ('первый', 'hash-1', 'hash-1')"
        )
        with pytest.raises(aiosqlite.IntegrityError):
            await conn.execute(
                "INSERT INTO integration_keys (name, key_hash, prefix)"
                " VALUES ('второй', 'hash-1', 'hash-1')"
            )


async def test_media_files_status_check_rejects_unknown_status(migrated):
    """CHECK на статус - последняя защита от опечатки, которая спрячет файл из очереди."""
    async with connect() as conn:
        with pytest.raises(aiosqlite.IntegrityError):
            await conn.execute(
                "INSERT INTO media_files (source, file_unique_id, file_id, type, status)"
                " VALUES ('telegram_bot', 'uniq-1', 'f-1', 'photo', 'выкачивается')"
            )


async def test_media_files_are_unique_per_source_and_file(migrated):
    """Дедуп держится на UNIQUE: без него один файл заведётся дважды."""
    async with connect() as conn:
        await conn.execute(
            "INSERT INTO media_files (source, file_unique_id, file_id, type)"
            " VALUES ('telegram_bot', 'uniq-1', 'f-1', 'photo')"
        )
        with pytest.raises(aiosqlite.IntegrityError):
            await conn.execute(
                "INSERT INTO media_files (source, file_unique_id, file_id, type)"
                " VALUES ('telegram_bot', 'uniq-1', 'f-2', 'photo')"
            )


async def test_migrations_ship_inside_package():
    """Файлы миграций лежат в самом пакете, а не рядом с ним в дереве репозитория.

    Каталог за пределами пакета не попадает ни в wheel, ни в образ: путь
    сходился бы только при editable-установке, которой и пользуются тесты.
    Поэтому проверяем не «файлы существуют», а «файлы находятся внутри spool/»
    и адресуются через importlib.resources - ровно так их будет искать
    установленный пакет.
    """
    package_root = Path(str(resources.files("spool")))
    assert migrate_module.MIGRATIONS_DIR.parent == package_root, (
        "каталог миграций вне пакета: в собранной установке его не будет"
    )
    assert migration_files(), "в каталоге миграций нет ни одного .sql"


async def test_migrate_refuses_empty_migrations_dir(database_file, tmp_path, monkeypatch):
    """Пустой каталог - поломка упаковки, о ней надо кричать, а не рапортовать успех."""
    empty = tmp_path / "no_migrations"
    empty.mkdir()
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", empty)

    with pytest.raises(migrate_module.MigrationsNotFoundError) as excinfo:
        await migrate()
    assert str(empty) in str(excinfo.value), "в тексте ошибки нет пути, где искали миграции"


async def test_migrate_refuses_missing_migrations_dir(database_file, tmp_path, monkeypatch):
    """Каталога нет вовсе - тот же исход, что и у пустого: ошибка, а не тишина."""
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", tmp_path / "нет-такого-каталога")

    with pytest.raises(migrate_module.MigrationsNotFoundError):
        await migrate()
