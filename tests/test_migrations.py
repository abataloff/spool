"""Миграции: накат на непустую базу, повторный прогон и стартовая проверка полноты."""

import logging
import shutil
from importlib import resources
from pathlib import Path

import aiosqlite
import pytest

from spool import migrate as migrate_module
from spool.db import connect
from spool.migrate import ensure_schema, migrate, schema_state
from tests.conftest import MIGRATIONS_LEFT_UNAPPLIED, scalar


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


# --- Стартовая проверка полноты схемы ----------------------------------------


async def test_ensure_schema_passes_on_fully_migrated_database(migrated):
    """Полная база стартует как раньше - проверка не должна мешать нормальной работе."""
    async with connect() as conn:
        await ensure_schema(conn)


async def test_ensure_schema_names_the_migrations_that_are_missing(partially_migrated):
    """База 001-003 не проходит проверку, и в отказе названы недостающие файлы.

    Раньше смотрели на одну таблицу messages, поэтому такая установка стартовала
    как ни в чём не бывало и падала позже - на первом запросе к таблице из 004
    или 005 (#12, #32). Имена файлов в тексте нужны, чтобы по логу контейнера
    было видно, до какого места дошёл накат.
    """
    async with connect() as conn:
        with pytest.raises(RuntimeError) as excinfo:
            await ensure_schema(conn)

    text = str(excinfo.value)
    for name in MIGRATIONS_LEFT_UNAPPLIED:
        assert name in text, f"в отказе не назван {name}: {text}"
    assert "spool migrate" in text, "не сказано, что выполнить"
    # Применённая миграция в списке недостающих - признак того, что печатается
    # весь ожидаемый список вместо разности, а по такому тексту чинить нечего.
    assert "001_init.sql" not in text, f"в недостающие попала применённая: {text}"


async def test_ensure_schema_refuses_completely_empty_database(database_file):
    """Совсем пустая база идёт тем же путём, что и недокаченная.

    Отдельной ветки под неё нет намеренно: два текста на одну причину - это два
    места, где потом разъедутся формулировки.
    """
    async with connect() as conn:
        with pytest.raises(RuntimeError) as excinfo:
            await ensure_schema(conn)

    assert "001_init.sql" in str(excinfo.value)
    assert "spool migrate" in str(excinfo.value)


async def test_ensure_schema_only_warns_when_database_is_newer_than_package(migrated, caplog):
    """В базе есть миграция, которой нет в пакете: предупреждение, но не отказ.

    Это откат образа на версию младше базы. Запрещать его нельзя - откат сам по
    себе обычно уже аварийная мера, и отказом мы отобрали бы последний способ
    поднять сервис. Но и молчать нельзя: если уехавшая вперёд миграция что-то
    переименовала, отвалится это позже и без единой подсказки в логе.
    """
    async with connect() as conn:
        await conn.execute("INSERT INTO schema_migrations (name) VALUES ('006_из_будущего.sql')")
        with caplog.at_level(logging.WARNING, logger="spool.migrate"):
            await ensure_schema(conn)

    warnings = [record.getMessage() for record in caplog.records]
    assert any("006_из_будущего.sql" in message for message in warnings), (
        f"про миграцию из будущего не предупредили: {warnings}"
    )


async def test_migration_from_the_future_does_not_hide_a_missing_one(partially_migrated):
    """Лишняя миграция в базе не закрывает собой недостающую.

    Сравнение по количеству применённых («в базе столько же, сколько в пакете»)
    на такой базе оказалось бы зелёным: лишние из будущего ровно компенсируют
    недостающие, счётчики сходятся. Поэтому сверяются множества имён, а не
    длины.

    Подделок ровно столько, сколько имён в MIGRATIONS_LEFT_UNAPPLIED, и
    равенство счётчиков проверяется прямо здесь. Записанное руками число уже
    разъезжалось с длиной списка, когда в него добавили миграцию: тест остался
    зелёным, но проходил уже не по той причине, ради которой написан, - на CI
    такое не видно вовсе.
    """
    async with connect() as conn:
        for number, _ in enumerate(MIGRATIONS_LEFT_UNAPPLIED, start=len(migration_files()) + 1):
            await conn.execute(
                "INSERT INTO schema_migrations (name) VALUES (?)",
                (f"{number:03d}_из_будущего.sql",),
            )
        assert await scalar(conn, "SELECT COUNT(*) FROM schema_migrations") == len(
            migration_files()
        ), "подделок не столько же, сколько недостающих: счётчики разъехались"

        with pytest.raises(RuntimeError) as excinfo:
            await ensure_schema(conn)

    for name in MIGRATIONS_LEFT_UNAPPLIED:
        assert name in str(excinfo.value)


async def test_ensure_schema_reports_a_package_built_without_migrations(
    migrated, tmp_path, monkeypatch
):
    """Пустой каталог миграций - поломка упаковки, а не «всё применено».

    Без отдельной ветки ожидаемый список оказался бы пуст, разность - тоже, и
    проверка бодро пропускала бы любую базу: ровно тот исход, ради которого её
    и писали, только наизнанку.
    """
    empty = tmp_path / "no_migrations"
    empty.mkdir()
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", empty)

    async with connect() as conn:
        with pytest.raises(migrate_module.MigrationsNotFoundError) as excinfo:
            await ensure_schema(conn)

    assert str(empty) in str(excinfo.value), "в тексте ошибки нет пути, где искали миграции"


async def test_expected_migrations_come_from_the_package_not_the_working_directory(
    migrated, tmp_path, monkeypatch
):
    """Ожидаемый список берётся из установленного пакета, а не из каталога запуска.

    На этих граблях уже стоял шаг CI: стоит рядом с интерпретатором оказаться
    каталогу spool/, как sys.path подхватывает его первым и проверка сверяется с
    деревом репозитория вместо пакета. Путь, посчитанный относительно cwd,
    ошибается ещё грубее - в контейнере он указывает в никуда. Подкладываем в
    каталог запуска обманку с лишней миграцией: правильная проверка её не
    заметит, а считающая путь от cwd потребует накатить 999.
    """
    decoy = tmp_path / "spool" / "migrations"
    decoy.mkdir(parents=True)
    (decoy / "999_из_каталога_запуска.sql").write_text("SELECT 1;\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)

    assert migrate_module.MIGRATIONS_DIR.is_absolute(), (
        "относительный путь к миграциям зависит от каталога запуска"
    )
    async with connect() as conn:
        await ensure_schema(conn)


# --- Состояние схемы одним словом (для /health) ------------------------------


async def test_schema_state_is_ok_when_database_matches_the_package(migrated):
    """Полная база - `ok`. Иначе тревога звучала бы всегда и не значила бы ничего."""
    async with connect() as conn:
        assert await schema_state(conn) == "ok"


async def test_schema_state_is_ahead_when_database_knows_a_migration_package_does_not(migrated):
    """Откат образа на версию младше базы. Отдельно от ensure_schema: та на такой
    схеме только пишет в лог, и по логу мониторинг ничего не узнает."""
    async with connect() as conn:
        await conn.execute("INSERT INTO schema_migrations (name) VALUES ('099_из_будущего.sql')")

        assert await schema_state(conn) == "ahead"


async def test_schema_state_is_behind_on_a_partially_migrated_database(partially_migrated):
    """Недокаченная база - `behind`, и без исключения.

    Через /health это состояние видно редко: такая база не даёт входу
    стартовать. Но функция обязана отвечать на любой базе - файл могут
    подменить под работающим сервисом, восстановив его из старого бэкапа.
    """
    async with connect() as conn:
        assert await schema_state(conn) == "behind"


async def test_schema_state_calls_a_database_both_ahead_and_behind_behind(partially_migrated):
    """Разом отставшая и ушедшая вперёд база - это `behind`.

    Недостача опаснее излишка: на лишних миграциях сервис чаще всего работает,
    а на недостающих таблицах отваливаются запросы. Порядок проверок важен -
    при обратном тревога назвала бы починкой возврат старого образа, тогда как
    чинится это накатом миграций.
    """
    async with connect() as conn:
        await conn.execute("INSERT INTO schema_migrations (name) VALUES ('099_из_будущего.sql')")

        assert await schema_state(conn) == "behind"


# --- Ни один вход не стартует на недокаченной базе ---------------------------


def test_rest_refuses_to_start_on_partially_migrated_database(partially_migrated):
    """REST падает на старте, в lifespan, а не отвечает пятисотками по запросу."""
    from fastapi.testclient import TestClient

    from spool.api.app import app

    with pytest.raises(RuntimeError, match="004_admin.sql"), TestClient(app):
        pass


@pytest.mark.parametrize(
    "command",
    [["collect"], ["outbox"], ["media"], ["api"], ["mcp"], ["mcp", "--http"]],
    ids=lambda value: " ".join(value),
)
def test_no_entry_point_starts_on_partially_migrated_database(
    partially_migrated, monkeypatch, command
):
    """Коллектор, оба воркера, REST и MCP на обоих транспортах: отказ и код 1.

    Проверка сидит в разных местах (у коллектора и воркеров - в их цикле, у
    сетевых входов - до запуска чужого сервера), поэтому входы перечислены
    списком: пропущенный вход - это ровно тот сервис, который снова стартует
    вполсхемы. Отказ обязан быть одной строкой с именами недостающих файлов -
    её читают и в терминале, и в логе контейнера.
    """
    from typer.testing import CliRunner

    from spool import cli as cli_module

    async def never_runs() -> None:
        raise AssertionError("вход стартовал на недокаченной базе")

    # Глушим всё, что могло бы реально подняться: при пропаже проверки тест
    # обязан упасть, а не повиснуть на вечно слушающем сервере.
    monkeypatch.setattr("uvicorn.run", lambda *args, **kwargs: None)
    monkeypatch.setattr("spool.mcp.server.main", lambda: None)
    monkeypatch.setattr("spool.collector.run_all", never_runs)
    monkeypatch.setattr("spool.outbox.worker.run", never_runs)
    monkeypatch.setattr("spool.media.worker.run", never_runs)

    result = CliRunner().invoke(cli_module.app, command)

    assert result.exit_code == 1, result.output
    for name in MIGRATIONS_LEFT_UNAPPLIED:
        assert name in result.output, f"в отказе не назван {name}: {result.output}"
    assert "spool migrate" in result.output
    assert "Traceback" not in result.output


def test_entry_point_refuses_cleanly_when_package_has_no_migrations(
    migrated, tmp_path, monkeypatch
):
    """Пакет, собранный без миграций, отказывает так же внятно, как недокаченная база.

    Держится это на типе: MigrationsNotFoundError наследуется от RuntimeError,
    а вход в cli.py ловит именно RuntimeError - один обработчик на обе причины
    «стартовать нельзя». Разорви наследование, и вместо строки про пересборку
    человек получит голое исключение: код выхода тот же, но по нему не видно,
    что чинится это не командой `spool migrate`, а сборкой образа.

    Через `spool collect`, а не через `spool migrate`: та ловит этот тип по
    имени и на наследование не опирается вовсе.
    """
    from typer.testing import CliRunner

    from spool import cli as cli_module

    empty = tmp_path / "no_migrations"
    empty.mkdir()
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", empty)

    async def never_runs() -> None:
        raise AssertionError("вход стартовал на пакете без миграций")

    monkeypatch.setattr("spool.collector.run_all", never_runs)

    result = CliRunner().invoke(cli_module.app, ["collect"])

    assert result.exit_code == 1, result.output
    assert not isinstance(result.exception, migrate_module.MigrationsNotFoundError), (
        "отказ вылетел исключением мимо обработчика: cli ловит RuntimeError, "
        "а MigrationsNotFoundError перестал им быть"
    )
    assert "пакет собран без файлов миграций" in result.output, (
        f"человеку не сказали, что чинится это пересборкой: {result.output}"
    )
    assert "Traceback" not in result.output
