"""Коллектор: контракт at-least-once и поведение на ненакаченной базе."""

import asyncio

import pytest

from spool import collector, repository
from spool.db import connect
from spool.sources.telegram.client import TelegramError
from tests.conftest import FakeSource, make_message, make_update, scalar


async def stored_update_ids(conn) -> list[int]:
    async with conn.execute("SELECT external_update_id FROM raw_updates ORDER BY id") as cursor:
        return [row["external_update_id"] for row in await cursor.fetchall()]


async def cursor_offset(conn) -> int | None:
    account = await repository.upsert_account(conn, "telegram_bot", "bot")
    state = await repository.get_cursor_state(conn, account["id"])
    return state.get("offset")


def updates(*ids: int) -> list:
    return [make_update(i, [make_message(i, text=f"сообщение {i}")]) for i in ids]


async def test_crash_mid_stream_keeps_everything_committed_so_far(conn):
    """Падение посреди потока не должно терять уже принятые апдейты.

    Апдейт коммитится вместе с курсором одной транзакцией, поэтому после
    сбоя в базе ровно то, что успело зафиксироваться, и курсор указывает
    ровно на следующий за ним.
    """
    source = FakeSource("bot", updates(1, 2, 3, 4, 5), poll_error=RuntimeError("сеть отвалилась"),
                        poll_error_after=2)

    with pytest.raises(RuntimeError):
        await collector.run_source(source)

    assert await stored_update_ids(conn) == [1, 2]
    assert await cursor_offset(conn) == 3, "курсор разошёлся с тем, что легло в базу"


async def test_cursor_survives_restart_and_redelivery_does_not_duplicate(conn):
    """Рестарт после сбоя: неподтверждённое доезжает, подтверждённое не двоится.

    Telegram отдаёт апдейты повторно, пока offset не подтверждён, поэтому
    источник при перезапуске сознательно переигрывает уже сохранённый
    апдейт - дубль обязан отсечься уникальным индексом raw_updates.
    """
    first = FakeSource("bot", updates(1, 2, 3, 4, 5), poll_error=RuntimeError("сбой"),
                       poll_error_after=2)
    with pytest.raises(RuntimeError):
        await collector.run_source(first)

    # Второй запуск: тот же источник переигрывает всё начиная с апдейта 2,
    # то есть на один уже сохранённый назад.
    second = FakeSource("bot", updates(2, 3, 4, 5))
    await collector.run_source(second)

    assert second.polled_from[0] == {"offset": 3}, "перезапуск не подхватил курсор из базы"
    assert await stored_update_ids(conn) == [1, 2, 3, 4, 5], "апдейты потерялись или задвоились"
    assert await scalar(conn, "SELECT COUNT(*) FROM messages") == 5
    assert await cursor_offset(conn) == 6


async def test_replay_of_already_stored_updates_changes_nothing(conn):
    """Полный повтор потока - штатная ситуация, не должен ничего менять."""
    await collector.run_source(FakeSource("bot", updates(1, 2, 3)))
    before = await scalar(conn, "SELECT COUNT(*) FROM messages")

    # Курсор сбрасываем руками: так выглядит откат базы к бэкапу или
    # ручное перечитывание истории.
    account = await repository.upsert_account(conn, "telegram_bot", "bot")
    await repository.set_cursor_state(conn, account["id"], {})

    await collector.run_source(FakeSource("bot", updates(1, 2, 3)))

    assert await stored_update_ids(conn) == [1, 2, 3]
    assert await scalar(conn, "SELECT COUNT(*) FROM messages") == before


async def test_update_without_messages_still_moves_cursor(conn):
    """Служебный апдейт сообщений не несёт, но подтвердить его нужно."""
    await collector.run_source(FakeSource("bot", [make_update(1, [])]))

    assert await stored_update_ids(conn) == [1]
    assert await scalar(conn, "SELECT COUNT(*) FROM messages") == 0
    assert await cursor_offset(conn) == 2


async def test_unmigrated_database_raises_named_error(database_file):
    """Без схемы нужна внятная ошибка, а не `no such table` на первом запросе."""
    with pytest.raises(collector.SchemaNotMigratedError) as exc:
        await collector.run_source(FakeSource("bot", updates(1)))

    assert "spool migrate" in str(exc.value)


async def test_unmigrated_database_does_not_trigger_restart_loop(database_file):
    """Перезапуск миграции не накатит, поэтому цикл должен оборваться сразу.

    Таймаут здесь и есть проверка: при возврате бага run_source_forever ушёл
    бы в паузу RECONNECT_DELAY и в бесконечные попытки.
    """
    source = FakeSource("bot", updates(1))

    with pytest.raises(collector.SchemaNotMigratedError):
        await asyncio.wait_for(collector.run_source_forever(source), timeout=1.0)


async def test_forever_stops_source_on_401(migrated):
    """401 не лечится перезапуском: источник останавливается, не роняя остальные."""
    source = FakeSource("bot", updates(1), poll_error=TelegramError(401, "Unauthorized"),
                        poll_error_after=0)

    await asyncio.wait_for(collector.run_source_forever(source), timeout=1.0)

    assert len(source.polled_from) == 1, "источник перезапустился после неисправимого 401"


async def test_messages_from_updates_are_searchable_after_collection(migrated):
    """Сквозная проверка: собранное коллектором сразу находится поиском."""
    await collector.run_source(FakeSource("bot", updates(1, 2)))

    async with connect() as conn:
        rows = await repository.search_messages(conn, "сообщение")
    assert len(rows) == 2


async def test_run_all_exits_nonzero_when_every_source_dies(migrated, monkeypatch):
    """Смерть всех источников - отказ, и код выхода обязан это показывать.

    С кодом 0 оркестратор (Docker с restart: unless-stopped) счёл бы выход
    штатным и перезапускал бы контейнер по кругу, ничем не выдавая ошибку.
    """
    dead = FakeSource("bot", updates(1), poll_error=TelegramError(401, "Unauthorized"))
    monkeypatch.setattr(collector, "build_sources", lambda: [dead])

    with pytest.raises(SystemExit) as exc:
        await collector.run_all()

    assert exc.value.code == 1, "процесс завершился без признака ошибки"


async def test_run_all_survives_death_of_one_source(migrated, monkeypatch):
    """Пока жив хоть один источник, процесс работает - но смерть заметна в логе."""
    dead = FakeSource("dead", updates(1), poll_error=TelegramError(401, "Unauthorized"))
    alive = FakeSource("alive", updates(2))
    monkeypatch.setattr(collector, "build_sources", lambda: [dead, alive])

    # Живой источник поллит бесконечно, поэтому ограничиваем ожидание: важно,
    # что процесс НЕ завершился из-за смерти соседа.
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(collector.run_all(), timeout=0.5)
