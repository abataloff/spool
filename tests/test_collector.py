"""Коллектор: контракт at-least-once и поведение на ненакаченной базе."""

import asyncio
import logging

import pytest

from spool import collector, repository
from spool.db import connect
from spool.models import NormalizedChat, NormalizedReaction, NormalizedUpdate
from spool.sources.telegram.client import TelegramError
from tests.conftest import (
    BASE_TIME,
    FakeSource,
    make_message,
    make_update,
    scalar,
    wait_until,
)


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


async def test_partially_migrated_database_raises_named_error(partially_migrated):
    """Недокаченная база - тот же отказ, что и совсем пустая.

    Раньше проверка смотрела на одну таблицу messages, и такая база коллектор
    не останавливала: он поднимался и падал позже, на первом апдейте, который
    дотягивался до таблицы из непринятой миграции.
    """
    with pytest.raises(collector.SchemaNotMigratedError) as exc:
        await collector.run_source(FakeSource("bot", updates(1)))

    assert "004_admin.sql" in str(exc.value)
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


# --- Отметка живости для панели ---------------------------------------------


class SilentSource(FakeSource):
    """Тихий чат: poll висит без апдейтов, как настоящий long polling."""

    async def poll(self, cursor_state):
        self.polled_from.append(dict(cursor_state))
        await asyncio.Event().wait()
        # Недостижимо, но без yield в теле функция не станет async-генератором.
        yield make_update(0)


async def test_run_source_marks_liveness(conn):
    """После прогона у аккаунта заполнен last_poll_at - панели есть что показать."""
    await collector.run_source(FakeSource("bot", updates(1)))

    assert await scalar(conn, "SELECT last_poll_at FROM accounts") is not None


async def test_heartbeat_beats_while_poll_is_silent(conn, monkeypatch):
    """Биение идёт независимо от апдейтов - иначе тихий чат неотличим от сбоя.

    Стартовую отметку делает сам run_source, поэтому стираем её руками и ждём
    следующую: она может прийти только из фоновой задачи.
    """
    monkeypatch.setattr(collector, "HEARTBEAT_INTERVAL", 0.01)
    task = asyncio.create_task(collector.run_source(SilentSource("bot")))

    async def marked() -> bool:
        return await scalar(conn, "SELECT last_poll_at FROM accounts") is not None

    assert await wait_until(marked), "не появилась стартовая отметка"
    await conn.execute("UPDATE accounts SET last_poll_at = NULL, last_error = 'старый сбой'")
    assert await wait_until(marked), "фоновое биение не отметило живость"
    # Биение пишет error=None, поэтому заодно проверяем требование про
    # обнуление last_error на успешном витке.
    assert await scalar(conn, "SELECT last_error FROM accounts") is None

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_401_reason_recorded_in_last_error(conn):
    """Остановленный навсегда источник должен объяснить панели, почему."""
    source = FakeSource("bot", updates(1), poll_error=TelegramError(401, "Unauthorized"),
                        poll_error_after=0)

    await asyncio.wait_for(collector.run_source_forever(source), timeout=1.0)

    assert "Unauthorized" in await scalar(conn, "SELECT last_error FROM accounts")


async def test_transient_error_recorded_before_restart(conn):
    """Причина падения видна в панели, пока источник ждёт перезапуска."""
    source = FakeSource("bot", updates(1), poll_error=RuntimeError("сеть отвалилась"),
                        poll_error_after=0)
    task = asyncio.create_task(collector.run_source_forever(source))

    async def has_error() -> bool:
        error = await scalar(conn, "SELECT last_error FROM accounts")
        return error is not None

    # Ловим запись во время паузы RECONNECT_DELAY перед перезапуском.
    assert await wait_until(has_error), "причина сбоя не записана в last_error"
    assert "сеть отвалилась" in await scalar(conn, "SELECT last_error FROM accounts")

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_successful_run_clears_last_error(conn):
    """Восстановившийся источник не должен вечно значиться «остановленным»."""
    account = await repository.upsert_account(conn, "telegram_bot", "bot")
    await repository.record_account_error(conn, account["id"], "Telegram API 401")

    await collector.run_source(FakeSource("bot", updates(1)))

    assert await scalar(conn, "SELECT last_error FROM accounts") is None


async def test_error_does_not_refresh_the_liveness_mark(conn):
    """Запись причины сбоя не двигает last_poll_at.

    Иначе крашлупящийся источник выглядел бы свежим: «отметился секунду назад,
    но с ошибкой» читается как рабочий с помехой, а не как остановленный.
    """
    account = await repository.upsert_account(conn, "telegram_bot", "bot")
    await repository.mark_account_polled(conn, account["id"])
    before = await scalar(conn, "SELECT last_poll_at FROM accounts")

    await repository.record_account_error(conn, account["id"], "Telegram API 401")

    assert await scalar(conn, "SELECT last_poll_at FROM accounts") == before
    assert await scalar(conn, "SELECT last_error FROM accounts") == "Telegram API 401"


async def test_failing_heartbeat_does_not_replace_the_real_error(monkeypatch, conn):
    """Падение задачи-биения не подменяет причину выхода из run_source.

    Биение открывает своё соединение, и оно может не открыться - например,
    сосед держит базу в EXCLUSIVE. Если бы наружу уходило это исключение,
    401 превращался бы в «database is locked»: источник вместо штатной
    остановки уходил бы в вечный перезапуск, а панель показывала бы ложный
    диагноз - ровно то, против чего отметка живости и делалась.
    """
    started = asyncio.Event()

    async def broken_heartbeat(label: str, account_id: int) -> None:
        started.set()
        raise RuntimeError("биение сломалось")

    monkeypatch.setattr(collector, "_heartbeat", broken_heartbeat)

    # poll_error_after=1, а не сразу: падение на первом же витке случается
    # раньше первого await, задача-биение не успевает даже начаться, и тест
    # проходил бы при любой обработке - проверено, на изломе он был зелёным.
    source = FakeSource(
        "bot", updates(1), poll_error=TelegramError(401, "Unauthorized"), poll_error_after=1
    )
    with pytest.raises(TelegramError) as excinfo:
        await collector.run_source(source)

    assert started.is_set(), "биение не успело упасть - тест ничего не проверил"
    assert excinfo.value.code == 401, "наружу ушла ошибка биения вместо настоящей"


async def test_log_counts_reactions_separately_from_messages(conn, caplog):
    """В журнале у апдейта реакций своя цифра, а не «сообщений: 0».

    Апдейт реакций сообщений не приносит, и со счётчиком одних сообщений
    запись о нём неотличима от пустой. Разбирать по такому журналу «реакции на
    канал не появляются» нечем: «апдейты реакций идут и пишутся» и «Telegram их
    не шлёт, потому что бот не администратор или allowed_updates не доехал» -
    две разные причины с разным лечением.
    """
    reaction_update = NormalizedUpdate(
        external_update_id=1234,
        payload={"update_id": 1234},
        reactions=[
            NormalizedReaction(
                chat=NormalizedChat(external_chat_id="-1001234567890", type="channel"),
                external_message_id=55,
                date=BASE_TIME,
                reactions=[{"type": "emoji", "emoji": "👍", "total_count": 3}],
            )
        ],
    )

    with caplog.at_level(logging.INFO):
        await collector.run_source(FakeSource("bot", [reaction_update]))

    stored = [r.getMessage() for r in caplog.records if "Апдейт 1234 сохранён" in r.getMessage()]
    assert stored == ["[bot] Апдейт 1234 сохранён, сообщений: 0, реакций: 1"]
