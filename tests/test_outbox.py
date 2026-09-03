"""Очередь исходящих: аренда, протухшие аренды, лимиты и разбор ошибок."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from spool import repository
from spool.config import settings
from spool.db import now_db_time, to_db_time
from spool.outbox import worker
from spool.sources.telegram.client import TelegramError
from tests.conftest import FakeSource, scalar, seed_chat, wait_until


async def enqueue(conn, chat_id: int, count: int = 1, prefix: str = "msg") -> list[int]:
    ids = []
    for i in range(count):
        row = await repository.enqueue_outbox(conn, chat_id, f"{prefix} {i}", f"{prefix}-{i}")
        ids.append(row["id"])
    return ids


async def lease(conn, outbox_id: int, age_seconds: float) -> None:
    """Ставит запись в sending так, будто её арендовали age_seconds назад.

    Момент аренды хранится в next_attempt_at - именно по нему requeue_stale
    отличает протухшую аренду от свежей.
    """
    await conn.execute(
        "UPDATE outbox SET status = 'sending', next_attempt_at = ? WHERE id = ?",
        (to_db_time(datetime.now(UTC) - timedelta(seconds=age_seconds)), outbox_id),
    )


async def status_of(conn, outbox_id: int) -> str:
    return await scalar(conn, "SELECT status FROM outbox WHERE id = ?", (outbox_id,))


# --- Аренда ---------------------------------------------------------------


async def test_claim_batch_never_hands_out_the_same_row_twice(conn):
    """Два воркера не должны получить одну запись - иначе адресат получит дубль."""
    seeded = await seed_chat(conn)
    await enqueue(conn, seeded.chat_id, count=3)

    first = {row["id"] for row in await worker._claim_batch(conn, limit=2)}
    second = {row["id"] for row in await worker._claim_batch(conn, limit=2)}

    assert len(first) == 2
    assert not (first & second), f"запись арендована дважды: {first & second}"
    assert len(first | second) == 3
    assert await worker._claim_batch(conn, limit=10) == [], "арендовано больше, чем стояло"


async def test_claim_batch_skips_deferred_rows(conn):
    """Записи с будущим next_attempt_at в аренду не берутся."""
    seeded = await seed_chat(conn)
    (outbox_id,) = await enqueue(conn, seeded.chat_id)
    await conn.execute(
        "UPDATE outbox SET next_attempt_at = ? WHERE id = ?",
        (to_db_time(datetime.now(UTC) + timedelta(minutes=5)), outbox_id),
    )
    assert await worker._claim_batch(conn) == []


# --- Протухшие аренды -----------------------------------------------------


async def test_requeue_stale_returns_expired_lease_and_counts_attempt(conn):
    """Воркер, убитый между арендой и результатом, оставляет запись в sending.

    Снять её некому, поэтому без requeue_stale исходящее молча зависает
    навсегда. Возврат считается попыткой - иначе запись, роняющая воркер,
    крутилась бы вечно мимо outbox_max_attempts.
    """
    seeded = await seed_chat(conn)
    (outbox_id,) = await enqueue(conn, seeded.chat_id)
    await lease(conn, outbox_id, worker.SENDING_LEASE.total_seconds() + 60)

    assert await worker.requeue_stale(conn) == (1, 0)
    assert await status_of(conn, outbox_id) == "pending"
    assert await scalar(conn, "SELECT attempts FROM outbox WHERE id = ?", (outbox_id,)) == 1
    assert await scalar(conn, "SELECT last_error FROM outbox WHERE id = ?", (outbox_id,))


async def test_requeue_stale_leaves_fresh_lease_alone(conn):
    """Отправка в процессе - не протухшая аренда: перехват дал бы дубль."""
    seeded = await seed_chat(conn)
    (outbox_id,) = await enqueue(conn, seeded.chat_id)
    await lease(conn, outbox_id, 10)

    assert await worker.requeue_stale(conn) == (0, 0)
    assert await status_of(conn, outbox_id) == "sending"


async def test_requeue_stale_gives_up_after_max_attempts(conn, monkeypatch):
    monkeypatch.setattr(settings, "outbox_max_attempts", 2)
    seeded = await seed_chat(conn)
    (outbox_id,) = await enqueue(conn, seeded.chat_id)
    stale_age = worker.SENDING_LEASE.total_seconds() + 60

    await lease(conn, outbox_id, stale_age)
    assert await worker.requeue_stale(conn) == (1, 0)

    await lease(conn, outbox_id, stale_age)
    assert await worker.requeue_stale(conn) == (0, 1), "лимит попыток не сработал"
    assert await status_of(conn, outbox_id) == "failed"
    assert await scalar(conn, "SELECT attempts FROM outbox WHERE id = ?", (outbox_id,)) == 2


async def test_stale_lease_is_recovered_by_periodic_check_inside_loop(conn, monkeypatch):
    """Регрессия на issue #3: проверки протухших аренд только на старте мало.

    Сценарий бага: воркер арендовал запись и через десяток секунд умер. При
    перезапуске стартовая проверка видит аренду свежей - SENDING_LEASE ещё не
    истёк - и не трогает её. Если других проверок нет, запись остаётся в
    sending навсегда: исходящее потеряно молча, без единой ошибки в логе.
    Здесь ход времени имитируется обнулением SENDING_LEASE уже после старта,
    так что вернуть запись может только периодическая проверка внутри цикла.
    """
    seeded = await seed_chat(conn)
    (stuck_id,) = await enqueue(conn, seeded.chat_id, prefix="stuck")
    await lease(conn, stuck_id, 10)
    (sentinel_id,) = await enqueue(conn, seeded.chat_id, prefix="sentinel")

    source = FakeSource(label="bot")
    monkeypatch.setattr(worker, "build_sources", lambda: [source])
    monkeypatch.setattr(worker, "STALE_CHECK_INTERVAL", 0.0)
    monkeypatch.setattr(settings, "outbox_poll_interval", 0.01)

    task = asyncio.create_task(worker.run())
    try:
        # Отправленный sentinel означает, что стартовая проверка уже отработала
        # и цикл крутится: до него в run() ничего другого не осталось.
        assert await wait_until(lambda: _is(conn, sentinel_id, "sent")), "воркер не запустился"
        assert await status_of(conn, stuck_id) == "sending", (
            "стартовая проверка забрала свежую аренду - тест проверяет не то, что нужно"
        )

        # «Прошли пять минут»: аренда протухла, но стартовая проверка давно позади.
        monkeypatch.setattr(worker, "SENDING_LEASE", timedelta(0))

        recovered = await wait_until(lambda: _not(conn, stuck_id, "sending"))
        assert recovered, (
            "протухшая аренда не возвращена периодической проверкой: запись "
            "навсегда осталась в sending, исходящее потеряно (issue #3)"
        )
        assert await scalar(conn, "SELECT attempts FROM outbox WHERE id = ?", (stuck_id,)) == 1
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def _is(conn, outbox_id: int, status: str) -> bool:
    return await status_of(conn, outbox_id) == status


async def _not(conn, outbox_id: int, status: str) -> bool:
    return await status_of(conn, outbox_id) != status


# --- Лимит на чат ---------------------------------------------------------


async def test_per_chat_limit_defers_the_rest_without_burning_attempts(conn):
    """Свой троттлинг - не ошибка отправки: попытки за него сжигаться не должны.

    Иначе многословный чат сам загонял бы свои сообщения в failed, ни разу
    не дойдя до Telegram.
    """
    seeded = await seed_chat(conn, chat_type="group")
    ids = await enqueue(conn, seeded.chat_id, count=5)
    source = FakeSource(label="bot")
    limiter = worker.ChatRateLimiter(limit=2, window=60.0)

    sent = await worker.process_once(conn, {"bot": source}, limiter)

    assert sent == 2, "за проход в один чат ушло больше лимита"
    assert len(source.sent) == 2
    now = now_db_time()
    for outbox_id in ids[2:]:
        assert await status_of(conn, outbox_id) == "pending", "отложенное не вернулось в pending"
        assert await scalar(conn, "SELECT attempts FROM outbox WHERE id = ?", (outbox_id,)) == 0, (
            "троттлинг сжёг попытку отправки"
        )
        next_at = await scalar(
            conn, "SELECT next_attempt_at FROM outbox WHERE id = ?", (outbox_id,)
        )
        assert next_at > now, "отложенная запись готова к отправке прямо сейчас"


async def test_per_chat_limit_does_not_block_other_chats(conn):
    seeded = await seed_chat(conn, external_chat_id="100", chat_type="group")
    other = await seed_chat(conn, external_chat_id="200", chat_type="group")
    await enqueue(conn, seeded.chat_id, count=2, prefix="a")
    await enqueue(conn, other.chat_id, count=1, prefix="b")
    limiter = worker.ChatRateLimiter(limit=1, window=60.0)

    sent = await worker.process_once(conn, {"bot": FakeSource(label="bot")}, limiter)

    assert sent == 2, "лимит одного чата задержал отправку в другой"


# --- Разбор ошибок отправки -----------------------------------------------


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        (429, "pending"),   # rate limit - временное, повторяем
        (500, "pending"),   # сбой на стороне Telegram - временное
        (502, "pending"),
        (400, "failed"),    # негодный запрос - повтор даст ровно то же
        (403, "failed"),    # бот заблокирован пользователем
        (404, "failed"),
    ],
)
async def test_send_errors_are_split_into_retryable_and_permanent(conn, code, expected):
    """Постоянную ошибку нельзя ретраить, а временную - хоронить в failed."""
    seeded = await seed_chat(conn)
    (outbox_id,) = await enqueue(conn, seeded.chat_id)
    source = FakeSource(label="bot", send_effects=[TelegramError(code, "ошибка")])

    sent = await worker.process_once(conn, {"bot": source}, worker.ChatRateLimiter())

    assert sent == 0
    assert await status_of(conn, outbox_id) == expected, f"код {code} обработан не так"
    assert await scalar(conn, "SELECT attempts FROM outbox WHERE id = ?", (outbox_id,)) == 1


async def test_unexpected_error_is_retried(conn):
    """Неопознанный сбой (сеть, баг) считаем временным: терять исходящее хуже."""
    seeded = await seed_chat(conn)
    (outbox_id,) = await enqueue(conn, seeded.chat_id)
    source = FakeSource(label="bot", send_effects=[RuntimeError("что-то пошло не так")])

    await worker.process_once(conn, {"bot": source}, worker.ChatRateLimiter())

    assert await status_of(conn, outbox_id) == "pending"


async def test_missing_source_fails_without_retry(conn):
    """Метки аккаунта нет среди источников - ретраи это не починят."""
    seeded = await seed_chat(conn, label="bot")
    (outbox_id,) = await enqueue(conn, seeded.chat_id)

    sources = {"другой": FakeSource(label="другой")}
    await worker.process_once(conn, sources, worker.ChatRateLimiter())

    assert await status_of(conn, outbox_id) == "failed"


async def test_retry_after_permanent_failure_stops_at_max_attempts(conn, monkeypatch):
    monkeypatch.setattr(settings, "outbox_max_attempts", 2)
    seeded = await seed_chat(conn)
    (outbox_id,) = await enqueue(conn, seeded.chat_id)
    limiter = worker.ChatRateLimiter()

    for _ in range(2):
        source = FakeSource(label="bot", send_effects=[TelegramError(500, "упал")])
        await conn.execute(
            "UPDATE outbox SET next_attempt_at = ? WHERE id = ?", (now_db_time(), outbox_id)
        )
        await worker.process_once(conn, {"bot": source}, limiter)

    assert await status_of(conn, outbox_id) == "failed"
    assert await scalar(conn, "SELECT attempts FROM outbox WHERE id = ?", (outbox_id,)) == 2


# --- Успешная отправка ----------------------------------------------------


async def test_successful_send_records_outgoing_message(conn):
    """Отправленное обязано лечь в общую историю - иначе архив односторонний."""
    seeded = await seed_chat(conn)
    (outbox_id,) = await enqueue(conn, seeded.chat_id, prefix="привет")
    source = FakeSource(label="bot")

    sent = await worker.process_once(conn, {"bot": source}, worker.ChatRateLimiter())

    assert sent == 1
    assert await status_of(conn, outbox_id) == "sent"
    assert await scalar(
        conn, "SELECT external_message_id FROM outbox WHERE id = ?", (outbox_id,)
    ) is not None

    async with conn.execute(
        "SELECT chat_id, direction, text FROM messages WHERE direction = 'out'"
    ) as cursor:
        rows = [dict(row) for row in await cursor.fetchall()]
    assert len(rows) == 1, "исходящее не попало в messages"
    assert rows[0]["chat_id"] == seeded.chat_id, "исходящее записано не в тот чат"
    assert rows[0]["text"] == "привет 0"
    assert source.sent[0]["external_chat_id"] == seeded.external_chat_id


async def test_successful_send_passes_parse_mode_through(conn):
    """parse_mode должен доехать от постановки в очередь до самой отправки."""
    seeded = await seed_chat(conn)
    await repository.enqueue_outbox(conn, seeded.chat_id, "<b>жирно</b>", "k", parse_mode="HTML")
    source = FakeSource(label="bot")

    await worker.process_once(conn, {"bot": source}, worker.ChatRateLimiter())

    assert source.sent[0]["parse_mode"] == "HTML"


# --- Лимитер --------------------------------------------------------------


def test_rate_limiter_opens_slot_after_window():
    limiter = worker.ChatRateLimiter(limit=2, window=60.0)
    limiter.record(1, now=0.0)
    limiter.record(1, now=1.0)

    assert limiter.retry_after(1, now=2.0) == pytest.approx(58.0)
    assert limiter.retry_after(2, now=2.0) == 0.0, "лимит одного чата затронул другой"
    assert limiter.retry_after(1, now=61.5) == 0.0, "слот не освободился после окна"


def test_rate_limiter_sweep_drops_idle_chats():
    """Без уборки словарь рос бы на каждый новый chat_id и не уменьшался."""
    limiter = worker.ChatRateLimiter(limit=2, window=60.0)
    limiter.record(1, now=0.0)
    limiter.sweep(now=120.0)
    assert limiter._sent == {}


async def test_private_chat_is_not_throttled_by_the_group_window(conn):
    """Окно 20/минуту - лимит Telegram на группы, в личке потолок выше.

    Основной сценарий сервиса - ассистент в личной переписке, и общее окно
    откладывало бы там 21-е сообщение подряд почти на минуту, не нарушая при
    этом ни одного лимита.
    """
    seeded = await seed_chat(conn, chat_type="private")
    await enqueue(conn, seeded.chat_id, count=5)
    source = FakeSource(label="bot")
    limiter = worker.ChatRateLimiter(limit=2, window=60.0)

    sent = await worker.process_once(conn, {"bot": source}, limiter)

    assert sent == 5, "личка придержана оконным лимитом, хотя он только для групп"
    assert await scalar(conn, "SELECT COUNT(*) FROM outbox WHERE status = 'pending'") == 0


async def test_unknown_chat_type_is_throttled(conn):
    """Незнакомый тип чата придерживаем: лишняя задержка дешевле серии 429."""
    seeded = await seed_chat(conn, chat_type="supergroup")
    await enqueue(conn, seeded.chat_id, count=5)
    source = FakeSource(label="bot")
    limiter = worker.ChatRateLimiter(limit=2, window=60.0)

    sent = await worker.process_once(conn, {"bot": source}, limiter)

    assert sent == 2, "супергруппа не ограничена оконным лимитом"


# --- Старт воркера --------------------------------------------------------


async def test_worker_refuses_to_start_on_partially_migrated_database(
    partially_migrated, monkeypatch
):
    """Воркер не крутится на недокаченной базе, даже если запущен мимо CLI.

    Своя проверка схемы внутри run() страхует ровно этот запуск - не командой
    `spool outbox`, а напрямую (свой супервизор, `docker run ... python -c`), -
    но покрыта не была: замена ensure_schema на `pass` не роняла ни одного
    теста. Без неё воркер поднимается на базе 001-003 (outbox там уже есть) и
    отваливается позже, невнятным `no such table` в вечном цикле перезапусков.

    wait_for, а не голый await: пропажа проверки не даёт исключения, а уводит
    воркер в бесконечный цикл, и тест обязан покраснеть, а не повиснуть.
    """
    source = FakeSource(label="bot")
    monkeypatch.setattr(worker, "build_sources", lambda: [source])
    monkeypatch.setattr(settings, "outbox_poll_interval", 0.01)

    with pytest.raises(RuntimeError) as excinfo:
        await asyncio.wait_for(worker.run(), timeout=5.0)

    assert "004_admin.sql" in str(excinfo.value), f"не названо, чего не хватает: {excinfo.value}"
    assert "spool migrate" in str(excinfo.value), "не сказано, что выполнить"
    assert source.closed, "источник не закрыт: соединение с Telegram осталось висеть"
