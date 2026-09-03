"""Очередь вложений и воркер выкачки: постановка, дедуп, аренда, разбор ошибок.

Все проверки тут про молчаливые потери: файл, который никто не поставил в
очередь, файл, который качается вечно заново, и файл, зависший в downloading
после падения воркера, одинаково незаметны - в архиве просто останется
описание без картинки.
"""

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from spool import repository
from spool.config import settings
from spool.db import to_db_time
from spool.media import backfill, worker
from spool.sources.telegram.client import FileTooLargeError, TelegramError
from tests.conftest import DownloadingSource, make_media, make_message, scalar, wait_until


async def account_id(conn, label: str = "bot") -> int:
    account = await repository.upsert_account(conn, "telegram_bot", label)
    return account["id"]


async def store(conn, acc: int, external_message_id: int = 1, **kwargs) -> int:
    return await repository.store_message(
        conn, acc, "telegram_bot", make_message(external_message_id, **kwargs)
    )


async def media_rows(conn) -> list[dict]:
    async with conn.execute("SELECT * FROM media_files ORDER BY id") as cursor:
        return [dict(row) for row in await cursor.fetchall()]


async def only_media_row(conn) -> dict:
    rows = await media_rows(conn)
    assert len(rows) == 1, f"ожидалась одна запись media_files, а их {len(rows)}"
    return rows[0]


async def status_of(conn, media_id: int) -> str:
    return await scalar(conn, "SELECT status FROM media_files WHERE id = ?", (media_id,))


async def media_file_id_of(conn, message_id: int) -> int | None:
    return await scalar(conn, "SELECT media_file_id FROM messages WHERE id = ?", (message_id,))


async def lease(conn, media_id: int, age_seconds: float) -> None:
    """Ставит запись в downloading так, будто её арендовали age_seconds назад.

    Момент аренды лежит в next_attempt_at - по нему requeue_stale_media и
    отличает протухшую аренду от идущей прямо сейчас закачки.
    """
    await conn.execute(
        "UPDATE media_files SET status = 'downloading', next_attempt_at = ? WHERE id = ?",
        (to_db_time(datetime.now(UTC) - timedelta(seconds=age_seconds)), media_id),
    )


# --- Постановка в очередь -------------------------------------------------


async def test_message_with_attachment_is_queued_as_pending(conn):
    """Без записи в очереди файл не скачает никто, а file_id со временем протухнет."""
    acc = await account_id(conn)
    message_id = await store(
        conn, acc, 1, media=make_media("uniq-1", media_type="photo", file_id="file-1")
    )

    row = await only_media_row(conn)
    assert row["status"] == "pending"
    assert row["source"] == "telegram_bot"
    assert row["file_unique_id"] == "uniq-1"
    assert row["file_id"] == "file-1"
    assert row["type"] == "photo"
    assert row["local_path"] is None
    assert await media_file_id_of(conn, message_id) == row["id"], (
        "сообщение не привязано к файлу - связь потеряна, файл ничей"
    )


async def test_attachment_without_file_creates_no_media_row(conn):
    """location/contact качать нечего: пустая запись только копила бы попытки."""
    acc = await account_id(conn)
    message_id = await store(
        conn, acc, 1, media=make_media(None, media_type="location", file_size=None)
    )

    assert await media_rows(conn) == []
    assert await media_file_id_of(conn, message_id) is None


async def test_skipped_type_is_recorded_but_does_not_occupy_the_queue(conn):
    """Стикер помечается skipped: это ответ «файла не будет», а не «ещё качается».

    Пустой media_file_id был бы неотличим от «до файла ещё не дошли руки», а
    воркеру такая запись работы давать не должна.
    """
    acc = await account_id(conn)
    message_id = await store(conn, acc, 1, media=make_media("uniq-st", media_type="sticker"))

    row = await only_media_row(conn)
    assert row["status"] == "skipped"
    assert row["last_error"], "не указана причина пропуска"
    assert await media_file_id_of(conn, message_id) == row["id"]
    assert await repository.claim_media_batch(conn, 10) == [], "skipped занял очередь"


async def test_declared_size_over_the_limit_is_skipped_immediately(conn):
    """Bot API такой файл не отдаст - ставить его в очередь значит сжечь все попытки."""
    acc = await account_id(conn)
    await store(
        conn,
        acc,
        1,
        media=make_media("uniq-big", media_type="video", file_size=settings.media_max_size + 1),
    )

    row = await only_media_row(conn)
    assert row["status"] == "skipped"
    assert str(settings.media_max_size) in row["last_error"]
    assert await repository.claim_media_batch(conn, 10) == []


async def test_size_exactly_at_the_limit_is_still_queued(conn):
    """Предел включительный: ровно 20 МБ Bot API ещё отдаёт."""
    acc = await account_id(conn)
    await store(
        conn,
        acc,
        1,
        media=make_media("uniq-edge", media_type="video", file_size=settings.media_max_size),
    )

    assert (await only_media_row(conn))["status"] == "pending"


async def test_media_disabled_creates_no_rows(conn, monkeypatch):
    """При выключенной выкачке очередь копила бы работу, которую никто не делает."""
    monkeypatch.setattr(settings, "media_enabled", False)
    acc = await account_id(conn)
    message_id = await store(conn, acc, 1, media=make_media("uniq-off"))

    assert await media_rows(conn) == []
    assert await media_file_id_of(conn, message_id) is None
    assert await scalar(conn, "SELECT media FROM messages WHERE id = ?", (message_id,)), (
        "описание вложения обязано сохраниться даже с выключенной выкачкой"
    )


# --- Дедуп по file_unique_id ----------------------------------------------


async def test_same_file_in_two_messages_is_stored_once(conn):
    """Пересланная картинка не должна качаться повторно на каждую пересылку."""
    acc = await account_id(conn)
    first = await store(conn, acc, 1, media=make_media("uniq-dup", file_id="старый-file-id"))
    second = await store(conn, acc, 2, media=make_media("uniq-dup", file_id="свежий-file-id"))

    row = await only_media_row(conn)
    assert await media_file_id_of(conn, first) == row["id"]
    assert await media_file_id_of(conn, second) == row["id"], (
        "второе сообщение осталось без ссылки на файл"
    )
    assert row["file_id"] == "свежий-file-id", (
        "file_id не обновлён: старым файл может уже не скачаться"
    )


async def test_dedup_does_not_reset_status_of_an_already_downloaded_file(conn):
    """Ключевое: встреча того же файла не возвращает его в очередь.

    Иначе каждая пересылка старой картинки сбрасывала бы done в pending, и
    архив вечно перекачивал бы одно и то же, не двигаясь вперёд.
    """
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-done", file_id="старый"))
    row = await only_media_row(conn)
    await repository.mark_media_done(conn, row["id"], "un/uniq-done.jpg", 4096)

    await store(conn, acc, 2, media=make_media("uniq-done", file_id="свежий", file_size=1024))

    row = await only_media_row(conn)
    assert row["status"] == "done", "скачанный файл вернулся в очередь"
    assert row["local_path"] == "un/uniq-done.jpg", "путь к скачанному файлу затёрт"
    assert row["file_size"] == 4096, "реальный размер затёрт заявленным из апдейта"
    assert row["file_id"] == "свежий", "file_id всё-таки должен обновляться"
    assert await repository.claim_media_batch(conn, 10) == []


async def test_dedup_does_not_resurrect_a_skipped_file(conn):
    """Пропущенный по типу файл не должен возвращаться в очередь от пересылок."""
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-st", media_type="sticker"))
    await store(conn, acc, 2, media=make_media("uniq-st", media_type="sticker"))

    assert (await only_media_row(conn))["status"] == "skipped"
    assert await repository.claim_media_batch(conn, 10) == []


async def test_failed_file_returns_to_the_queue_on_a_fresh_file_id(conn):
    """Тот самый сценарий, ради которого писалась вся подсистема.

    Старое вложение протухло и ушло в failed, но ту же картинку прислали
    заново - и свежим file_id её ещё можно забрать. Если статус остаётся
    failed, файл не скачает уже никто и никогда, хотя данные для этого есть.
    """
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1", file_id="протухший"))
    media_id = (await only_media_row(conn))["id"]
    await repository.mark_media_failed(conn, media_id, 4, "file_id протух", retry=False)
    # Пауза от последней неудачи не должна пережить воскрешение: иначе запись
    # числится pending, но воркеру не достаётся.
    await conn.execute(
        "UPDATE media_files SET next_attempt_at = ? WHERE id = ?",
        (to_db_time(datetime.now(UTC) + timedelta(days=1)), media_id),
    )

    second = await store(conn, acc, 2, media=make_media("uniq-1", file_id="свежий"))

    row = await only_media_row(conn)
    assert row["status"] == "pending", "запись с рабочим file_id осталась похороненной"
    assert row["file_id"] == "свежий"
    assert row["attempts"] == 0, "попытки мёртвого file_id пережили воскрешение"
    assert row["last_error"] is None, "у воскрешённой записи осталась старая ошибка"
    assert await media_file_id_of(conn, second) == media_id
    assert [claimed["id"] for claimed in await repository.claim_media_batch(conn, 10)] == [
        media_id
    ], "воскрешённая запись до воркера не доехала"


async def test_failed_file_with_the_same_file_id_stays_failed(conn):
    """Тот же file_id - та же неудача: возврат в очередь дал бы вечный круг.

    Пересылок одного сообщения бывают десятки, и каждая заново запускала бы
    полный цикл попыток по заведомо мёртвому file_id.
    """
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1", file_id="протухший"))
    media_id = (await only_media_row(conn))["id"]
    await repository.mark_media_failed(conn, media_id, 4, "file_id протух", retry=False)

    await store(conn, acc, 2, media=make_media("uniq-1", file_id="протухший"))

    row = await only_media_row(conn)
    assert row["status"] == "failed"
    assert row["attempts"] == 5, "счётчик попыток обнулился без единой причины"
    assert row["last_error"], "причина неудачи затёрта"
    assert await repository.claim_media_batch(conn, 10) == [], "мёртвый file_id занял очередь"


async def test_failed_file_is_not_revived_when_settings_say_not_to_download(conn):
    """Воскрешать в очередь стоит только то, что по настройкам вообще качают.

    Иначе файл, который Bot API не отдаёт по размеру, вернулся бы в pending
    ради гарантированной серии ошибок.
    """
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1", media_type="video", file_id="протухший"))
    media_id = (await only_media_row(conn))["id"]
    await repository.mark_media_failed(conn, media_id, 4, "file_id протух", retry=False)

    await store(
        conn,
        acc,
        2,
        media=make_media(
            "uniq-1",
            media_type="video",
            file_id="свежий",
            file_size=settings.media_max_size + 1,
        ),
    )

    assert (await only_media_row(conn))["status"] == "failed"
    assert await repository.claim_media_batch(conn, 10) == []


async def test_skipped_file_is_not_resurrected_even_by_a_fresh_file_id(conn):
    """Зеркало к воскрешению failed: осознанно пропущенный файл оживать не должен.

    Размер объявлен не всегда, поэтому та же картинка легко приходит второй раз
    со свежим file_id и без file_size - и это не повод тянуть файл, который
    Bot API уже отказался отдавать.
    """
    acc = await account_id(conn)
    await store(
        conn,
        acc,
        1,
        media=make_media(
            "uniq-big", media_type="video", file_id="старый", file_size=settings.media_max_size + 1
        ),
    )

    await store(
        conn, acc, 2, media=make_media("uniq-big", media_type="video", file_id="свежий",
                                       file_size=None)
    )

    row = await only_media_row(conn)
    assert row["status"] == "skipped", "пропущенный файл вернулся в очередь"
    assert row["file_id"] == "свежий", "file_id всё-таки должен обновляться"
    assert await repository.claim_media_batch(conn, 10) == []


async def test_different_files_are_stored_separately(conn):
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-a"))
    await store(conn, acc, 2, media=make_media("uniq-b"))

    assert len(await media_rows(conn)) == 2


# --- Состояние выкачки в выдаче -------------------------------------------


async def test_get_messages_exposes_media_status_and_path(conn):
    """Потребитель должен отличать «файл вот тут» от «ещё качается» и «не будет»."""
    acc = await account_id(conn)
    with_file = await store(conn, acc, 1, media=make_media("uniq-1"))
    plain = await store(conn, acc, 2, media=None)
    row = await only_media_row(conn)
    await repository.mark_media_done(conn, row["id"], "un/uniq-1.jpg", 10)

    chat_id = await scalar(conn, "SELECT chat_id FROM messages WHERE id = ?", (with_file,))
    by_id = {m["id"]: m for m in await repository.get_messages(conn, chat_id)}

    assert by_id[with_file]["media_status"] == "done"
    assert by_id[with_file]["media_local_path"] == "un/uniq-1.jpg"
    assert by_id[plain]["media_status"] is None
    assert by_id[plain]["media_local_path"] is None


# --- Аренда ---------------------------------------------------------------


async def test_claim_batch_never_hands_out_the_same_row_twice(conn):
    """Два воркера не должны получить одну запись - иначе файл качается дважды."""
    acc = await account_id(conn)
    for i in range(3):
        await store(conn, acc, i + 1, media=make_media(f"uniq-{i}"))

    first = {row["id"] for row in await repository.claim_media_batch(conn, 2)}
    second = {row["id"] for row in await repository.claim_media_batch(conn, 2)}

    assert len(first) == 2
    assert not (first & second), f"запись арендована дважды: {first & second}"
    assert len(first | second) == 3
    assert await repository.claim_media_batch(conn, 10) == [], "арендовано больше, чем стояло"


async def test_claim_batch_skips_deferred_rows(conn):
    """Запись с будущим next_attempt_at ждёт своей паузы после ошибки."""
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1"))
    await conn.execute(
        "UPDATE media_files SET next_attempt_at = ?",
        (to_db_time(datetime.now(UTC) + timedelta(minutes=5)),),
    )

    assert await repository.claim_media_batch(conn, 10) == []


async def test_claim_batch_reports_the_account_of_the_latest_message(conn):
    """file_id действителен только для того бота, который его получил.

    Тот же файл встречается в сообщениях разных ботов; качать надо от имени
    того, чей file_id сейчас лежит в записи, - иначе Telegram ответит
    «file not found», и файл молча уйдёт в failed.
    """
    first_bot = await account_id(conn, "первый")
    second_bot = await account_id(conn, "второй")
    await store(conn, first_bot, 1, media=make_media("uniq-dup", file_id="от-первого"))
    await store(conn, second_bot, 2, media=make_media("uniq-dup", file_id="от-второго"))

    (row,) = await repository.claim_media_batch(conn, 10)

    assert row["file_id"] == "от-второго"
    assert row["account_label"] == "второй"


# --- Протухшие аренды -----------------------------------------------------


async def test_requeue_stale_returns_expired_lease_and_counts_attempt(conn):
    """Воркер, убитый между арендой и результатом, оставляет запись в downloading.

    Снять её больше некому: без возврата файл не скачается никогда, и ни одной
    ошибки в логе при этом не появится.
    """
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1"))
    row = await only_media_row(conn)
    await lease(conn, row["id"], worker.DOWNLOADING_LEASE.total_seconds() + 60)

    assert await repository.requeue_stale_media(conn, worker.DOWNLOADING_LEASE) == (1, 0)

    row = await only_media_row(conn)
    assert row["status"] == "pending"
    assert row["attempts"] == 1, "возврат не засчитан попыткой: файл крутился бы вечно"
    assert row["last_error"]


async def test_requeue_stale_leaves_a_fresh_lease_alone(conn):
    """Идущая закачка - не протухшая аренда: перехват качал бы файл дважды."""
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1"))
    row = await only_media_row(conn)
    await lease(conn, row["id"], 10)

    assert await repository.requeue_stale_media(conn, worker.DOWNLOADING_LEASE) == (0, 0)
    assert await status_of(conn, row["id"]) == "downloading"


async def test_requeue_stale_gives_up_after_max_attempts(conn, monkeypatch):
    monkeypatch.setattr(settings, "media_max_attempts", 2)
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1"))
    media_id = (await only_media_row(conn))["id"]
    stale_age = worker.DOWNLOADING_LEASE.total_seconds() + 60

    await lease(conn, media_id, stale_age)
    assert await repository.requeue_stale_media(conn, worker.DOWNLOADING_LEASE) == (1, 0)

    await lease(conn, media_id, stale_age)
    assert await repository.requeue_stale_media(conn, worker.DOWNLOADING_LEASE) == (0, 1)
    assert await status_of(conn, media_id) == "failed"


async def test_stale_lease_is_recovered_by_periodic_check_inside_loop(conn, monkeypatch):
    """Регрессия того же класса, что issue #3 в outbox: одной проверки на старте мало.

    Сценарий: воркер арендовал файл и через десяток секунд умер. При
    перезапуске стартовая проверка видит аренду свежей - DOWNLOADING_LEASE в
    пятнадцать минут ещё не истёк - и запись не трогает. Если других проверок
    нет, файл навсегда остаётся в downloading: не качается, в очереди не
    числится, в логах пусто.

    Ход времени имитируется обнулением DOWNLOADING_LEASE уже ПОСЛЕ старта
    воркера, поэтому вернуть запись может только периодическая проверка внутри
    цикла - стартовая к этому моменту давно позади.
    """
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-stuck"))
    stuck_id = (await only_media_row(conn))["id"]
    await lease(conn, stuck_id, 10)
    await store(conn, acc, 2, media=make_media("uniq-sentinel"))
    sentinel_id = await scalar(
        conn, "SELECT id FROM media_files WHERE file_unique_id = 'uniq-sentinel'"
    )

    source = DownloadingSource(label="bot")
    monkeypatch.setattr(worker, "build_sources", lambda: [source])
    monkeypatch.setattr(worker, "STALE_CHECK_INTERVAL", 0.0)
    monkeypatch.setattr(settings, "media_poll_interval", 0.01)

    task = asyncio.create_task(worker.run())
    try:
        # Скачанный sentinel означает, что стартовая проверка уже позади и
        # цикл крутится: больше в run() до цикла ничего нет.
        assert await wait_until(lambda: _is(conn, sentinel_id, "done")), "воркер не запустился"
        assert await status_of(conn, stuck_id) == "downloading", (
            "стартовая проверка забрала свежую аренду - тест проверяет не то, что нужно"
        )

        # «Прошло пятнадцать минут»: аренда протухла, но стартовая проверка
        # отработала давно и повториться сама уже не может.
        monkeypatch.setattr(worker, "DOWNLOADING_LEASE", timedelta(0))

        recovered = await wait_until(lambda: _is(conn, stuck_id, "done"))
        assert recovered, (
            "протухшая аренда не возвращена периодической проверкой внутри цикла: "
            f"запись навсегда осталась в {await status_of(conn, stuck_id)!r}, "
            "файл не скачан и об этом никто не узнает"
        )
        assert await scalar(
            conn, "SELECT attempts FROM media_files WHERE id = ?", (stuck_id,)
        ) == 1, "возврат протухшей аренды не засчитан попыткой"
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def _is(conn, media_id: int, status: str) -> bool:
    return await status_of(conn, media_id) == status


# --- Разбор ошибок скачивания ---------------------------------------------


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (TelegramError(400, "Bad Request: invalid file_id"), "failed"),
        (TelegramError(404, "Not Found"), "failed"),
        (TelegramError(403, "Forbidden"), "failed"),
        (FileTooLargeError(20 * 1024 * 1024), "failed"),
        (NotImplementedError("источник не умеет качать"), "failed"),
        (TelegramError(429, "Too Many Requests"), "pending"),
        (TelegramError(500, "Internal Server Error"), "pending"),
        (TelegramError(502, "Bad Gateway"), "pending"),
        (OSError("соединение разорвано"), "pending"),
    ],
    ids=lambda v: str(v),
)
async def test_download_errors_are_split_into_retryable_and_permanent(conn, error, expected):
    """Протухший file_id ретраить бессмысленно, а сетевой сбой хоронить нельзя.

    Перепутав эти две ветки, сервис либо забьёт очередь вечными повторами
    мёртвых файлов, либо тихо похоронит файлы, которые скачались бы со второго
    раза.
    """
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1"))
    source = DownloadingSource(label="bot", download_effects=[error])

    assert await worker.process_once(conn, {"bot": source}) == 0

    row = await only_media_row(conn)
    assert row["status"] == expected, f"{error!r} обработана не так"
    assert row["attempts"] == 1
    assert row["last_error"], "причина неудачи не сохранена"
    assert row["local_path"] is None


async def test_permanent_failure_explains_that_file_id_expired(conn):
    """last_error читает человек: «Telegram API 400» само по себе ни о чём не говорит."""
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1"))
    source = DownloadingSource(label="bot", download_effects=[TelegramError(400, "bad file_id")])

    await worker.process_once(conn, {"bot": source})

    assert "протух" in (await only_media_row(conn))["last_error"]


async def test_retries_stop_at_max_attempts(conn, monkeypatch):
    """Вечно повторять нельзя: очередь встанет на одном нескачиваемом файле."""
    monkeypatch.setattr(settings, "media_max_attempts", 2)
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1"))
    media_id = (await only_media_row(conn))["id"]

    for _ in range(2):
        # Пауза до следующей попытки экспоненциальная; отматываем её вручную,
        # чтобы тест не ждал реальных секунд.
        await conn.execute(
            "UPDATE media_files SET next_attempt_at = ? WHERE id = ?",
            (to_db_time(datetime.now(UTC) - timedelta(seconds=1)), media_id),
        )
        source = DownloadingSource(label="bot", download_effects=[TelegramError(500, "упал")])
        await worker.process_once(conn, {"bot": source})

    row = await only_media_row(conn)
    assert row["status"] == "failed"
    assert row["attempts"] == 2


async def test_retryable_failure_defers_the_next_attempt(conn):
    """Повтор в тот же миг - это тот же сбой ещё раз, только чаще."""
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1"))
    source = DownloadingSource(label="bot", download_effects=[TelegramError(500, "упал")])

    await worker.process_once(conn, {"bot": source})

    assert await repository.claim_media_batch(conn, 10) == [], "повтор не отложен"


async def test_missing_source_label_fails_with_a_readable_reason(conn):
    """Бота убрали из конфига - ретраи это не починят, а причина должна быть видна."""
    acc = await account_id(conn, "убранный-бот")
    await store(conn, acc, 1, media=make_media("uniq-1"))

    await worker.process_once(conn, {"другой": DownloadingSource(label="другой")})

    row = await only_media_row(conn)
    assert row["status"] == "failed"
    assert "убранный-бот" in row["last_error"], (
        "по last_error не понять, какую метку вернуть в конфиг"
    )


async def test_file_without_any_message_fails_with_a_readable_reason(conn):
    """file_id действителен только для конкретного бота: без сообщения качать нечем."""
    await conn.execute(
        "INSERT INTO media_files (source, file_unique_id, file_id, type)"
        " VALUES ('telegram_bot', 'uniq-orphan', 'file-1', 'photo')"
    )

    await worker.process_once(conn, {"bot": DownloadingSource(label="bot")})

    row = await only_media_row(conn)
    assert row["status"] == "failed"
    assert row["last_error"], "запись ушла в failed без объяснения"


# --- Успешная выкачка -----------------------------------------------------


async def test_successful_download_stores_file_and_relative_path(conn, media_directory: Path):
    """Путь в БД относительный: абсолютный привязал бы архив к одной машине.

    Перенос каталога медиа (или тот же архив, смонтированный в контейнер по
    другому пути) разом сломал бы все ссылки на файлы.
    """
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1", media_type="photo"))
    content = "картинка".encode()
    source = DownloadingSource(label="bot", content=content)

    assert await worker.process_once(conn, {"bot": source}) == 1

    row = await only_media_row(conn)
    assert row["status"] == "done"
    assert row["file_size"] == len(content), "записан заявленный размер вместо реального"
    assert row["downloaded_at"] is not None
    assert row["last_error"] is None

    local_path = Path(row["local_path"])
    assert not local_path.is_absolute(), "в БД попал абсолютный путь"
    assert local_path.parent.as_posix() == "un", "путь не шардирован по file_unique_id"
    assert (media_directory / local_path).read_bytes() == content, (
        "по пути из БД файл от каталога медиа не находится"
    )


async def test_successful_download_clears_previous_error(conn):
    """После удачного ретрая ошибка прошлой попытки должна уйти из выдачи."""
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1"))
    failing = DownloadingSource(label="bot", download_effects=[TelegramError(500, "упал")])
    await worker.process_once(conn, {"bot": failing})
    await conn.execute("UPDATE media_files SET next_attempt_at = datetime('now', '-1 day')")

    await worker.process_once(conn, {"bot": DownloadingSource(label="bot")})

    row = await only_media_row(conn)
    assert row["status"] == "done"
    assert row["last_error"] is None, "у скачанного файла осталась ошибка - он выглядит битым"


async def test_downloaded_file_is_not_fetched_again(conn):
    """Второй проход по уже скачанному файлу - это повторная закачка того же."""
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1"))
    source = DownloadingSource(label="bot")

    assert await worker.process_once(conn, {"bot": source}) == 1
    assert await worker.process_once(conn, {"bot": source}) == 0
    assert len(source.downloaded) == 1


async def test_download_is_asked_for_the_configured_size_limit(conn):
    """Предел до источника доехать обязан: иначе диск наполнит один большой файл."""
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1", file_size=None))
    source = DownloadingSource(label="bot")

    await worker.process_once(conn, {"bot": source})

    _, _, max_size = source.downloaded[0]
    assert max_size == settings.media_max_size


@pytest.mark.parametrize(
    ("media_type", "mime_type", "expected_suffix"),
    [
        ("photo", None, ".jpg"),
        ("voice", "audio/ogg", ".ogg"),   # mimetypes сам отдал бы .oga
        ("video_note", None, ".mp4"),
        ("document", "application/pdf", ".pdf"),
        ("document", None, ""),           # угадывать наугад хуже, чем не угадывать
    ],
)
def test_extension_is_guessed_for_humans(media_type, mime_type, expected_suffix):
    """Расширение нужно людям и просмотрщикам: .oga вместо .ogg не откроется щелчком."""
    path = worker.relative_path("uniqid", mime_type, media_type)

    assert path.suffix == expected_suffix


@pytest.mark.parametrize(
    "file_unique_id",
    ["../../etc/passwd", "a/b", "..", "x"],
    ids=["traversal", "slash", "dots", "short"],
)
def test_relative_path_never_leaves_the_media_directory(file_unique_id):
    """file_unique_id приходит снаружи и попадает в имя файла.

    Точка или слэш из чужого источника увели бы запись из каталога медиа
    куда угодно - и туда же ушёл бы записанный файл.
    """
    path = worker.relative_path(file_unique_id, None, "photo")

    assert not path.is_absolute()
    assert ".." not in path.parts, f"{file_unique_id!r} вывел путь наверх: {path}"
    assert len(path.parts) == 2, f"шардирование развалилось: {path}"


async def test_media_root_is_consistent_across_consumers(monkeypatch):
    """Каталог медиа одинаков у воркера, API и MCP - даже когда в пути есть `~`.

    Раньше каждый разворачивал путь сам: воркер писал в домашний каталог, а
    API искал в подкаталоге `~` рядом с рабочим. В базе при этом `done`, файлы
    на диске лежат, а по API отдаются как 404 - молча и без единой ошибки.
    """
    monkeypatch.setattr(settings, "media_dir", "~/spool-media-test")

    assert worker.media_root() == settings.media_root
    assert "~" not in str(settings.media_root), "`~` не развёрнут в реальный путь"
    assert settings.media_root.is_absolute()


# --- Предел попыток -------------------------------------------------------


@pytest.mark.parametrize(
    ("max_attempts", "expected"),
    [(1, "failed"), (5, "pending")],
)
async def test_max_attempts_setting_decides_when_retries_stop(
    conn, monkeypatch, max_attempts, expected
):
    """SPOOL_MEDIA_MAX_ATTEMPTS обязан доезжать до очереди, а не только до конфига.

    Ручка бесполезна, если она не меняет поведение: с пределом в одну попытку
    временная ошибка обязана хоронить запись сразу, а с пятью - откладывать
    повтор.
    """
    monkeypatch.setattr(settings, "media_max_attempts", max_attempts)
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1"))
    source = DownloadingSource(label="bot", download_effects=[TelegramError(500, "упал")])

    await worker.process_once(conn, {"bot": source})

    assert (await only_media_row(conn))["status"] == expected


# --- Наверстывание очереди (spool media-backfill) --------------------------


async def store_with_media_off(conn, acc: int, monkeypatch, *messages) -> list[int]:
    """Сохраняет сообщения так, будто выкачка была выключена.

    Ровно то состояние, ради которого написан backfill: описание вложения в
    messages.media есть, записи в media_files нет.
    """
    monkeypatch.setattr(settings, "media_enabled", False)
    try:
        return [
            await store(conn, acc, i + 1, media=media) for i, media in enumerate(messages)
        ]
    finally:
        monkeypatch.setattr(settings, "media_enabled", True)


async def test_backfill_queues_attachments_missed_while_download_was_off(conn, monkeypatch):
    """Иначе накопленное за время SPOOL_MEDIA_ENABLED=false не скачается никогда.

    Коллектор идёт вперёд по offset и к старым сообщениям не возвращается, так
    что после включения выкачки очередь остаётся пустой, а файлы - недоступными.
    """
    acc = await account_id(conn)
    photo, sticker, location = await store_with_media_off(
        conn,
        acc,
        monkeypatch,
        make_media("uniq-1", media_type="photo"),
        make_media("uniq-st", media_type="sticker"),
        make_media(None, media_type="location", file_size=None),
    )
    assert await media_rows(conn) == [], "тест проверяет не то: записи завелись сами"

    # batch_size=1 при трёх сообщениях: заодно проверяем, что курсор пачки
    # двигается и вторая страница не начинается с той же строки.
    assert await backfill.backfill(conn, batch_size=1) == (2, 3)

    rows = {row["file_unique_id"]: row for row in await media_rows(conn)}
    assert rows["uniq-1"]["status"] == "pending"
    assert rows["uniq-1"]["file_id"] == "file-id-1", "нечем качать: file_id не перенесён"
    assert rows["uniq-st"]["status"] == "skipped", (
        "правило пропуска разъехалось с обычной постановкой в очередь"
    )
    assert await media_file_id_of(conn, photo) == rows["uniq-1"]["id"]
    assert await media_file_id_of(conn, sticker) == rows["uniq-st"]["id"]
    assert await media_file_id_of(conn, location) is None, "у location скачивать нечего"
    assert [row["file_unique_id"] for row in await repository.claim_media_batch(conn, 10)] == [
        "uniq-1"
    ]


async def test_backfill_run_again_changes_nothing(conn, monkeypatch):
    """Повторный запуск - штатное дело: команду зовут руками и вслепую.

    Дублей быть не должно, а уже скачанный (done) и осознанно пропущенный
    (skipped) файлы не должны ни перекачиваться, ни оживать.
    """
    acc = await account_id(conn)
    await store_with_media_off(
        conn,
        acc,
        monkeypatch,
        make_media("uniq-done", media_type="photo"),
        make_media("uniq-st", media_type="sticker"),
        make_media("uniq-1", media_type="photo"),
    )
    assert await backfill.backfill(conn) == (3, 3)
    done_id = await scalar(conn, "SELECT id FROM media_files WHERE file_unique_id = 'uniq-done'")
    await repository.mark_media_done(conn, done_id, "un/uniq-done.jpg", 4096)
    before = await media_rows(conn)

    assert await backfill.backfill(conn) == (0, 0), "просмотрены уже разобранные сообщения"

    assert await media_rows(conn) == before, "повторный запуск переписал очередь"
    assert (await status_of(conn, done_id)) == "done", "скачанный файл вернулся в очередь"


async def test_backfill_refuses_to_run_with_download_disabled(conn, monkeypatch):
    """Молчаливый «заведено 0» на полном архиве вложений - та же тихая потеря.

    При выключенной выкачке постановка в очередь не заводит ничего, так что
    отчёт о нулевом результате выглядел бы как «наверстывать нечего», хотя
    наверстывать есть что.
    """
    acc = await account_id(conn)
    await store_with_media_off(conn, acc, monkeypatch, make_media("uniq-1"))
    monkeypatch.setattr(settings, "media_enabled", False)

    with pytest.raises(backfill.MediaDisabledError):
        await backfill.backfill(conn)

    assert await media_rows(conn) == []


async def test_backfill_does_not_touch_a_queue_that_is_already_full(conn):
    """На нормально работавшем архиве команде делать нечего."""
    acc = await account_id(conn)
    await store(conn, acc, 1, media=make_media("uniq-1"))
    before = await media_rows(conn)

    assert await backfill.backfill(conn) == (0, 0)

    assert await media_rows(conn) == before


# --- Старт воркера --------------------------------------------------------


async def test_worker_refuses_to_start_on_partially_migrated_database(
    partially_migrated, monkeypatch
):
    """Воркер выкачки не крутится на недокаченной базе, даже если запущен мимо CLI.

    Та же дыра, что и у outbox: своя проверка схемы внутри run() страхует
    запуск не командой `spool media`, а напрямую, - и замена ensure_schema на
    `pass` не роняла ни одного теста. media_files заводит миграция 003, так что
    на базе 001-003 воркер поднялся бы как ни в чём не бывало и отвалился бы
    позже - на записи из непринятой миграции, в вечном цикле перезапусков.

    wait_for, а не голый await: без проверки run() не падает, а уходит в
    бесконечный цикл, и тест обязан покраснеть, а не повиснуть.
    """
    source = DownloadingSource(label="bot")
    monkeypatch.setattr(worker, "build_sources", lambda: [source])
    monkeypatch.setattr(settings, "media_poll_interval", 0.01)

    with pytest.raises(RuntimeError) as excinfo:
        await asyncio.wait_for(worker.run(), timeout=5.0)

    assert "004_admin.sql" in str(excinfo.value), f"не названо, чего не хватает: {excinfo.value}"
    assert "spool migrate" in str(excinfo.value), "не сказано, что выполнить"
    assert source.closed, "источник не закрыт: соединение с Telegram осталось висеть"
