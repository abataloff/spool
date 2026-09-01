"""Хранилище: дедуп, редактирование, поиск, курсоры, идемпотентность очереди."""

from datetime import timedelta

import pytest

from spool import repository
from spool.repository import TELEGRAM_TEXT_LIMIT, OutboxValidationError
from tests.conftest import BASE_TIME, make_message, make_update, scalar, seed_chat


async def account_id(conn) -> int:
    account = await repository.upsert_account(conn, "telegram_bot", "bot")
    return account["id"]


# --- Дедуп апдейтов -------------------------------------------------------


async def test_store_update_is_idempotent_by_external_update_id(conn):
    """Повторная доставка того же апдейта не должна множить сообщения.

    Bot API гарантирует только at-least-once, так что это не редкий случай,
    а штатный: любой перезапуск коллектора приводит к повтору.
    """
    acc = await account_id(conn)
    update = make_update(500, [make_message(1, text="однажды")])

    assert await repository.store_update(conn, acc, "telegram_bot", update) is True
    assert await repository.store_update(conn, acc, "telegram_bot", update) is False, (
        "второй store_update того же апдейта обязан вернуть False"
    )

    assert await scalar(conn, "SELECT COUNT(*) FROM raw_updates") == 1
    assert await scalar(conn, "SELECT COUNT(*) FROM messages") == 1, (
        "дубль апдейта создал второе сообщение - архив задвоился"
    )


async def test_store_update_of_different_ids_stores_both(conn):
    acc = await account_id(conn)
    await repository.store_update(conn, acc, "telegram_bot", make_update(1))
    await repository.store_update(conn, acc, "telegram_bot", make_update(2))
    assert await scalar(conn, "SELECT COUNT(*) FROM raw_updates") == 2


# --- Редактирование против повторной доставки -----------------------------


async def test_edited_message_overwrites_text(conn):
    """edited_message приходит отдельным апдейтом и обязан перезаписать текст."""
    acc = await account_id(conn)
    first = await repository.store_message(conn, acc, "telegram_bot", make_message(7, text="было"))

    edited = make_message(7, text="стало", edited_at=BASE_TIME + timedelta(minutes=5))
    second = await repository.store_message(conn, acc, "telegram_bot", edited)

    assert first == second, "правка должна лечь в ту же строку, а не создать новую"
    assert await scalar(conn, "SELECT text FROM messages WHERE id = ?", (first,)) == "стало"
    assert await scalar(conn, "SELECT edited_at FROM messages WHERE id = ?", (first,)) is not None


async def test_redelivered_message_does_not_overwrite_text(conn):
    """Обратное направление того же условия `WHERE excluded.edited_at IS NOT NULL`.

    Повторная доставка неотредактированного сообщения не должна затирать уже
    сохранённое: при at-least-once она случается на каждом перезапуске, и
    затирание правки было бы молчаливой потерей актуального текста.
    """
    acc = await account_id(conn)
    stored = await repository.store_message(
        conn, acc, "telegram_bot", make_message(7, text="исходный текст")
    )
    # То же сообщение приходит снова, но уже с изменённым текстом и без
    # edited_at - так выглядел бы битый или подменённый повтор.
    again = await repository.store_message(
        conn, acc, "telegram_bot", make_message(7, text="подменённый текст")
    )

    assert again == stored, "store_message обязан вернуть id уже существующей строки"
    assert await scalar(conn, "SELECT text FROM messages WHERE id = ?", (stored,)) == (
        "исходный текст"
    ), "повторная доставка затёрла сохранённый текст"
    assert await scalar(conn, "SELECT COUNT(*) FROM messages") == 1


async def test_edit_does_not_resurrect_after_plain_redelivery(conn):
    """Правка, пришедшая после повтора, всё равно применяется."""
    acc = await account_id(conn)
    mid = await repository.store_message(conn, acc, "telegram_bot", make_message(7, text="раз"))
    await repository.store_message(conn, acc, "telegram_bot", make_message(7, text="раз"))
    await repository.store_message(
        conn,
        acc,
        "telegram_bot",
        make_message(7, text="два", edited_at=BASE_TIME + timedelta(minutes=1)),
    )
    assert await scalar(conn, "SELECT text FROM messages WHERE id = ?", (mid,)) == "два"


# --- Полнотекстовый поиск -------------------------------------------------


@pytest.mark.parametrize(
    "query",
    ["AND", "OR", "NOT", '"', "*", "(", ")", "-", "", "   ", "AND OR NOT", 'привет"', "a-b*"],
    ids=repr,
)
async def test_search_survives_fts_operators_in_user_input(conn, query):
    """Спецсимволы FTS5 в пользовательском вводе не должны ронять поиск.

    Голый MATCH на таком вводе даёт syntax error, то есть 500 на ровном месте.
    """
    acc = await account_id(conn)
    await repository.store_message(conn, acc, "telegram_bot", make_message(1, text="привет мир"))

    rows = await repository.search_messages(conn, query)
    assert isinstance(rows, list)


async def test_search_finds_russian_text_case_insensitively(conn):
    acc = await account_id(conn)
    await repository.store_message(
        conn, acc, "telegram_bot", make_message(1, text="Договорились созвониться ЗАВТРА")
    )

    for query in ("завтра", "ЗАВТРА", "Завтра", "договорились"):
        rows = await repository.search_messages(conn, query)
        assert len(rows) == 1, f"поиск по {query!r} ничего не нашёл"


async def test_search_matches_all_tokens(conn):
    """Токены склеиваются неявным AND: находится только сообщение со всеми словами."""
    acc = await account_id(conn)
    await repository.store_message(conn, acc, "telegram_bot", make_message(1, text="альфа бета"))
    await repository.store_message(conn, acc, "telegram_bot", make_message(2, text="альфа гамма"))

    rows = await repository.search_messages(conn, "альфа бета")
    assert [row["text"] for row in rows] == ["альфа бета"]


async def test_search_reflects_edited_text(conn):
    """FTS живёт на триггерах: после правки старый текст находиться не должен."""
    acc = await account_id(conn)
    await repository.store_message(conn, acc, "telegram_bot", make_message(1, text="старое слово"))
    await repository.store_message(
        conn,
        acc,
        "telegram_bot",
        make_message(1, text="новое слово", edited_at=BASE_TIME + timedelta(minutes=1)),
    )

    assert await repository.search_messages(conn, "старое") == []
    assert len(await repository.search_messages(conn, "новое")) == 1


# --- Курсоры непрочитанного -----------------------------------------------


async def test_unread_counts_only_incoming(conn):
    """Собственные исходящие в непрочитанном не участвуют."""
    acc = await account_id(conn)
    await repository.store_message(conn, acc, "telegram_bot", make_message(1, direction="in"))
    await repository.store_message(conn, acc, "telegram_bot", make_message(2, direction="in"))
    await repository.store_message(
        conn, acc, "telegram_bot", make_message(3, direction="out", with_sender=False)
    )

    chats = await repository.list_chats(conn, consumer="claude")
    assert chats[0]["unread"] == 2, "исходящее посчиталось как непрочитанное"


async def test_mark_read_zeroes_unread(conn):
    acc = await account_id(conn)
    for i in (1, 2, 3):
        await repository.store_message(conn, acc, "telegram_bot", make_message(i))
    chat_id = (await repository.list_chats(conn, consumer="claude"))[0]["id"]

    await repository.mark_read(conn, "claude", chat_id)

    chats = await repository.list_chats(conn, consumer="claude")
    assert chats[0]["unread"] == 0


async def test_cursors_of_different_consumers_are_independent(conn):
    """Ключевое обещание сервиса: потребители не съедают непрочитанное друг у друга."""
    acc = await account_id(conn)
    for i in (1, 2, 3):
        await repository.store_message(conn, acc, "telegram_bot", make_message(i))
    chat_id = (await repository.list_chats(conn, consumer="claude"))[0]["id"]

    await repository.mark_read(conn, "claude", chat_id)

    assert (await repository.list_chats(conn, consumer="claude"))[0]["unread"] == 0
    assert (await repository.list_chats(conn, consumer="digest"))[0]["unread"] == 3, (
        "курсор одного потребителя обнулил непрочитанное у другого"
    )


async def test_mark_read_never_moves_cursor_backwards(conn):
    """Гонка двух потребителей с одним именем не должна «разпрочитывать» чат."""
    acc = await account_id(conn)
    ids = [
        await repository.store_message(conn, acc, "telegram_bot", make_message(i))
        for i in (1, 2, 3)
    ]
    chat_id = (await repository.list_chats(conn, consumer="claude"))[0]["id"]

    assert await repository.mark_read(conn, "claude", chat_id, ids[2]) == ids[2]
    assert await repository.mark_read(conn, "claude", chat_id, ids[0]) == ids[2], (
        "курсор уехал назад - уже прочитанное снова стало непрочитанным"
    )
    assert (await repository.list_chats(conn, consumer="claude"))[0]["unread"] == 0


async def test_unread_only_filters_out_read_chats(conn):
    acc = await account_id(conn)
    await repository.store_message(
        conn, acc, "telegram_bot", make_message(1, external_chat_id="100")
    )
    await repository.store_message(
        conn, acc, "telegram_bot", make_message(2, external_chat_id="200")
    )
    first = [c for c in await repository.list_chats(conn) if c["external_chat_id"] == "100"][0]

    await repository.mark_read(conn, "claude", first["id"])

    chats = await repository.list_chats(conn, consumer="claude", unread_only=True)
    assert [c["external_chat_id"] for c in chats] == ["200"]


# --- Очередь исходящих: идемпотентность и валидация ------------------------


async def test_enqueue_outbox_is_idempotent_by_key(conn):
    """Повтор с тем же ключом возвращает ту же запись и не подменяет текст.

    Текст менять нельзя даже при совпадении ключа: запись могла уже уйти в
    Telegram, и подмена дала бы расхождение архива с тем, что реально
    получил адресат.
    """
    seeded = await seed_chat(conn)
    first = await repository.enqueue_outbox(conn, seeded.chat_id, "исходный", "key-1")
    second = await repository.enqueue_outbox(conn, seeded.chat_id, "подменённый", "key-1")

    assert first["id"] == second["id"]
    assert await scalar(conn, "SELECT COUNT(*) FROM outbox") == 1
    assert await scalar(conn, "SELECT text FROM outbox WHERE id = ?", (first["id"],)) == (
        "исходный"
    ), "повтор с тем же idempotency_key перезаписал текст уже стоящей записи"


async def test_enqueue_outbox_different_keys_create_separate_rows(conn):
    seeded = await seed_chat(conn)
    await repository.enqueue_outbox(conn, seeded.chat_id, "раз", "key-1")
    await repository.enqueue_outbox(conn, seeded.chat_id, "два", "key-2")
    assert await scalar(conn, "SELECT COUNT(*) FROM outbox") == 2


async def test_enqueue_outbox_accepts_text_at_the_limit(conn):
    seeded = await seed_chat(conn)
    row = await repository.enqueue_outbox(conn, seeded.chat_id, "я" * TELEGRAM_TEXT_LIMIT, "key")
    assert row["status"] == "pending"


async def test_enqueue_outbox_rejects_text_over_the_limit(conn):
    """4097 символов Telegram отверг бы уже на отправке, когда автора не спросишь."""
    seeded = await seed_chat(conn)
    with pytest.raises(OutboxValidationError) as exc:
        await repository.enqueue_outbox(
            conn, seeded.chat_id, "я" * (TELEGRAM_TEXT_LIMIT + 1), "key"
        )

    assert str(TELEGRAM_TEXT_LIMIT + 1) in str(exc.value), "в ошибке нет фактической длины"
    assert await scalar(conn, "SELECT COUNT(*) FROM outbox") == 0, (
        "отклонённое исходящее всё-таки попало в очередь"
    )


async def test_enqueue_outbox_counts_emoji_as_telegram_does(conn):
    """Telegram меряет длину в кодовых единицах UTF-16, где эмодзи стоит две.

    Текст ровно из 4096 кодовых точек с эмодзи для Telegram длиннее предела:
    без такого подсчёта он проходит валидацию, получает 400 уже на отправке и
    молча оседает в failed - а вызывающему на постановку в очередь ответили
    успехом, и узнать об отказе ему неоткуда.
    """
    seeded = await seed_chat(conn)
    text = "a" * (TELEGRAM_TEXT_LIMIT - 96) + "🎉" * 96
    assert len(text) == TELEGRAM_TEXT_LIMIT, "проверка построена неверно"

    with pytest.raises(OutboxValidationError) as exc:
        await repository.enqueue_outbox(conn, seeded.chat_id, text, "key")

    assert "4192" in str(exc.value), "длина посчитана не в единицах UTF-16"
    assert await scalar(conn, "SELECT COUNT(*) FROM outbox") == 0


async def test_enqueue_outbox_accepts_emoji_text_within_the_limit(conn):
    """Эмодзи не должны отвергаться сами по себе - только сверх предела."""
    seeded = await seed_chat(conn)
    text = "a" * (TELEGRAM_TEXT_LIMIT - 200) + "🎉" * 100  # ровно 4096 единиц UTF-16
    row = await repository.enqueue_outbox(conn, seeded.chat_id, text, "key")
    assert row["status"] == "pending"


async def test_enqueue_outbox_rejects_unknown_parse_mode(conn):
    seeded = await seed_chat(conn)
    with pytest.raises(OutboxValidationError):
        await repository.enqueue_outbox(conn, seeded.chat_id, "текст", "key", parse_mode="LaTeX")
    assert await scalar(conn, "SELECT COUNT(*) FROM outbox") == 0


async def test_enqueue_outbox_keeps_parse_mode_of_the_first_call(conn):
    seeded = await seed_chat(conn)
    row = await repository.enqueue_outbox(conn, seeded.chat_id, "текст", "key", parse_mode="HTML")
    await repository.enqueue_outbox(conn, seeded.chat_id, "текст", "key", parse_mode="MarkdownV2")
    assert await scalar(conn, "SELECT parse_mode FROM outbox WHERE id = ?", (row["id"],)) == "HTML"


# --- Прочее ---------------------------------------------------------------


async def test_cursor_state_roundtrip(conn):
    acc = await account_id(conn)
    assert await repository.get_cursor_state(conn, acc) == {}
    await repository.set_cursor_state(conn, acc, {"offset": 17})
    assert await repository.get_cursor_state(conn, acc) == {"offset": 17}
