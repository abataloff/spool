"""Реакции (#46): разбор апдейтов, хранение снимков и выдача раскладки.

Главное, что проверяется здесь, - не «данные доехали», а три правила, без
которых рейтинг тем молча едет назад:

- апдейт реакций приносит снимок, а не дельту, и снимок со старым date не
  имеет права лечь поверх свежего;
- повторно доставленный апдейт не пишет ничего;
- реакция на сообщение, которого в архиве нет, сохраняется, а не теряется.
"""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from spool import repository
from spool.db import connect
from spool.models import NormalizedChat, NormalizedReaction, NormalizedUpdate
from spool.sources.telegram.normalize import ALLOWED_UPDATES, normalize_update
from tests.conftest import API_TOKEN, BASE_TIME, scalar, seed_chat

CHANNEL_ID = "-1001234567890"


def thumbs_up(total: int) -> dict:
    return {"type": "emoji", "emoji": "👍", "total_count": total}


def heart(total: int) -> dict:
    return {"type": "emoji", "emoji": "❤", "total_count": total}


def snapshot_update(
    update_id: int,
    *,
    reactions: list[dict],
    date: datetime | None = None,
    external_chat_id: str = CHANNEL_ID,
    message_id: int = 55,
) -> NormalizedUpdate:
    """Апдейт message_reaction_count в том виде, в каком его отдаёт normalize."""
    return NormalizedUpdate(
        external_update_id=update_id,
        payload={"update_id": update_id},
        reactions=[
            NormalizedReaction(
                chat=NormalizedChat(external_chat_id=external_chat_id, type="channel"),
                external_message_id=message_id,
                date=date or BASE_TIME,
                reactions=reactions,
            )
        ],
    )


def actor_update(
    update_id: int,
    *,
    actor_key: str,
    reactions: list[dict],
    date: datetime | None = None,
    external_chat_id: str = "-100777",
    message_id: int = 7,
) -> NormalizedUpdate:
    """Апдейт message_reaction: реакции одного читателя группы."""
    return NormalizedUpdate(
        external_update_id=update_id,
        payload={"update_id": update_id},
        reactions=[
            NormalizedReaction(
                chat=NormalizedChat(external_chat_id=external_chat_id, type="supergroup"),
                external_message_id=message_id,
                date=date or BASE_TIME,
                reactions=reactions,
                actor_key=actor_key,
            )
        ],
    )


@pytest.fixture
async def account_id(conn) -> int:
    account = await repository.upsert_account(conn, "telegram_bot", "bot")
    return account["id"]


async def store(conn, account_id: int, update: NormalizedUpdate) -> bool:
    return await repository.store_update(conn, account_id, "telegram_bot", update)


# --- Разбор апдейтов -------------------------------------------------------


@pytest.mark.parametrize("update_type", ["message_reaction", "message_reaction_count"])
def test_reaction_updates_are_asked_for_explicitly(update_type):
    """Оба типа реакций названы в allowed_updates.

    В набор по умолчанию они не входят никогда: не перечислив их поимённо,
    коллектор не получит ни одной реакции вообще, и выяснится это только по
    пустой раскладке на проде.
    """
    assert update_type in ALLOWED_UPDATES


def test_channel_snapshot_is_normalized_with_counts():
    """message_reaction_count -> анонимный снимок со счётчиками."""
    update = normalize_update(
        {
            "update_id": 10,
            "message_reaction_count": {
                "chat": {"id": -1001234567890, "type": "channel", "title": "AbaNews"},
                "message_id": 55,
                "date": 1767268800,
                "reactions": [
                    {"type": {"type": "emoji", "emoji": "👍"}, "total_count": 12},
                    {"type": {"type": "custom_emoji", "custom_emoji_id": "555"}, "total_count": 3},
                ],
            },
        }
    )

    assert len(update.reactions) == 1
    reaction = update.reactions[0]
    assert reaction.chat.external_chat_id == "-1001234567890"
    assert reaction.external_message_id == 55
    assert reaction.date == datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    # Автора у снимка нет и быть не может: в каналах реакции анонимны.
    assert reaction.actor_key is None
    assert reaction.reactions == [
        {"type": "emoji", "emoji": "👍", "total_count": 12},
        {"type": "custom_emoji", "custom_emoji_id": "555", "total_count": 3},
    ]


def test_group_reaction_is_normalized_with_its_author():
    """message_reaction -> текущий набор одного читателя плюс его ключ.

    Хранится именно new_reaction: это и есть полное состояние читателя после
    действия, а old_reaction - то, что уже учтено прошлой записью.
    """
    update = normalize_update(
        {
            "update_id": 11,
            "message_reaction": {
                "chat": {"id": -100777, "type": "supergroup", "title": "Чат"},
                "message_id": 7,
                "date": 1767268800,
                "user": {"id": 777, "first_name": "Иван"},
                "old_reaction": [{"type": "emoji", "emoji": "👍"}],
                "new_reaction": [{"type": "emoji", "emoji": "❤"}],
            },
        }
    )

    reaction = update.reactions[0]
    assert reaction.actor_key == "user:777"
    assert reaction.reactions == [{"type": "emoji", "emoji": "❤"}]


def test_reaction_from_a_channel_actor_keeps_the_actor_apart():
    """Реакция от имени канала отличается от реакции пользователя с тем же id."""
    update = normalize_update(
        {
            "update_id": 12,
            "message_reaction": {
                "chat": {"id": -100777, "type": "supergroup"},
                "message_id": 7,
                "date": 1767268800,
                "actor_chat": {"id": -100999, "type": "channel"},
                "new_reaction": [{"type": "paid"}],
            },
        }
    )

    reaction = update.reactions[0]
    assert reaction.actor_key == "chat:-100999"
    # Платная реакция - полноценный тип без эмодзи: отбор по известным полям
    # превратил бы её в пустую запись.
    assert reaction.reactions == [{"type": "paid"}]


def test_update_without_reactions_normalizes_to_an_empty_list():
    """Обычное сообщение реакций не приносит - и не выдумывает их."""
    update = normalize_update(
        {
            "update_id": 13,
            "message": {
                "message_id": 1,
                "chat": {"id": 100, "type": "private"},
                "date": 1767268800,
                "text": "привет",
            },
        }
    )

    assert update.reactions == []
    assert len(update.messages) == 1


def test_unknown_reaction_fields_survive_normalization():
    """У незнакомого типа реакции сохраняются все поля, а не известные заранее.

    Именно этим обосновано «копируем объект целиком»: Telegram добавляет типы
    (после emoji и custom_emoji появился paid), и отбор по списку известных
    ключей превратил бы завтрашний тип в запись без признаков, неотличимую от
    любой другой в раскладке. Проверять это платной реакцией нельзя - у неё
    кроме type полей и нет, она переживает любой отбор.
    """
    update = normalize_update(
        {
            "update_id": 14,
            "message_reaction": {
                "chat": {"id": -100777, "type": "supergroup"},
                "message_id": 7,
                "date": 1767268800,
                "user": {"id": 777},
                "new_reaction": [{"type": "future_kind", "future_id": "77"}],
            },
        }
    )

    assert update.reactions[0].reactions == [{"type": "future_kind", "future_id": "77"}]


def test_broken_rows_of_a_snapshot_do_not_sink_the_whole_update():
    """Нечитаемая строка снимка пропускается, остальная раскладка доезжает.

    Апдейт приходит из сети, и его форма ничем не проверена. Упади разбор на
    одной строке - исключение поднимется из poll, курсор не сдвинется, и
    коллектор будет качать тот же апдейт по кругу, то есть встанет навсегда.
    Поэтому нечитаемое отбрасывается поимённо: строка не-объект, строка без
    вложенного type и тип без собственного поля type.
    """
    update = normalize_update(
        {
            "update_id": 15,
            "message_reaction_count": {
                "chat": {"id": -1001234567890, "type": "channel"},
                "message_id": 55,
                "date": 1767268800,
                "reactions": [
                    "мусор",
                    {"total_count": 5},
                    {"type": {"emoji": "👍"}, "total_count": 4},
                    {"type": {"type": "emoji", "emoji": "❤"}},
                    {"type": {"type": "emoji", "emoji": "🔥"}, "total_count": 2},
                ],
            },
        }
    )

    # Уцелели только две последние строки; у той, где не было total_count, он
    # подставлен нулём, а не уронил разбор.
    assert update.reactions[0].reactions == [
        {"type": "emoji", "emoji": "❤", "total_count": 0},
        {"type": "emoji", "emoji": "🔥", "total_count": 2},
    ]


def test_reaction_update_without_a_date_is_still_normalized():
    """Апдейт без date разбирается, а не роняет весь виток поллинга.

    date у Bot API обязателен, но на нём держится защита от апдейта, приехавшего
    не по порядку, - значит, его отсутствие обязано давать живую запись, а не
    KeyError по дороге из poll.
    """
    before = datetime.now(UTC)

    update = normalize_update(
        {
            "update_id": 16,
            "message_reaction": {
                "chat": {"id": -100777, "type": "supergroup"},
                "message_id": 7,
                "user": {"id": 777},
                "new_reaction": [{"type": "emoji", "emoji": "👍"}],
            },
        }
    )

    assert before <= update.reactions[0].date <= datetime.now(UTC)


def test_reaction_without_an_author_gets_a_single_shared_key():
    """Апдейт без user и без actor_chat не остаётся без ключа.

    Ключ обязателен: по нему строка перезаписывается. Отказ разобрать такой
    апдейт остановил бы коллектор, а уникальный ключ на каждый такой апдейт дал
    бы раскладку, которая только растёт, - поэтому все безымянные кладутся в
    одну строку.
    """
    update = normalize_update(
        {
            "update_id": 17,
            "message_reaction": {
                "chat": {"id": -100777, "type": "supergroup"},
                "message_id": 7,
                "date": 1767268800,
                "new_reaction": [{"type": "emoji", "emoji": "👍"}],
            },
        }
    )

    assert update.reactions[0].actor_key == "unknown"


# --- Хранение --------------------------------------------------------------


async def test_reaction_is_stored_for_a_message_missing_from_the_archive(conn, account_id):
    """Реакция на пост, которого нет ни в messages, ни в chats, сохраняется.

    Ровно случай AbaNews: канал работал до появления spool, старые посты в
    архив не попали, а реакции на них приходят и нужны.
    """
    assert await store(conn, account_id, snapshot_update(1, reactions=[thumbs_up(5)]))

    assert await scalar(conn, "SELECT COUNT(*) FROM messages") == 0
    assert await scalar(conn, "SELECT COUNT(*) FROM chats") == 0
    layout = await repository.get_reactions(conn, CHANNEL_ID, 55)
    assert layout["reactions"] == [thumbs_up(5)]
    assert layout["total_count"] == 5


async def test_snapshot_replaces_the_previous_one(conn, account_id):
    """Апдейт приносит состояние целиком: снятая реакция исчезает из раскладки.

    Накопление вместо замены - это счётчик, который только растёт: читатель
    снял ❤, а рейтинг темы продолжает его учитывать.
    """
    await store(conn, account_id, snapshot_update(1, reactions=[thumbs_up(3), heart(2)]))

    await store(
        conn,
        account_id,
        snapshot_update(2, reactions=[thumbs_up(4)], date=BASE_TIME + timedelta(minutes=1)),
    )

    layout = await repository.get_reactions(conn, CHANNEL_ID, 55)
    assert layout["reactions"] == [thumbs_up(4)]
    assert layout["total_count"] == 4


async def test_late_snapshot_does_not_overwrite_a_fresher_one(conn, account_id):
    """Апдейт со старым date не затирает более свежую раскладку.

    Апдейты реакций группируются, доставляются с задержкой и переживают
    рестарт коллектора - приходят они не строго по порядку. Без проверки
    времени старый снимок лёг бы поверх свежего, и рейтинг молча поехал бы
    назад; заметить это по данным потом нельзя - в базе просто другое число.
    """
    fresh = snapshot_update(
        2, reactions=[thumbs_up(10)], date=BASE_TIME + timedelta(minutes=5)
    )
    stale = snapshot_update(1, reactions=[thumbs_up(1)], date=BASE_TIME)

    assert await store(conn, account_id, fresh)
    assert await store(conn, account_id, stale)

    layout = await repository.get_reactions(conn, CHANNEL_ID, 55)
    assert layout["reactions"] == [thumbs_up(10)], "старый снимок затёр свежий"
    assert layout["updated_at"] == "2026-01-01 12:05:00"


async def test_late_actor_update_does_not_overwrite_a_fresher_one(conn, account_id):
    """То же правило для поимённых реакций: по читателю остаётся свежее."""
    fresh = actor_update(
        2,
        actor_key="user:777",
        reactions=[{"type": "emoji", "emoji": "❤"}],
        date=BASE_TIME + timedelta(minutes=5),
    )
    stale = actor_update(
        1, actor_key="user:777", reactions=[{"type": "emoji", "emoji": "👍"}], date=BASE_TIME
    )

    await store(conn, account_id, fresh)
    await store(conn, account_id, stale)

    layout = await repository.get_reactions(conn, "-100777", 7)
    assert layout["reactions"] == [{"type": "emoji", "emoji": "❤", "total_count": 1}]


async def test_redelivered_update_writes_nothing(conn, account_id):
    """Повторная доставка апдейта не трогает раскладку.

    Контракт at-least-once: после сбоя между коммитом и сдвигом курсора тот же
    апдейт приезжает снова. store_update отвечает False и не пишет ничего -
    реакции обязаны вести себя так же.

    У дубля здесь намеренно другое содержимое при том же update_id: будь оно
    тем же самым, запись «повторно» и «не записали вовсе» выглядели бы в базе
    одинаково, и тест не отличал бы одно от другого.
    """
    assert await store(conn, account_id, snapshot_update(1, reactions=[thumbs_up(1)]))

    duplicate = snapshot_update(
        1, reactions=[thumbs_up(99)], date=BASE_TIME + timedelta(hours=1)
    )
    assert await store(conn, account_id, duplicate) is False

    layout = await repository.get_reactions(conn, CHANNEL_ID, 55)
    assert layout["reactions"] == [thumbs_up(1)], "дубль апдейта переписал раскладку"
    assert await scalar(conn, "SELECT COUNT(*) FROM message_reaction_counts") == 1


async def test_named_reactions_add_up_to_a_layout(conn, account_id):
    """В группах готовых счётчиков нет - раскладка считается по читателям."""
    await store(
        conn,
        account_id,
        actor_update(1, actor_key="user:1", reactions=[{"type": "emoji", "emoji": "👍"}]),
    )
    await store(
        conn,
        account_id,
        actor_update(2, actor_key="user:2", reactions=[{"type": "emoji", "emoji": "👍"}]),
    )
    await store(
        conn,
        account_id,
        actor_update(3, actor_key="user:3", reactions=[{"type": "emoji", "emoji": "❤"}]),
    )

    layout = await repository.get_reactions(conn, "-100777", 7)

    assert layout["reactions"] == [
        {"type": "emoji", "emoji": "👍", "total_count": 2},
        {"type": "emoji", "emoji": "❤", "total_count": 1},
    ]
    assert layout["total_count"] == 3


async def test_reaction_taken_back_leaves_the_layout(conn, account_id):
    """Снятая реакция перестаёт считаться, а не остаётся висеть."""
    await store(
        conn,
        account_id,
        actor_update(1, actor_key="user:1", reactions=[{"type": "emoji", "emoji": "👍"}]),
    )
    await store(
        conn,
        account_id,
        actor_update(2, actor_key="user:1", reactions=[], date=BASE_TIME + timedelta(minutes=1)),
    )

    layout = await repository.get_reactions(conn, "-100777", 7)
    assert layout["reactions"] == []
    assert layout["total_count"] == 0


async def test_post_without_reactions_gives_an_empty_layout(conn, account_id):
    """Пост без реакций - пустая раскладка, а не ошибка и не отсутствие ответа."""
    layout = await repository.get_reactions(conn, CHANNEL_ID, 404)

    assert layout == {
        "external_chat_id": CHANNEL_ID,
        "external_message_id": 404,
        "reactions": [],
        "total_count": 0,
        "updated_at": None,
        "source": None,
    }


async def test_reactions_of_different_posts_do_not_mix(conn, account_id):
    """Раскладка привязана к паре «чат + сообщение», а не к одному из них."""
    await store(conn, account_id, snapshot_update(1, reactions=[thumbs_up(5)], message_id=55))
    await store(conn, account_id, snapshot_update(2, reactions=[heart(2)], message_id=56))
    await store(
        conn,
        account_id,
        snapshot_update(3, reactions=[thumbs_up(100)], external_chat_id="-100999"),
    )

    assert (await repository.get_reactions(conn, CHANNEL_ID, 55))["reactions"] == [thumbs_up(5)]
    assert (await repository.get_reactions(conn, CHANNEL_ID, 56))["reactions"] == [heart(2)]
    assert (await repository.get_reactions(conn, "-100999", 55))["reactions"] == [
        thumbs_up(100)
    ]


async def test_reaction_lands_next_to_the_archived_message(conn, account_id):
    """Сообщение в архиве реакциям не мешает и само от них не страдает."""
    seeded = await seed_chat(conn, external_chat_id=CHANNEL_ID, chat_type="channel")

    await store(conn, account_id, snapshot_update(1, reactions=[thumbs_up(7)]))

    layout = await repository.get_reactions(conn, seeded.external_chat_id, 55)
    assert layout["total_count"] == 7


async def test_named_reactions_are_not_hidden_by_an_older_snapshot(conn, account_id):
    """Снимок не прячет поимённые реакции, пришедшие после него.

    Чат умеет менять анонимность реакций: пока она включена, Telegram шлёт
    message_reaction_count, после выключения - только message_reaction. Если
    снимок приоритетен безусловно, последний снимок (а он легко пустой: «все
    реакции сняли») отдаёт ноль поверх всего, что накопилось поимённо, и сам
    уже не восстановится - в базе при этом лежат верные данные, так что по
    выдаче причину не видно.
    """
    await store(conn, account_id, snapshot_update(1, reactions=[], external_chat_id="-100777",
                                                  message_id=7))
    later = BASE_TIME + timedelta(minutes=3)
    await store(conn, account_id, actor_update(
        2, actor_key="user:1", reactions=[{"type": "emoji", "emoji": "👍"}], date=later))
    await store(conn, account_id, actor_update(
        3, actor_key="user:2", reactions=[{"type": "emoji", "emoji": "👍"}], date=later))

    layout = await repository.get_reactions(conn, "-100777", 7)

    assert layout["reactions"] == [{"type": "emoji", "emoji": "👍", "total_count": 2}]
    assert layout["total_count"] == 2
    assert layout["updated_at"] == "2026-01-01 12:03:00"


async def test_snapshot_wins_over_older_named_reactions(conn, account_id):
    """Обратный случай: снимок свежее - он и отдаётся.

    Снимок полнее поимённых записей: в нём учтены анонимные реакции и реакции
    аккаунтов, чьи апдейты боту не приходят вовсе. Поэтому при прочих равных
    выбирается он, а не агрегат по актёрам.
    """
    await store(conn, account_id, actor_update(
        1, actor_key="user:1", reactions=[{"type": "emoji", "emoji": "👍"}]))
    await store(conn, account_id, snapshot_update(
        2, reactions=[thumbs_up(9)], external_chat_id="-100777", message_id=7,
        date=BASE_TIME + timedelta(minutes=3)))

    layout = await repository.get_reactions(conn, "-100777", 7)

    assert layout["reactions"] == [thumbs_up(9)]
    assert layout["total_count"] == 9


async def test_equally_dated_snapshots_keep_the_one_that_came_later(conn, account_id):
    """Из двух снимков с одинаковым date остаётся пришедший позже.

    Telegram датирует апдейты с точностью до секунды, а администраторов-ботов
    у канала может быть несколько, и снимок у них общий - равные даты случай
    рабочий. Выбор наблюдаем (числа в выдаче разные), поэтому он закреплён:
    защита отбивает строго более старое, а не «не более новое».
    """
    await store(conn, account_id, snapshot_update(1, reactions=[thumbs_up(11)]))
    await store(conn, account_id, snapshot_update(2, reactions=[thumbs_up(10)]))

    layout = await repository.get_reactions(conn, CHANNEL_ID, 55)
    assert layout["reactions"] == [thumbs_up(10)]


async def test_named_reactions_of_different_types_do_not_merge(conn, account_id):
    """Разные типы реакций считаются порознь, а не склеиваются в одну строку.

    Группировка идёт по всему объекту ReactionType, а не по одному emoji:
    у custom_emoji поля emoji нет вовсе, у paid - тоже, и группировка по нему
    слила бы все такие реакции в одну строку с завышенным счётчиком и пустым
    эмодзи, то есть отдала бы наружу несуществующую реакцию.
    """
    custom_nine = {"type": "custom_emoji", "custom_emoji_id": "9"}
    custom_forty_two = {"type": "custom_emoji", "custom_emoji_id": "42"}
    await store(conn, account_id, actor_update(1, actor_key="user:1", reactions=[custom_nine]))
    await store(conn, account_id, actor_update(2, actor_key="user:2", reactions=[custom_nine]))
    await store(conn, account_id,
                actor_update(3, actor_key="user:3", reactions=[custom_forty_two]))
    await store(conn, account_id,
                actor_update(4, actor_key="user:4", reactions=[{"type": "paid"}]))

    layout = await repository.get_reactions(conn, "-100777", 7)

    assert layout["reactions"] == [
        {**custom_nine, "total_count": 2},
        {**custom_forty_two, "total_count": 1},
        {"type": "paid", "total_count": 1},
    ]
    assert layout["total_count"] == 4


async def test_broken_row_among_named_reactions_is_skipped(conn, account_id):
    """Нечитаемая запись в поимённых реакциях не роняет всю раскладку.

    Агрегат считается на чтении по тому, что лежит в базе, а туда апдейт
    приехал из сети: одна странная строка не должна отбирать выдачу у всех
    остальных читателей сообщения.
    """
    await store(conn, account_id, actor_update(
        1, actor_key="user:1", reactions=["мусор", {"type": "emoji", "emoji": "👍"}]))
    await store(conn, account_id, actor_update(
        2, actor_key="user:2", reactions=[{"type": "emoji", "emoji": "👍"}]))

    layout = await repository.get_reactions(conn, "-100777", 7)

    assert layout["reactions"] == [{"type": "emoji", "emoji": "👍", "total_count": 2}]


async def test_anonymous_group_admins_share_one_actor_key(conn, account_id):
    """Реакции анонимных администраторов группы считаются как одна.

    Bot API не называет автора такой реакции: вместо user приходит сам чат,
    один и тот же у всех анонимных. Ключ выходит общий, строка одна, и вторая
    реакция переписывает первую. Исправить это на нашей стороне нечем -
    различителя попросту не существует, - поэтому предел закреплён тестом и
    назван в README: раскладка группы недосчитывает анонимных.
    """
    anonymous = {
        "chat": {"id": -100777, "type": "supergroup"},
        "message_id": 7,
        "date": 1767268800,
        "actor_chat": {"id": -100777, "type": "supergroup"},
    }
    first = normalize_update(
        {"update_id": 20, "message_reaction": {**anonymous,
                                               "new_reaction": [{"type": "emoji", "emoji": "👍"}]}}
    )
    second = normalize_update(
        {"update_id": 21, "message_reaction": {**anonymous,
                                               "new_reaction": [{"type": "emoji", "emoji": "👍"}]}}
    )
    assert first.reactions[0].actor_key == second.reactions[0].actor_key == "chat:-100777"

    await store(conn, account_id, first)
    await store(conn, account_id, second)

    layout = await repository.get_reactions(conn, "-100777", 7)
    assert layout["reactions"] == [{"type": "emoji", "emoji": "👍", "total_count": 1}]
    assert await scalar(conn, "SELECT COUNT(*) FROM message_reaction_actors") == 1


# --- REST ------------------------------------------------------------------


@pytest.fixture
def api_client(migrated, monkeypatch):
    """Приложение с накаченной схемой и заданным токеном.

    Синхронная, как и остальные тесты API: TestClient сам крутит приложение
    вместе с lifespan.
    """
    from fastapi.testclient import TestClient

    from spool.api.app import app
    from spool.config import settings

    monkeypatch.setattr(settings, "api_token", API_TOKEN)
    with TestClient(app) as client:
        yield client


def seed_snapshot(update: NormalizedUpdate) -> None:
    async def go() -> None:
        async with connect() as conn:
            account = await repository.upsert_account(conn, "telegram_bot", "bot")
            await repository.store_update(conn, account["id"], "telegram_bot", update)

    asyncio.run(go())


def test_rest_returns_the_layout_of_a_post(api_client):
    """Потребитель спрашивает раскладку тем же идентификатором, что знает сам:
    id чата и message_id Telegram."""
    seed_snapshot(snapshot_update(1, reactions=[thumbs_up(12), heart(3)]))

    response = api_client.get(
        f"/reactions/{CHANNEL_ID}/55", headers={"X-Spool-Token": API_TOKEN}
    )

    assert response.status_code == 200
    assert response.json() == {
        "external_chat_id": CHANNEL_ID,
        "external_message_id": 55,
        "reactions": [thumbs_up(12), heart(3)],
        "total_count": 15,
        "updated_at": "2026-01-01 12:00:00",
        "source": "snapshot",
    }


def test_rest_answers_200_for_a_post_without_reactions(api_client):
    """Пустая раскладка - это 200: «реакций пока нет» такой же ответ, как и любой."""
    response = api_client.get(
        f"/reactions/{CHANNEL_ID}/999", headers={"X-Spool-Token": API_TOKEN}
    )

    assert response.status_code == 200
    assert response.json()["reactions"] == []
    assert response.json()["total_count"] == 0


def test_null_total_count_does_not_stall_the_collector():
    """total_count: null превращается в ноль, а не роняет запись апдейта.

    Отличие от соседнего теста про битые строки - в том, что ключ здесь на
    месте, и `.get(..., 0)` его пропускает: значение становится None и живёт
    до сложения в store_reaction. Сложение падает TypeError уже внутри
    транзакции апдейта, транзакция откатывается, курсор не двигается - и
    Telegram отдаёт тот же апдейт снова. Это не потеря одной строки раскладки,
    а вставший навсегда коллектор: цена несоразмерна причине.

    Bot API объявляет поле обязательным и целым, так что вход off-spec. Но
    соседние защиты в этом же разборе стоят ровно на такой случай, а
    последствие тут тяжелее, чем у них.
    """
    update = normalize_update(
        {
            "update_id": 16,
            "message_reaction_count": {
                "chat": {"id": -1001234567890, "type": "channel"},
                "message_id": 56,
                "date": 1767268800,
                "reactions": [
                    {"type": {"type": "emoji", "emoji": "👍"}, "total_count": None},
                    {"type": {"type": "emoji", "emoji": "❤"}, "total_count": "много"},
                    {"type": {"type": "emoji", "emoji": "🔥"}, "total_count": True},
                    {"type": {"type": "emoji", "emoji": "👀"}, "total_count": 2},
                ],
            },
        }
    )

    # True - подкласс int, и без отдельной проверки он стал бы единицей:
    # счётчик, взявшийся из флага, выглядит правдоподобнее, чем ноль, и
    # потому опаснее.
    assert update.reactions[0].reactions == [
        {"type": "emoji", "emoji": "👍", "total_count": 0},
        {"type": "emoji", "emoji": "❤", "total_count": 0},
        {"type": "emoji", "emoji": "🔥", "total_count": 0},
        {"type": "emoji", "emoji": "👀", "total_count": 2},
    ]
    # Главное - что такую раскладку можно сложить. Именно это сложение и
    # роняло запись апдейта.
    assert sum(item["total_count"] for item in update.reactions[0].reactions) == 2


async def test_a_broken_counter_does_not_roll_back_the_whole_update(conn, account_id):
    """Апдейт с битым счётчиком сохраняется, а не откатывается целиком.

    Проверяется не разбор, а то, ради чего он подстрахован: запись доходит до
    конца, апдейт лежит в raw_updates. Откат здесь означал бы неподвижный
    курсор и повторную доставку того же апдейта по кругу.
    """
    update = normalize_update(
        {
            "update_id": 17,
            "message_reaction_count": {
                "chat": {"id": -1001234567890, "type": "channel"},
                "message_id": 57,
                "date": 1767268800,
                "reactions": [{"type": {"type": "emoji", "emoji": "👍"}, "total_count": None}],
            },
        }
    )

    stored = await repository.store_update(conn, account_id, "telegram_bot", update)

    assert stored is True
    assert await scalar(conn, "SELECT count(*) FROM raw_updates") == 1
    layout = await repository.get_reactions(conn, CHANNEL_ID, 57)
    assert layout["total_count"] == 0


async def test_layout_names_which_half_measured_it(conn, account_id):
    """Раскладка называет источник: снимок канала или сумма по поимённым.

    Это две разные линейки, и у сообщения, пережившего смену анонимности, в
    базе лежат обе: снимок знает общее число, но не знает авторов, а поимённые
    строки знают авторов, но пропустили анонимное окно. Свести их нечем -
    Telegram и сам этого не делает. Поэтому выдача не притворяется
    непрерывной: при смене линейки меняется source, и потребитель рейтинга
    видит, что сравнивать число с предыдущим нельзя.
    """
    await store(conn, account_id, snapshot_update(1, reactions=[thumbs_up(3)]))
    assert (await repository.get_reactions(conn, CHANNEL_ID, 55))["source"] == "snapshot"

    await store(
        conn,
        account_id,
        actor_update(2, actor_key="user:1", reactions=[{"type": "emoji", "emoji": "👍"}]),
    )
    group = await repository.get_reactions(conn, "-100777", 7)
    assert group["source"] == "actors"
    assert group["total_count"] == 1

    # У сообщения без реакций мерить было нечего, и source это признаёт -
    # пустая раскладка не выдаётся за измеренный ноль.
    empty = await repository.get_reactions(conn, CHANNEL_ID, 999)
    assert empty["source"] is None
    assert empty["reactions"] == []
