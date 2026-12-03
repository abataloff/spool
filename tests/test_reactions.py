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
    }


def test_rest_answers_200_for_a_post_without_reactions(api_client):
    """Пустая раскладка - это 200: «реакций пока нет» такой же ответ, как и любой."""
    response = api_client.get(
        f"/reactions/{CHANNEL_ID}/999", headers={"X-Spool-Token": API_TOKEN}
    )

    assert response.status_code == 200
    assert response.json()["reactions"] == []
    assert response.json()["total_count"] == 0
