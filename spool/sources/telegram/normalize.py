"""Приведение объектов Bot API к общим структурам spool."""

from datetime import UTC, datetime
from typing import Any

from spool.models import NormalizedChat, NormalizedMessage, NormalizedPerson, NormalizedUpdate

# Апдейты с сообщениями, которые попадают в архив.
MESSAGE_UPDATE_KEYS = ("message", "edited_message", "channel_post", "edited_channel_post")

# Явный список: без него Telegram не присылает часть типов, а завтрашние
# новые типы не начнут молча наполнять архив мусором.
ALLOWED_UPDATES = [
    "message",
    "edited_message",
    "channel_post",
    "edited_channel_post",
    "my_chat_member",
    "chat_member",
]

# Ключи объекта message, по наличию которых определяем тип вложения.
MEDIA_KEYS = (
    "photo", "video", "audio", "voice", "video_note", "document",
    "animation", "sticker", "location", "contact", "poll",
)


def _ts(value: int | None) -> datetime | None:
    return datetime.fromtimestamp(value, tz=UTC) if value else None


def _person(user: dict[str, Any] | None) -> NormalizedPerson | None:
    if not user:
        return None
    return NormalizedPerson(
        external_user_id=str(user["id"]),
        username=user.get("username"),
        first_name=user.get("first_name"),
        last_name=user.get("last_name"),
        is_bot=user.get("is_bot", False),
    )


def _chat(chat: dict[str, Any]) -> NormalizedChat:
    return NormalizedChat(
        external_chat_id=str(chat["id"]),
        type=chat.get("type", "private"),
        # У приватного чата нет title - собираем из имени собеседника.
        title=chat.get("title") or " ".join(
            filter(None, [chat.get("first_name"), chat.get("last_name")])
        ) or None,
        username=chat.get("username"),
    )


def _media(message: dict[str, Any]) -> dict[str, Any] | None:
    """Сохраняем только описание вложения; сами файлы не выкачиваем."""
    for key in MEDIA_KEYS:
        if key in message:
            return {"type": key, "payload": message[key], "caption": message.get("caption")}
    return None


def normalize_message(
    message: dict[str, Any], direction: str = "in", edited: bool = False
) -> NormalizedMessage:
    reply_to = message.get("reply_to_message")
    return NormalizedMessage(
        chat=_chat(message["chat"]),
        external_message_id=message["message_id"],
        direction=direction,
        sent_at=_ts(message.get("date")) or datetime.now(UTC),
        sender=_person(message.get("from")),
        text=message.get("text") or message.get("caption"),
        reply_to_external_id=reply_to["message_id"] if reply_to else None,
        entities=message.get("entities") or message.get("caption_entities"),
        media=_media(message),
        # edit_date есть только у отредактированных; для нового сообщения None.
        edited_at=_ts(message.get("edit_date")) if edited else None,
    )


def normalize_update(update: dict[str, Any]) -> NormalizedUpdate:
    messages = []
    for key in MESSAGE_UPDATE_KEYS:
        if key in update:
            messages.append(normalize_message(update[key], edited=key.startswith("edited_")))
    return NormalizedUpdate(
        external_update_id=update["update_id"],
        payload=update,
        messages=messages,
    )
