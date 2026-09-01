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

# Подмножество MEDIA_KEYS без файла: описание такого вложения сохраняем как
# прежде, но скачивать у него нечего.
FILELESS_MEDIA_KEYS = frozenset({"location", "contact", "poll"})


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


def _largest_photo(sizes: Any) -> dict[str, Any] | None:
    """Выбирает самый крупный вариант из массива PhotoSize.

    Telegram отдаёт размеры по возрастанию, но документацией этот порядок не
    закреплён, а file_size у PhotoSize необязателен - полагаться на любое из
    двух по отдельности нельзя. Сортируем по площади (width/height есть всегда),
    file_size остаётся уточнением на случай одинаковых сторон.
    """
    if not isinstance(sizes, list) or not sizes:
        return None
    return max(
        sizes,
        key=lambda s: (s.get("width", 0) * s.get("height", 0), s.get("file_size") or 0),
    )


def _file_ref(media_type: str, payload: Any) -> dict[str, Any] | None:
    """Координаты файла вложения: то, чем его потом можно будет скачать.

    None означает «качать нечего»: location/contact/poll лежат в MEDIA_KEYS
    наравне с остальными, но файла за ними нет.
    """
    if media_type in FILELESS_MEDIA_KEYS:
        return None
    # У photo вместо одного объекта приходит массив размеров той же картинки.
    obj = _largest_photo(payload) if media_type == "photo" else payload
    if not isinstance(obj, dict) or not obj.get("file_id"):
        return None
    return {
        "file_id": obj["file_id"],
        # file_unique_id стабилен для одного и того же файла и не зависит от
        # бота - по нему и дедуплицируется выкачка.
        "file_unique_id": obj.get("file_unique_id"),
        # Оба поля необязательные: mime_type не приходит у photo, sticker и
        # video_note, file_size Telegram иногда не присылает вовсе. thumbnail,
        # если он есть, сознательно игнорируем - в архив идёт основной файл.
        "file_size": obj.get("file_size"),
        "mime_type": obj.get("mime_type"),
    }


def _media(message: dict[str, Any]) -> dict[str, Any] | None:
    """Описание вложения плюс координаты файла для последующей выкачки.

    Сам файл тут не качается: поллинг не должен ждать сеть на каждом вложении,
    этим занимается отдельная очередь, которой хватает полей file_*.
    """
    for key in MEDIA_KEYS:
        if key in message:
            file_ref = _file_ref(key, message[key])
            return {
                "type": key,
                "payload": message[key],
                "caption": message.get("caption"),
                # has_file отличает «файла у этого типа не бывает» от «файл
                # есть, но ещё не скачан»: без флага очередь не отличит
                # location от вложения с поломанным описанием.
                "has_file": file_ref is not None,
                **(file_ref or {
                    "file_id": None,
                    "file_unique_id": None,
                    "file_size": None,
                    "mime_type": None,
                }),
            }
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
