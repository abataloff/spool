"""Извлечение координат файла из апдейта Bot API.

Ошибки тут молчаливые: сообщение всё равно сохранится, а вложение либо уедет
в архив в неверном варианте (превью вместо оригинала), либо не уедет вовсе -
и заметить это можно будет только через год, когда file_id уже протух.
"""

import pytest

from spool.sources.telegram.normalize import normalize_message

BASE_DATE = 1767268800  # 2026-01-01 12:00:00 UTC


def message_with(**media) -> dict:
    """Минимальный message из Bot API с одним вложением."""
    return {
        "chat": {"id": 100, "type": "private"},
        "message_id": 1,
        "date": BASE_DATE,
        **media,
    }


def media_of(**media) -> dict:
    return normalize_message(message_with(**media)).media


# --- photo: массив размеров одной картинки --------------------------------


def test_photo_takes_the_largest_size_regardless_of_order():
    """В архив идёт оригинал, а не превью.

    Telegram обычно отдаёт размеры по возрастанию, но документацией это не
    закреплено. Если брать первый или последний элемент, то при другом порядке
    в архив молча ляжет превью 90x67 - и оригинала уже не достать.
    """
    media = media_of(photo=[
        {"file_id": "mid", "file_unique_id": "u-mid", "width": 320, "height": 240},
        {"file_id": "big", "file_unique_id": "u-big", "width": 1280, "height": 960},
        {"file_id": "small", "file_unique_id": "u-small", "width": 90, "height": 67},
    ])

    assert media["type"] == "photo"
    assert media["file_id"] == "big", "в очередь ушёл не самый крупный размер"
    assert media["file_unique_id"] == "u-big"
    assert media["has_file"] is True


def test_photo_size_is_chosen_by_area_not_by_file_size():
    """file_size у PhotoSize необязателен, поэтому решают стороны, а не байты."""
    media = media_of(photo=[
        {"file_id": "big", "file_unique_id": "u-big", "width": 1280, "height": 960},
        {"file_id": "small", "file_unique_id": "u-small", "width": 90, "height": 67,
         "file_size": 999_999},
    ])

    assert media["file_id"] == "big"


def test_photo_breaks_equal_sizes_by_file_size():
    """При одинаковых сторонах крупнее тот, у кого больше байт: он и есть оригинал."""
    media = media_of(photo=[
        {"file_id": "compressed", "file_unique_id": "u-c", "width": 800, "height": 600,
         "file_size": 10_000},
        {"file_id": "original", "file_unique_id": "u-o", "width": 800, "height": 600,
         "file_size": 80_000},
    ])

    assert media["file_id"] == "original"


def test_photo_without_sizes_has_no_file():
    """Пустой массив - не повод падать: описание сохраняем, качать нечего."""
    media = media_of(photo=[])

    assert media["type"] == "photo"
    assert media["has_file"] is False
    assert media["file_unique_id"] is None


# --- Типы с одним файлом --------------------------------------------------


@pytest.mark.parametrize(
    ("media_type", "payload"),
    [
        (
            "document",
            {"file_id": "doc-1", "file_unique_id": "u-doc", "file_name": "отчёт.pdf",
             "mime_type": "application/pdf", "file_size": 2048},
        ),
        (
            "voice",
            {"file_id": "voice-1", "file_unique_id": "u-voice", "duration": 3,
             "mime_type": "audio/ogg", "file_size": 512},
        ),
        (
            "video_note",
            {"file_id": "note-1", "file_unique_id": "u-note", "length": 240, "duration": 5},
        ),
        (
            "sticker",
            {"file_id": "sticker-1", "file_unique_id": "u-sticker", "width": 512,
             "height": 512, "emoji": "🙂"},
        ),
    ],
)
def test_file_unique_id_is_extracted_for_types_with_a_file(media_type, payload):
    """Без file_unique_id очередь не дедуплицирует файл и заведёт его заново.

    Дедуп идёт именно по нему: file_id различается между ботами и протухает.
    """
    media = media_of(**{media_type: payload})

    assert media["type"] == media_type
    assert media["has_file"] is True
    assert media["file_id"] == payload["file_id"]
    assert media["file_unique_id"] == payload["file_unique_id"]
    assert media["file_size"] == payload.get("file_size")
    assert media["mime_type"] == payload.get("mime_type")


# --- Вложения без файла ---------------------------------------------------


@pytest.mark.parametrize(
    ("media_type", "payload"),
    [
        ("location", {"latitude": 55.75, "longitude": 37.61}),
        ("contact", {"phone_number": "+70000000000", "first_name": "Иван"}),
        ("poll", {"id": "1", "question": "Идём?", "options": []}),
    ],
)
def test_fileless_media_is_stored_but_marked_as_having_no_file(media_type, payload):
    """location/contact/poll - тоже media, но файла за ними нет.

    Флаг has_file отличает «файла у типа не бывает» от «файл есть, но ещё не
    скачан»: без него очередь либо упала бы на таком вложении, либо вечно
    держала бы его в pending.
    """
    media = media_of(**{media_type: payload})

    assert media["type"] == media_type
    assert media["payload"] == payload, "описание вложения обязано сохраниться в архиве"
    assert media["has_file"] is False
    assert media["file_id"] is None
    assert media["file_unique_id"] is None
    assert media["file_size"] is None
    assert media["mime_type"] is None


def test_media_with_broken_payload_has_no_file():
    """Вложение без file_id качать нечем - но и падать на нём нельзя."""
    media = media_of(document={"file_name": "без файла"})

    assert media["has_file"] is False
    assert media["file_id"] is None


# --- Превью не подменяет оригинал -----------------------------------------


@pytest.mark.parametrize("media_type", ["document", "video", "animation"])
def test_thumbnail_does_not_replace_the_main_file(media_type):
    """В архив идёт основной файл, а не его превью на 90 пикселей.

    thumbnail лежит внутри того же объекта и тоже выглядит как файл: перепутав
    их, сервис молча сохранил бы вместо видео его обложку.
    """
    media = media_of(**{media_type: {
        "file_id": "main-1",
        "file_unique_id": "u-main",
        "mime_type": "video/mp4",
        "file_size": 5_000_000,
        "thumbnail": {
            "file_id": "thumb-1",
            "file_unique_id": "u-thumb",
            "width": 90,
            "height": 60,
            "file_size": 1_200,
        },
    }})

    assert media["file_id"] == "main-1", "в очередь ушло превью вместо файла"
    assert media["file_unique_id"] == "u-main"
    assert media["file_size"] == 5_000_000


def test_photo_thumbnail_size_does_not_win_over_the_original():
    """У photo превью - это просто самый мелкий элемент того же массива."""
    media = media_of(photo=[
        {"file_id": "thumb", "file_unique_id": "u-thumb", "width": 90, "height": 60},
        {"file_id": "original", "file_unique_id": "u-orig", "width": 2560, "height": 1440},
    ])

    assert media["file_unique_id"] == "u-orig"


# --- Прочее ---------------------------------------------------------------


def test_message_without_media_has_none():
    assert normalize_message(message_with(text="просто текст")).media is None


def test_caption_is_kept_next_to_the_file():
    """Подпись к вложению - часть переписки, терять её нельзя."""
    media = media_of(
        photo=[{"file_id": "p", "file_unique_id": "u-p", "width": 10, "height": 10}],
        caption="подпись",
    )

    assert media["caption"] == "подпись"
