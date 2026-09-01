"""Все запросы к БД в одном месте: ими пользуются и коллектор, и API, и MCP."""

from datetime import datetime
from typing import Any

import aiosqlite

from spool.db import dump_json, load_json, now_db_time, row_to_dict, to_db_time
from spool.models import NormalizedMessage, NormalizedUpdate

#: Режимы разметки, которые понимает Bot API. Markdown - устаревший, оставлен
#: только ради совместимости; для нового текста стоит брать MarkdownV2 или HTML.
PARSE_MODES = ("MarkdownV2", "HTML", "Markdown")

#: Предел sendMessage на текст сообщения. Считается в кодовых единицах UTF-16,
#: где символ вне BMP (эмодзи) стоит две - подсчёт в telegram_text_length(), и
#: len() тут не годится. У подписи к медиа предел другой (1024), но подписи
#: сервис пока не отправляет.
TELEGRAM_TEXT_LIMIT = 4096


class OutboxValidationError(ValueError):
    """Исходящее не прошло проверку на входе и в очередь не попало.

    Отдельный тип нужен, чтобы вызывающие (REST, MCP) отличали «пользователь
    прислал негодные данные» от внутреннего сбоя и отвечали 4xx, а не 500.
    """


def _fts_match_query(query: str) -> str:
    """Пользовательский ввод -> безопасное выражение для FTS5 MATCH.

    В синтаксисе FTS5 кавычки, звёздочка, скобки, дефис и слова AND/OR/NOT -
    операторы, поэтому любой из них в сыром вводе даёт syntax error вместо
    результата поиска. Внутри двойных кавычек всё считается текстом, так что
    каждый токен заворачиваем в них, а внутренние кавычки удваиваем.
    Пустой ввод превращаем в пустую фразу: она валидна и ничего не находит,
    тогда как пустая строка в MATCH - снова ошибка синтаксиса.
    """
    tokens = [token.replace('"', '""') for token in query.split()]
    return " ".join(f'"{token}"' for token in tokens) or '""'


async def upsert_account(
    conn: aiosqlite.Connection,
    source: str,
    label: str,
    external_id: str | None = None,
    username: str | None = None,
) -> dict[str, Any]:
    async with conn.execute(
        """
        INSERT INTO accounts (source, label, external_id, username)
        VALUES (?, ?, ?, ?)
        ON CONFLICT (source, label) DO UPDATE
            SET external_id = COALESCE(excluded.external_id, accounts.external_id),
                username = COALESCE(excluded.username, accounts.username)
        RETURNING *
        """,
        (source, label, external_id, username),
    ) as cursor:
        row = await cursor.fetchone()
    return row_to_dict(row)


async def get_cursor_state(conn: aiosqlite.Connection, account_id: int) -> dict[str, Any]:
    async with conn.execute(
        "SELECT cursor_state FROM accounts WHERE id = ?", (account_id,)
    ) as cursor:
        row = await cursor.fetchone()
    return (load_json(row["cursor_state"]) or {}) if row else {}


async def set_cursor_state(
    conn: aiosqlite.Connection, account_id: int, state: dict[str, Any]
) -> None:
    await conn.execute(
        "UPDATE accounts SET cursor_state = ? WHERE id = ?", (dump_json(state), account_id)
    )


async def _upsert_chat(
    conn: aiosqlite.Connection, account_id: int, source: str, msg: NormalizedMessage
) -> int:
    async with conn.execute(
        """
        INSERT INTO chats (account_id, source, external_chat_id, type, title, username)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (account_id, external_chat_id) DO UPDATE
            SET title = COALESCE(excluded.title, chats.title),
                username = COALESCE(excluded.username, chats.username)
        RETURNING id
        """,
        (
            account_id,
            source,
            msg.chat.external_chat_id,
            msg.chat.type,
            msg.chat.title,
            msg.chat.username,
        ),
    ) as cursor:
        row = await cursor.fetchone()
    return row["id"]


async def _upsert_person(
    conn: aiosqlite.Connection, source: str, msg: NormalizedMessage
) -> int | None:
    if msg.sender is None:
        return None
    async with conn.execute(
        """
        INSERT INTO people (source, external_user_id, username, first_name, last_name, is_bot)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (source, external_user_id) DO UPDATE
            SET username = excluded.username,
                first_name = excluded.first_name,
                last_name = excluded.last_name,
                updated_at = ?
        RETURNING id
        """,
        (
            source,
            msg.sender.external_user_id,
            msg.sender.username,
            msg.sender.first_name,
            msg.sender.last_name,
            int(msg.sender.is_bot),
            now_db_time(),
        ),
    ) as cursor:
        row = await cursor.fetchone()
    return row["id"]


async def store_message(
    conn: aiosqlite.Connection,
    account_id: int,
    source: str,
    msg: NormalizedMessage,
    raw_update_id: int | None = None,
) -> int | None:
    """Кладёт сообщение вместе с чатом и отправителем. Возвращает id сообщения."""
    chat_id = await _upsert_chat(conn, account_id, source, msg)
    sender_id = await _upsert_person(conn, source, msg)
    sent_at = to_db_time(msg.sent_at)

    # Перезаписываем текст только у отредактированных сообщений: повторная
    # доставка того же апдейта не должна трогать уже сохранённую запись.
    async with conn.execute(
        """
        INSERT INTO messages (
            chat_id, account_id, external_message_id, raw_update_id, direction,
            sender_id, text, reply_to_external_id, entities, media, sent_at, edited_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (chat_id, external_message_id) DO UPDATE
            SET text = excluded.text,
                entities = excluded.entities,
                edited_at = excluded.edited_at
            WHERE excluded.edited_at IS NOT NULL
        RETURNING id
        """,
        (
            chat_id,
            account_id,
            msg.external_message_id,
            raw_update_id,
            msg.direction,
            sender_id,
            msg.text,
            msg.reply_to_external_id,
            dump_json(msg.entities) if msg.entities else None,
            dump_json(msg.media) if msg.media else None,
            sent_at,
            to_db_time(msg.edited_at),
        ),
    ) as cursor:
        row = await cursor.fetchone()

    message_id = row["id"] if row else None
    if message_id is None:
        # Конфликт, у которого не прошло условие DO UPDATE: строка есть, но
        # RETURNING по ней ничего не вернул - дочитываем id отдельно.
        async with conn.execute(
            "SELECT id FROM messages WHERE chat_id = ? AND external_message_id = ?",
            (chat_id, msg.external_message_id),
        ) as cursor:
            row = await cursor.fetchone()
        message_id = row["id"] if row else None

    await conn.execute(
        """
        UPDATE chats SET last_message_at = MAX(COALESCE(last_message_at, :sent_at), :sent_at)
        WHERE id = :chat_id
        """,
        {"chat_id": chat_id, "sent_at": sent_at},
    )
    return message_id


async def store_update(
    conn: aiosqlite.Connection, account_id: int, source: str, update: NormalizedUpdate
) -> bool:
    """Сохраняет апдейт целиком в одной транзакции.

    Возвращает False, если апдейт с таким id уже был - тогда ничего не пишем повторно.
    Вызывающий обязан двигать курсор только после успешного коммита.
    """
    async with conn.execute(
        """
        INSERT INTO raw_updates (account_id, external_update_id, payload)
        VALUES (?, ?, ?)
        ON CONFLICT (account_id, external_update_id) DO NOTHING
        RETURNING id
        """,
        (account_id, update.external_update_id, dump_json(update.payload)),
    ) as cursor:
        row = await cursor.fetchone()
    if row is None:
        return False

    for msg in update.messages:
        await store_message(conn, account_id, source, msg, row["id"])
    return True


async def list_chats(
    conn: aiosqlite.Connection,
    consumer: str | None = None,
    unread_only: bool = False,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """Список чатов; при указанном consumer - со счётчиком непрочитанного для него.

    Непрочитанное считается коррелированным подзапросом, а не COUNT(...) FILTER
    по джойну: чат без сообщений не выпадает, а группировать по курсору не нужно.
    Обёртка в CTE - чтобы фильтровать по уже посчитанному unread.
    ORDER BY ... DESC в SQLite сам кладёт NULL в конец, NULLS LAST не требуется.
    """
    async with conn.execute(
        """
        WITH chat_rows AS (
            SELECT c.id, c.external_chat_id, c.type, c.title, c.username, c.last_message_at,
                   a.label AS account,
                   (SELECT COUNT(*) FROM messages m
                     WHERE m.chat_id = c.id
                       AND m.direction = 'in'
                       AND m.id > COALESCE(
                           (SELECT cur.last_seen_message_id FROM cursors cur
                             WHERE cur.chat_id = c.id AND cur.consumer = :consumer),
                           0
                       )) AS unread,
                   (SELECT m.text FROM messages m
                     WHERE m.chat_id = c.id ORDER BY m.id DESC LIMIT 1) AS last_text
            FROM chats c
            JOIN accounts a ON a.id = c.account_id
        )
        SELECT * FROM chat_rows
        WHERE NOT :unread_only OR unread > 0
        ORDER BY last_message_at DESC
        LIMIT :limit
        """,
        {"consumer": consumer, "unread_only": int(unread_only), "limit": limit},
    ) as cursor:
        rows = await cursor.fetchall()
    return [row_to_dict(row) for row in rows]


async def get_messages(
    conn: aiosqlite.Connection,
    chat_id: int,
    after_id: int | None = None,
    before_id: int | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    async with conn.execute(
        """
        SELECT m.id, m.external_message_id, m.direction, m.text, m.sent_at, m.edited_at,
               m.reply_to_external_id, m.media,
               p.username AS sender_username, p.first_name AS sender_first_name
        FROM messages m
        LEFT JOIN people p ON p.id = m.sender_id
        WHERE m.chat_id = :chat_id
          AND (:after_id IS NULL OR m.id > :after_id)
          AND (:before_id IS NULL OR m.id < :before_id)
        ORDER BY m.id DESC
        LIMIT :limit
        """,
        {"chat_id": chat_id, "after_id": after_id, "before_id": before_id, "limit": limit},
    ) as cursor:
        rows = await cursor.fetchall()
    return [row_to_dict(row, ("media",)) for row in rows]


async def search_messages(
    conn: aiosqlite.Connection,
    query: str,
    chat_id: int | None = None,
    since: datetime | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    async with conn.execute(
        """
        SELECT m.id, m.chat_id, c.title AS chat_title, m.direction, m.text, m.sent_at,
               p.username AS sender_username
        FROM messages_fts
        JOIN messages m ON m.id = messages_fts.rowid
        JOIN chats c ON c.id = m.chat_id
        LEFT JOIN people p ON p.id = m.sender_id
        WHERE messages_fts MATCH :query
          AND (:chat_id IS NULL OR m.chat_id = :chat_id)
          AND (:since IS NULL OR m.sent_at >= :since)
        ORDER BY m.sent_at DESC
        LIMIT :limit
        """,
        {
            "query": _fts_match_query(query),
            "chat_id": chat_id,
            "since": to_db_time(since),
            "limit": limit,
        },
    ) as cursor:
        rows = await cursor.fetchall()
    return [row_to_dict(row) for row in rows]


async def mark_read(
    conn: aiosqlite.Connection, consumer: str, chat_id: int, up_to_message_id: int | None = None
) -> int:
    """Двигает курсор потребителя. Без up_to_message_id - до последнего сообщения чата."""
    if up_to_message_id is None:
        async with conn.execute(
            "SELECT COALESCE(MAX(id), 0) AS last_id FROM messages WHERE chat_id = ?", (chat_id,)
        ) as cursor:
            row = await cursor.fetchone()
        up_to_message_id = row["last_id"]

    async with conn.execute(
        """
        INSERT INTO cursors (consumer, chat_id, last_seen_message_id)
        VALUES (?, ?, ?)
        ON CONFLICT (consumer, chat_id) DO UPDATE
            SET last_seen_message_id = MAX(
                    cursors.last_seen_message_id, excluded.last_seen_message_id
                ),
                updated_at = ?
        RETURNING last_seen_message_id
        """,
        (consumer, chat_id, up_to_message_id, now_db_time()),
    ) as cursor:
        row = await cursor.fetchone()
    return row["last_seen_message_id"]


def telegram_text_length(text: str) -> int:
    """Длина так, как её считает Telegram: в кодовых единицах UTF-16.

    Символы вне BMP (эмодзи и часть иероглифов) занимают там две единицы, и
    len() их недосчитывает. Иначе текст из 4096 «символов» с эмодзи проходит
    валидацию, получает 400 от Bot API и молча оседает в failed - при том что
    вызывающему на постановку в очередь уже ответили успехом.
    """
    return len(text.encode("utf-16-le")) // 2


def validate_outbox_text(text: str, parse_mode: str | None = None) -> None:
    """Проверяет то, что Telegram всё равно отверг бы, но уже после постановки.

    Проверка живёт здесь, а не в REST-слое, потому что enqueue_outbox - единая
    точка входа в очередь для REST, MCP и CLI. Отказ на входе лучше отказа при
    отправке: 4xx от Bot API воркер считает постоянной ошибкой и сразу ставит
    записи failed, а тот, кто её создал, к этому моменту давно получил ответ и
    об ошибке не узнает.
    """
    if parse_mode is not None and parse_mode not in PARSE_MODES:
        raise OutboxValidationError(
            f"Неизвестный parse_mode {parse_mode!r}. Допустимые значения: "
            f"{', '.join(PARSE_MODES)}, либо не указывать - тогда текст уйдёт без разметки"
        )

    # Слишком длинный текст отклоняем, а не режем и не разбиваем на части.
    # Резать - незаметная потеря данных: отправитель не узнает, что хвост не
    # дошёл до адресата. Разбивать - удобнее всего вызывающему, но рвёт сразу
    # два инварианта: idempotency_key перестаёт соответствовать одной записи
    # (повтор с тем же ключом уже не может вернуть «ту самую» запись), а
    # граница части может прийтись на середину разметки parse_mode - незакрытый
    # тег ломает разбор всего, что после разрыва. Отказ же приходит вызывающему
    # синхронно и с цифрами: он знает смысл своего текста и разобьёт его
    # осмысленно, своими ключами и не порвав разметку.
    length = telegram_text_length(text)
    if length > TELEGRAM_TEXT_LIMIT:
        raise OutboxValidationError(
            f"Текст длиннее предела Telegram: {length} символов при пределе "
            f"{TELEGRAM_TEXT_LIMIT}. Разбейте его на несколько сообщений - каждое "
            f"со своим idempotency_key"
        )


async def enqueue_outbox(
    conn: aiosqlite.Connection,
    chat_id: int,
    text: str,
    idempotency_key: str,
    reply_to_external_id: int | None = None,
    parse_mode: str | None = None,
) -> dict[str, Any]:
    """Ставит исходящее в очередь. Повторный вызов с тем же ключом вернёт существующую запись.

    parse_mode - режим разметки Bot API (см. PARSE_MODES); None означает
    отправку как есть, без форматирования. Негодный ввод отклоняется
    OutboxValidationError до записи в очередь.
    """
    validate_outbox_text(text, parse_mode)

    # DO UPDATE вместо DO NOTHING: при DO NOTHING конфликтная строка не попадает
    # в RETURNING, а вызывающему нужен id уже стоящей в очереди записи.
    # Записанный parse_mode при конфликте не трогаем по той же причине, что и
    # текст: у ключа идемпотентности одно сообщение, и оно уже могло уйти.
    async with conn.execute(
        """
        INSERT INTO outbox (chat_id, text, idempotency_key, reply_to_external_id, parse_mode)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (idempotency_key) DO UPDATE SET text = outbox.text
        RETURNING id, status, external_message_id
        """,
        (chat_id, text, idempotency_key, reply_to_external_id, parse_mode),
    ) as cursor:
        row = await cursor.fetchone()
    return row_to_dict(row)
