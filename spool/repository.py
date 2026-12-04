"""Все запросы к БД в одном месте: ими пользуются и коллектор, и API, и MCP."""

from datetime import UTC, datetime, timedelta
from typing import Any

import aiosqlite

from spool.config import settings
from spool.db import dump_json, load_json, now_db_time, row_to_dict, to_db_time
from spool.models import NormalizedMessage, NormalizedReaction, NormalizedUpdate

#: Режимы разметки, которые понимает Bot API. Markdown - устаревший, оставлен
#: только ради совместимости; для нового текста стоит брать MarkdownV2 или HTML.
PARSE_MODES = ("MarkdownV2", "HTML", "Markdown")

#: Предел sendMessage на текст сообщения. Считается в кодовых единицах UTF-16,
#: где символ вне BMP (эмодзи) стоит две - подсчёт в telegram_text_length(), и
#: len() тут не годится. У подписи к медиа предел другой (1024), но подписи
#: сервис пока не отправляет.
TELEGRAM_TEXT_LIMIT = 4096

#: Условие, при котором встреча вложения возвращает запись в очередь. Одно
#: место на все четыре поля апсерта: разъехавшиеся копии дали бы запись,
#: которая наполовину воскресла - pending со счётчиком исчерпанных попыток.
#:
#: Воскрешаем только failed и только со сменившимся file_id: это и есть тот
#: случай, ради которого всё писалось - файл протух, но ту же картинку
#: прислали заново, и свежим file_id её ещё можно забрать. Тот же file_id
#: означает ту же неудачу: возврат в очередь по каждой пересылке превратился
#: бы в бесконечный круг перезакачек. Условие на excluded.status отсекает
#: вложения, которые по текущим настройкам качать не надо (skipped): иначе
#: файл больше предела уходил бы в очередь ради гарантированной ошибки.
_MEDIA_REVIVE_CONDITION = (
    "media_files.status = 'failed'"
    " AND excluded.status = 'pending'"
    " AND excluded.file_id <> media_files.file_id"
)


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


def _media_queue_row(media: dict[str, Any]) -> tuple[str, str | None] | None:
    """Решает, с каким статусом заводить вложение. None - заводить нечего.

    Отдельная функция, чтобы решение «качать / пропустить» читалось целиком, а
    не было размазано по SQL-вызову.
    """
    # Настройка выключает выкачку целиком: без неё очередь копила бы работу,
    # которую никто не выполняет, и записи вечно висели бы в pending.
    if not settings.media_enabled:
        return None

    # location, contact и poll - тоже media по типу, но файла за ними нет.
    # Их же ветка ловит старые записи и источники, где скачивать нечего:
    # поля для скачивания читаем через .get() и молча пропускаем вложение.
    file_unique_id = media.get("file_unique_id")
    if not file_unique_id:
        return None

    # Стикеры (и прочее из media_skip_types) всё-таки заводим записью со
    # статусом skipped, а не пропускаем вовсе: пустой media_file_id у
    # сообщения неотличим от «файла ещё не дошли руки завести», а явный
    # skipped сразу отвечает потребителю, что файла не будет и ждать нечего.
    # Очередь такие записи не занимают - воркер берёт только pending.
    if media.get("type") in settings.skipped_media_types:
        return "skipped", "Тип вложения в SPOOL_MEDIA_SKIP_TYPES"

    # Bot API не отдаёт файлы больше media_max_size, так что ставить их в
    # очередь - гарантированно потратить все попытки впустую. Размер в апдейте
    # есть не всегда; когда его нет, узнаем предел уже при скачивании.
    file_size = media.get("file_size")
    if file_size is not None and file_size > settings.media_max_size:
        return "skipped", (
            f"Файл {file_size} байт больше предела {settings.media_max_size}: "
            f"Bot API такой не отдаёт"
        )

    return "pending", None


async def enqueue_media(
    conn: aiosqlite.Connection, source: str, message_id: int, media: dict[str, Any]
) -> int | None:
    """Заводит (или находит) запись файла и привязывает её к сообщению.

    Единственная точка постановки вложения в очередь: ею пользуются и приём
    сообщений, и наверстывание (spool media-backfill). Решение «заводить и с
    каким статусом» целиком лежит в _media_queue_row, так что вторая копия
    правила ниоткуда не возникает.
    """
    decision = _media_queue_row(media)
    if decision is None:
        return None
    status, last_error = decision

    # Дедуп по file_unique_id: он стабилен для файла, тогда как file_id
    # различается между ботами и протухает со временем. При повторной встрече
    # обновляем file_id на свежий - старым скачать уже может не получиться.
    # Статус при этом обычно не трогаем: скачанный файл повторно качать не
    # надо, а skipped не должен оживать от каждой пересылки. Исключение -
    # _MEDIA_REVIVE_CONDITION: запись, которую похоронил протухший file_id,
    # заслуживает новой попытки, раз file_id пришёл другой. Счётчик попыток и
    # ошибку при этом обнуляем: пауза и last_error относились к мёртвому
    # file_id, а с этим файл ещё не пробовали качать ни разу.
    async with conn.execute(
        f"""
        INSERT INTO media_files (
            source, file_unique_id, file_id, type, mime_type, file_size, status, last_error
        )
        VALUES (:source, :file_unique_id, :file_id, :type, :mime_type, :file_size,
                :status, :last_error)
        ON CONFLICT (source, file_unique_id) DO UPDATE
            SET file_id = excluded.file_id,
                mime_type = COALESCE(excluded.mime_type, media_files.mime_type),
                file_size = COALESCE(media_files.file_size, excluded.file_size),
                status = CASE WHEN {_MEDIA_REVIVE_CONDITION}
                              THEN 'pending' ELSE media_files.status END,
                attempts = CASE WHEN {_MEDIA_REVIVE_CONDITION}
                                THEN 0 ELSE media_files.attempts END,
                next_attempt_at = CASE WHEN {_MEDIA_REVIVE_CONDITION}
                                       THEN :now ELSE media_files.next_attempt_at END,
                last_error = CASE WHEN {_MEDIA_REVIVE_CONDITION}
                                  THEN NULL ELSE media_files.last_error END
        RETURNING id
        """,
        {
            "source": source,
            "file_unique_id": media["file_unique_id"],
            "file_id": media.get("file_id", ""),
            "type": media.get("type") or "unknown",
            "mime_type": media.get("mime_type"),
            "file_size": media.get("file_size"),
            "status": status,
            "last_error": last_error,
            "now": now_db_time(),
        },
    ) as cursor:
        row = await cursor.fetchone()

    media_file_id = row["id"]
    await conn.execute(
        "UPDATE messages SET media_file_id = ? WHERE id = ?", (media_file_id, message_id)
    )
    return media_file_id


async def messages_missing_media_file(
    conn: aiosqlite.Connection, after_id: int, limit: int
) -> list[dict[str, Any]]:
    """Пачка сообщений с описанием вложения, но без ссылки на media_files.

    Так выглядит всё, что накопилось при SPOOL_MEDIA_ENABLED=false: описание в
    messages.media есть, а записи в очереди нет. Отсюда же берутся сообщения
    старше самой подсистемы медиа.

    Постранично по возрастанию id, а не одним запросом: архив может быть
    большим, и тянуть его целиком в память незачем. Курсором служит сам id -
    он же первичный ключ, так что пачка берётся по индексу, а не сканом с
    OFFSET, который на дальних страницах перечитывает всё начало таблицы.

    source читается из chats: у messages своей колонки нет, а file_id
    действителен только внутри своего источника.
    """
    async with conn.execute(
        """
        SELECT m.id, m.media, c.source
        FROM messages m
        JOIN chats c ON c.id = m.chat_id
        WHERE m.media IS NOT NULL AND m.media_file_id IS NULL AND m.id > :after_id
        ORDER BY m.id
        LIMIT :limit
        """,
        {"after_id": after_id, "limit": limit},
    ) as cursor:
        rows = await cursor.fetchall()
    return [row_to_dict(row, ("media",)) for row in rows]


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

    # Вложение ставим в очередь после сообщения: связь идёт от messages к
    # media_files, и без id сообщения привязать файл не к чему.
    if message_id is not None and msg.media:
        await enqueue_media(conn, source, message_id, msg.media)

    await conn.execute(
        """
        UPDATE chats SET last_message_at = MAX(COALESCE(last_message_at, :sent_at), :sent_at)
        WHERE id = :chat_id
        """,
        {"chat_id": chat_id, "sent_at": sent_at},
    )
    return message_id


async def store_reaction(
    conn: aiosqlite.Connection, source: str, reaction: NormalizedReaction
) -> None:
    """Сохраняет раскладку реакций по одному сообщению.

    Апдейт реакций приносит снимок текущего состояния, а не дельту, поэтому
    строка перезаписывается целиком: снятая читателем реакция исчезает сама,
    а повторная доставка того же состояния ничего не удваивает.

    Условие на reaction_date - защита от апдейта, приехавшего не по порядку.
    Telegram группирует апдейты реакций и доставляет с задержкой до нескольких
    минут, а коллектор после рестарта добирает неподтверждённое, - без этого
    условия снимок с более старым date лёг бы поверх свежего и молча откатил
    бы счётчики назад. Сравнение нестрогое (>=): date идёт с точностью до
    секунды, два разных снимка внутри одной секунды по нему не упорядочить, и
    из двух одинаково датированных разумнее оставить пришедший позже -
    дубль того же апдейта сюда не доходит, его отсекает store_update.

    Чата и сообщения в архиве может не быть вовсе: пост опубликован до
    появления spool или апдейт с сообщением потерян. Это рабочий случай, а не
    ошибка, - поэтому реакция хранится по паре (external_chat_id,
    external_message_id) и ни на что не ссылается.
    """
    params = {
        "source": source,
        "chat": reaction.chat.external_chat_id,
        "message": reaction.external_message_id,
        "reactions": dump_json(reaction.reactions) or "[]",
        "date": to_db_time(reaction.date),
        "now": now_db_time(),
    }
    if reaction.actor_key is None:
        params["total"] = sum(item.get("total_count", 0) for item in reaction.reactions)
        await conn.execute(
            """
            INSERT INTO message_reaction_counts (
                source, external_chat_id, external_message_id,
                reactions, total_count, reaction_date, updated_at
            )
            VALUES (:source, :chat, :message, :reactions, :total, :date, :now)
            ON CONFLICT (source, external_chat_id, external_message_id) DO UPDATE
                SET reactions = excluded.reactions,
                    total_count = excluded.total_count,
                    reaction_date = excluded.reaction_date,
                    updated_at = excluded.updated_at
                WHERE excluded.reaction_date >= message_reaction_counts.reaction_date
            """,
            params,
        )
        return

    params["actor"] = reaction.actor_key
    await conn.execute(
        """
        INSERT INTO message_reaction_actors (
            source, external_chat_id, external_message_id,
            actor_key, reactions, reaction_date, updated_at
        )
        VALUES (:source, :chat, :message, :actor, :reactions, :date, :now)
        ON CONFLICT (source, external_chat_id, external_message_id, actor_key) DO UPDATE
            SET reactions = excluded.reactions,
                reaction_date = excluded.reaction_date,
                updated_at = excluded.updated_at
            WHERE excluded.reaction_date >= message_reaction_actors.reaction_date
        """,
        params,
    )


def _reaction_group_key(reaction: dict[str, Any]) -> tuple[tuple[str, str], ...]:
    """Чем один эмодзи отличается от другого при подсчёте поимённых реакций.

    Ключ собирается из всех полей ReactionType, а не из известных заранее:
    кроме emoji и custom_emoji_id бывает paid, и новый тип не должен слиться с
    соседним в одну строку раскладки. Значения приводятся к строке, чтобы ключ
    оставался хешируемым, даже если однажды приедет вложенный объект.
    """
    return tuple(sorted((key, str(value)) for key, value in reaction.items()))


def _counts_from_actors(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Поимённые реакции -> агрегат вида «эмодзи: сколько человек».

    Нужен для групп: там Telegram присылает только «кто что поставил», готовых
    счётчиков нет. Считается на чтении, а не поддерживается отдельной строкой:
    агрегат, который пересчитывается из состояния, не умеет разъезжаться с ним.
    """
    totals: dict[tuple[tuple[str, str], ...], dict[str, Any]] = {}
    for row in rows:
        for reaction in load_json(row["reactions"]) or []:
            if not isinstance(reaction, dict):
                continue
            entry = totals.setdefault(
                _reaction_group_key(reaction), {**reaction, "total_count": 0}
            )
            entry["total_count"] += 1
    # Популярные сверху, как в снимке Telegram; ключ в сортировке - чтобы
    # одинаковые счётчики давали стабильный порядок от запроса к запросу.
    return sorted(
        totals.values(),
        key=lambda item: (-item["total_count"], _reaction_group_key(item)),
    )


async def get_reactions(
    conn: aiosqlite.Connection, external_chat_id: str, external_message_id: int
) -> dict[str, Any]:
    """Текущая раскладка реакций по сообщению.

    Адресация внешняя - та же пара, которой потребитель знает пост: id чата и
    message_id Telegram. Сообщения в архиве может не быть, и это не повод
    отказывать: у поста без реакций раскладка просто пустая.

    Источник - снимок счётчиков (каналы). Если его нет, раскладка считается из
    поимённых реакций (группы): так один и тот же ответ получается и там, и
    там. Снимок при прочих равных приоритетнее: в нём учтены реакции, которых
    в поимённых нет (анонимные и от аккаунтов, чьи апдейты боту не приходят).

    Обе таблицы по одному сообщению заполнены разом редко, но заполнены: чат
    меняет анонимность реакций, и Telegram переключается с одного типа апдейта
    на другой. Безусловный приоритет снимка в этом случае прятал бы всё, что
    пришло после него, навсегда - пустой снимок «все реакции сняли» отдавал бы
    ноль поверх накопленных поимённых реакций. Поэтому выбирается тот источник,
    чей последний апдейт свежее; одинаково датированные решаются в пользу
    снимка - он полнее.

    Предел этого выбора назван в поле source, и назван не из педантизма.
    Чат, переключивший анонимность туда и обратно, оставляет в базе две
    несопоставимые половины: снимок знает общее число, но не знает, кто
    голосовал, а поимённые строки знают авторов, но пропустили всё, что
    происходило в анонимном окне. После возврата к поимённым реакциям свежей
    становится вторая половина, и счётчик честно падает с пятидесяти до трёх.
    Свести их Telegram не даёт - он и сам этого не делает. Поэтому раскладка
    не притворяется непрерывной, а называет, какой половиной измерена:
    потребитель рейтинга видит смену source и понимает, что сравнивать число
    с предыдущим нельзя.

    updated_at - время апдейта по Telegram, а не момент записи: по нему
    потребитель понимает, насколько свежа раскладка. У пустой - None,
    и source у неё тоже None: измерять было нечего.
    """
    async with conn.execute(
        """
        SELECT reactions, total_count, reaction_date
        FROM message_reaction_counts
        WHERE external_chat_id = :chat AND external_message_id = :message
        ORDER BY reaction_date DESC
        LIMIT 1
        """,
        {"chat": external_chat_id, "message": external_message_id},
    ) as cursor:
        snapshot = await cursor.fetchone()

    async with conn.execute(
        """
        SELECT reactions, reaction_date
        FROM message_reaction_actors
        WHERE external_chat_id = :chat AND external_message_id = :message
        """,
        {"chat": external_chat_id, "message": external_message_id},
    ) as cursor:
        rows = [row_to_dict(row) for row in await cursor.fetchall()]
    # Свежесть поимённой раскладки определяет самый поздний из учтённых
    # апдейтов. Даты лежат TEXT в UTC, поэтому сравниваются как строки.
    actors_date = max((row["reaction_date"] for row in rows), default=None)

    if snapshot is not None and (
        actors_date is None or snapshot["reaction_date"] >= actors_date
    ):
        reactions = load_json(snapshot["reactions"]) or []
        total_count = snapshot["total_count"]
        updated_at = snapshot["reaction_date"]
        source_kind = "snapshot"
    else:
        reactions = _counts_from_actors(rows)
        total_count = sum(item["total_count"] for item in reactions)
        updated_at = actors_date
        source_kind = "actors" if rows else None

    return {
        "external_chat_id": external_chat_id,
        "external_message_id": external_message_id,
        "reactions": reactions,
        "total_count": total_count,
        "updated_at": updated_at,
        # snapshot - анонимные счётчики канала, actors - сумма по поимённым
        # реакциям группы, None - реакций не было вовсе. Числа из разных
        # source между собой не сравниваются, см. docstring.
        "source": source_kind,
    }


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
    # Реакции - в той же транзакции и после проверки на дубль: повторно
    # доставленный апдейт не имеет права ни дописать раскладку, ни переписать
    # её тем, что уже учтено.
    for reaction in update.reactions:
        await store_reaction(conn, source, reaction)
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
    """Лента сообщений чата.

    Кроме описания вложения (media) отдаёт состояние выкачки файла:
    media_status - pending / downloading / done / failed / skipped, а
    media_local_path - путь внутри каталога SPOOL_MEDIA_DIR, заполненный
    только у done. У сообщения без вложения оба поля None, так что
    потребитель отличает «файл лежит там-то» от «ещё качается» и от
    «не будет скачан» без обращения к другим таблицам.
    """
    async with conn.execute(
        """
        SELECT m.id, m.external_message_id, m.direction, m.text, m.sent_at, m.edited_at,
               m.reply_to_external_id, m.media,
               p.username AS sender_username, p.first_name AS sender_first_name,
               mf.status AS media_status, mf.local_path AS media_local_path
        FROM messages m
        LEFT JOIN people p ON p.id = m.sender_id
        LEFT JOIN media_files mf ON mf.id = m.media_file_id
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


async def claim_media_batch(conn: aiosqlite.Connection, limit: int) -> list[dict[str, Any]]:
    """Арендует пачку файлов на скачивание: pending -> downloading одним UPDATE.

    В SQLite нет SKIP LOCKED, поэтому запись «арендуется» сменой статуса: с
    этого момента другой воркер её не увидит. В next_attempt_at кладём момент
    аренды - по нему requeue_stale_media находит протухшие тем же индексом,
    что и обычная очередь.

    Транзакцию открывает вызывающий (см. worker._claim_batch), и это не
    формальность: аренда и дочитывание аккаунта обязаны попасть в одну. Между
    UPDATE и SELECT коллектор успевает записать сообщение с тем же файлом от
    другого бота - тогда file_id у нас на руках от одного бота, а метка
    вернётся от другого, и Telegram ответит «file not found».
    """
    now = now_db_time()
    async with conn.execute(
        """
        UPDATE media_files SET status = 'downloading', next_attempt_at = ?
        WHERE id IN (
            SELECT id FROM media_files
            WHERE status = 'pending' AND next_attempt_at <= ?
            ORDER BY id
            LIMIT ?
        )
        RETURNING id, file_id, file_unique_id, type, mime_type, attempts
        """,
        (now, now, limit),
    ) as cursor:
        rows = [dict(row) for row in await cursor.fetchall()]
    if not rows:
        return []

    # media_files с аккаунтом не связана: один и тот же файл встречается в
    # сообщениях разных ботов. Берём аккаунт самого свежего сообщения с этим
    # файлом - именно оно последним обновило file_id, а file_id действителен
    # только для того бота, который его получил. Любой другой аккаунт из
    # истории дал бы «file not found» на скачивании.
    placeholders = ", ".join("?" * len(rows))
    async with conn.execute(
        f"""
        SELECT m.media_file_id AS media_id, a.label AS account_label
        FROM messages m
        JOIN accounts a ON a.id = m.account_id
        WHERE m.media_file_id IN ({placeholders})
          AND m.id = (
              SELECT MAX(m2.id) FROM messages m2 WHERE m2.media_file_id = m.media_file_id
          )
        """,
        [row["id"] for row in rows],
    ) as cursor:
        labels = {row["media_id"]: row["account_label"] for row in await cursor.fetchall()}

    for row in rows:
        row["account_label"] = labels.get(row["id"])
    return rows


async def mark_media_done(
    conn: aiosqlite.Connection, media_id: int, local_path: str, file_size: int
) -> None:
    """Фиксирует успех: путь внутри каталога медиа и реальный размер файла.

    last_error чистим - иначе после удачного ретрая в выдаче осталась бы
    ошибка предыдущей попытки, и файл выглядел бы битым.
    """
    await conn.execute(
        """
        UPDATE media_files
        SET status = 'done', local_path = ?, file_size = ?, last_error = NULL, downloaded_at = ?
        WHERE id = ?
        """,
        (local_path, file_size, now_db_time(), media_id),
    )


async def mark_media_failed(
    conn: aiosqlite.Connection, media_id: int, attempts: int, error: str, retry: bool
) -> None:
    """Снимает аренду после неудачи. attempts - счётчик до этой попытки.

    По образцу outbox: временную ошибку возвращаем в pending с экспоненциальной
    паузой, постоянную (файла нет, бот не тот) и исчерпанные попытки - в failed.
    Предел попыток задаётся SPOOL_MEDIA_MAX_ATTEMPTS. failed тут не приговор:
    когда то же вложение придёт снова со свежим file_id, enqueue_media вернёт
    запись в очередь.
    """
    attempts += 1
    if retry and attempts < settings.media_max_attempts:
        # Экспоненциальная пауза: 2, 4, 8, ... секунды.
        next_attempt_at = to_db_time(datetime.now(UTC) + timedelta(seconds=2**attempts))
        await conn.execute(
            """
            UPDATE media_files
            SET status = 'pending', attempts = ?, last_error = ?, next_attempt_at = ?
            WHERE id = ?
            """,
            (attempts, error, next_attempt_at, media_id),
        )
    else:
        await conn.execute(
            "UPDATE media_files SET status = 'failed', attempts = ?, last_error = ? WHERE id = ?",
            (attempts, error, media_id),
        )


async def requeue_stale_media(conn: aiosqlite.Connection, lease: timedelta) -> tuple[int, int]:
    """Снимает протухшие аренды. Возвращает (вернули в pending, пометили failed).

    Ровно тот же баг, что чинили в outbox (issue #3): воркер, убитый между
    арендой и фиксацией, оставляет запись в downloading навсегда - снять её
    больше некому. next_attempt_at у арендованной записи - момент аренды, так
    что протухшие ищутся тем же индексом.

    Возврат считается попыткой: файл, роняющий воркер на скачивании, иначе
    крутился бы вечно мимо media_max_attempts - аренда протухала бы снова и
    снова, а attempts оставался нулём.
    """
    deadline = to_db_time(datetime.now(UTC) - lease)
    async with conn.execute(
        """
        UPDATE media_files
        SET attempts = attempts + 1,
            status = CASE WHEN attempts + 1 >= :max THEN 'failed' ELSE 'pending' END,
            last_error = 'Аренда скачивания протухла, попыток: ' || (attempts + 1)
                || '. Воркер не довёл скачивание до конца: перезапуск, падение'
                || ' или зависание процесса'
        WHERE status = 'downloading' AND next_attempt_at <= :deadline
        RETURNING status
        """,
        {"max": settings.media_max_attempts, "deadline": deadline},
    ) as cursor:
        statuses = [row["status"] for row in await cursor.fetchall()]
    failed = sum(1 for status in statuses if status == "failed")
    return len(statuses) - failed, failed


# --- Веб-панель -------------------------------------------------------------
#
# Запросы, которыми пользуется только админка. Держим их здесь же: правило
# «весь SQL в одном месте» важнее, чем разделение по потребителям, - иначе
# схема начнёт расползаться по модулям.


async def create_admin_session(
    conn: aiosqlite.Connection,
    token_hash: str,
    csrf_token: str,
    password_hash: str,
    ttl: timedelta,
    user_agent: str | None = None,
    remote_addr: str | None = None,
) -> None:
    await conn.execute(
        "INSERT INTO admin_sessions"
        " (token_hash, csrf_token, password_hash, expires_at, user_agent, remote_addr)"
        " VALUES (?, ?, ?, ?, ?, ?)",
        (
            token_hash,
            csrf_token,
            password_hash,
            to_db_time(datetime.now(UTC) + ttl),
            user_agent,
            remote_addr,
        ),
    )


async def get_admin_session(
    conn: aiosqlite.Connection, token_hash: str, password_hash: str
) -> dict[str, Any] | None:
    """Живая сессия по хешу cookie. Протухшая считается отсутствующей.

    Отпечаток пароля - часть условия, а не проверка после выборки: сессия,
    выданная при другом пароле, не должна существовать для вызывающего вовсе.
    Так смена SPOOL_ADMIN_PASSWORD гасит все прежние сессии разом - иначе
    «сменил пароль» не было бы ответом на утечку cookie.
    """
    async with conn.execute(
        "SELECT * FROM admin_sessions"
        " WHERE token_hash = ? AND password_hash = ? AND expires_at > ?",
        (token_hash, password_hash, now_db_time()),
    ) as cursor:
        row = await cursor.fetchone()
    return row_to_dict(row) if row else None


async def delete_admin_sessions_of_other_passwords(
    conn: aiosqlite.Connection, password_hash: str
) -> int:
    """Убирает сессии, выданные при другом пароле: они уже недействительны."""
    cursor = await conn.execute(
        "DELETE FROM admin_sessions WHERE password_hash <> ?", (password_hash,)
    )
    return cursor.rowcount


async def list_admin_sessions(
    conn: aiosqlite.Connection, password_hash: str
) -> list[dict[str, Any]]:
    """Живые сессии текущего пароля - те же, что пускают в панель.

    Условие повторяет get_admin_session без token_hash: список обязан
    показывать ровно те входы, которые действуют. Протухшие и выданные при
    другом пароле сюда не попадают - они уже никого не пускают, а строка в
    списке с кнопкой «закрыть» обещала бы обратное.

    Порядок по времени входа: сверху самый старый, и забытая неделю назад
    вкладка не уезжает вниз при каждом новом входе.
    """
    async with conn.execute(
        "SELECT * FROM admin_sessions"
        " WHERE password_hash = ? AND expires_at > ?"
        " ORDER BY created_at, token_hash",
        (password_hash, now_db_time()),
    ) as cursor:
        rows = await cursor.fetchall()
    return [row_to_dict(row) for row in rows]


async def delete_admin_session(conn: aiosqlite.Connection, token_hash: str) -> bool:
    """Гасит сессию. False - такой сессии уже нет.

    Возвращаем признак, а не None: закрытие чужой сессии из панели обязано
    отличать «закрыл» от «её и так не было» - вторая кнопка на той же строке
    должна сказать, что список устарел, а не сделать вид, что сработала.
    """
    cursor = await conn.execute(
        "DELETE FROM admin_sessions WHERE token_hash = ?", (token_hash,)
    )
    return cursor.rowcount > 0


async def mark_admin_session_seen(conn: aiosqlite.Connection, token_hash: str) -> None:
    """Отмечает обращение сессии.

    Звать на каждый запрос страницы нельзя: это запись, а запись в SQLite идёт
    под глобальной блокировкой, которой ждут коллектор и воркеры. Ровно из-за
    этого колонку когда-то и убрали из схемы. Частоту ограничивает вызывающий -
    см. spool.admin.session.load_session.
    """
    await conn.execute(
        "UPDATE admin_sessions SET last_seen_at = ? WHERE token_hash = ?",
        (now_db_time(), token_hash),
    )


async def purge_expired_admin_sessions(conn: aiosqlite.Connection) -> int:
    """Уборка протухших сессий. Без неё таблица растёт от каждого входа."""
    cursor = await conn.execute(
        "DELETE FROM admin_sessions WHERE expires_at <= ?", (now_db_time(),)
    )
    return cursor.rowcount


async def mark_account_polled(conn: aiosqlite.Connection, account_id: int) -> None:
    """Отметка живости источника на витке поллинга.

    Судить о живости по последнему сообщению нельзя: в тихом чате апдейтов нет
    часами, и остановившийся коллектор выглядел бы так же, как работающий.

    Успешный виток заодно снимает прежнюю ошибку: иначе однажды упавший и
    восстановившийся источник навсегда значился бы в панели остановленным.
    """
    await conn.execute(
        "UPDATE accounts SET last_poll_at = ?, last_error = NULL WHERE id = ?",
        (now_db_time(), account_id),
    )


async def record_account_error(
    conn: aiosqlite.Connection, account_id: int, error: str
) -> None:
    """Причина остановки источника - без обновления отметки живости.

    Отдельный запрос, а не аргумент к mark_account_polled: источник в этот
    момент как раз не работает, и обновлять last_poll_at значило бы показывать
    крашлупящегося бота свежим - «отметился секунду назад, но с ошибкой»
    выглядит как рабочий с помехой, а не как остановленный.
    """
    await conn.execute(
        "UPDATE accounts SET last_error = ? WHERE id = ?", (error, account_id)
    )


async def account_states(conn: aiosqlite.Connection) -> list[dict[str, Any]]:
    """Состояние источников: когда отмечался, чем занят, что сломалось."""
    async with conn.execute(
        """
        SELECT a.id, a.label, a.source, a.username, a.enabled,
               a.last_poll_at, a.last_error,
               (SELECT COUNT(*) FROM chats c WHERE c.account_id = a.id) AS chats,
               -- Берём максимум по chats.last_message_at, а не MAX(messages.sent_at):
               -- у messages нет индекса по account_id, и запрос сваливался в полный
               -- проход - на полумиллионе сообщений это сотня миллисекунд ровно
               -- тогда, когда бот замолчал, то есть когда панель и открывают.
               (SELECT MAX(c.last_message_at) FROM chats c WHERE c.account_id = a.id)
                   AS last_message_at
        FROM accounts a
        ORDER BY a.label
        """
    ) as cursor:
        rows = await cursor.fetchall()
    return [row_to_dict(row) for row in rows]


async def queue_summary(conn: aiosqlite.Connection) -> dict[str, dict[str, int]]:
    """Сводка по очередям: сколько записей в каждом статусе.

    Один запрос на обе таблицы, а не пять счётчиков: сводка тянется на каждое
    обновление страницы статуса.
    """
    result: dict[str, dict[str, int]] = {"outbox": {}, "media": {}}
    async with conn.execute(
        """
        SELECT 'outbox' AS queue, status, COUNT(*) AS count FROM outbox GROUP BY status
        UNION ALL
        SELECT 'media' AS queue, status, COUNT(*) AS count FROM media_files GROUP BY status
        """
    ) as cursor:
        for row in await cursor.fetchall():
            result[row["queue"]][row["status"]] = row["count"]
    return result


async def archive_summary(conn: aiosqlite.Connection) -> dict[str, Any]:
    """Размер архива: сообщения, чаты, вложения на диске."""
    async with conn.execute(
        """
        SELECT (SELECT COUNT(*) FROM messages) AS messages,
               (SELECT COUNT(*) FROM chats) AS chats,
               (SELECT COUNT(*) FROM raw_updates) AS updates,
               (SELECT MAX(sent_at) FROM messages) AS last_message_at,
               (SELECT COALESCE(SUM(file_size), 0) FROM media_files WHERE status = 'done')
                   AS media_bytes
        """
    ) as cursor:
        row = await cursor.fetchone()
    return row_to_dict(row)


async def list_outbox(
    conn: aiosqlite.Connection, status: str | None = None, limit: int = 100
) -> list[dict[str, Any]]:
    """Очередь исходящих с названием чата - в панели нужен не chat_id, а с кем."""
    async with conn.execute(
        """
        -- LEFT JOIN, а не внутренний: запись без чата иначе выпала бы из
        -- списка, оставшись в сводке по статусам, - и починить её из панели
        -- было бы нечем. Сейчас это недостижимо (внешний ключ с CASCADE),
        -- но цена страховки нулевая.
        SELECT o.*, c.title AS chat_title, c.external_chat_id, a.label AS account
        FROM outbox o
        LEFT JOIN chats c ON c.id = o.chat_id
        LEFT JOIN accounts a ON a.id = c.account_id
        WHERE :status IS NULL OR o.status = :status
        ORDER BY o.id DESC
        LIMIT :limit
        """,
        {"status": status, "limit": limit},
    ) as cursor:
        rows = await cursor.fetchall()
    return [row_to_dict(row) for row in rows]


async def retry_outbox(conn: aiosqlite.Connection, outbox_id: int) -> bool:
    """Возврат записи в очередь руками из панели.

    Только из failed: pending и так ждёт очереди, sending держит воркер (его
    вызволяет таймаут аренды), а sent повторять нельзя - это второе сообщение
    человеку, а не повтор доставки.

    Условия на external_message_id недостаточно было бы заменить проверкой
    статуса. Запись может лежать в failed, будучи доставленной: зависший
    воркер отпускает аренду, вторая попытка уходит успешно, а запоздалый
    ответ первого воркера помечает запись failed. Статус врёт, а проставленный
    external_message_id - нет, и именно он отличает «не ушло» от «ушло,
    но мы об этом узнали криво».
    """
    cursor = await conn.execute(
        "UPDATE outbox SET status = 'pending', attempts = 0, next_attempt_at = ?,"
        " last_error = NULL"
        " WHERE id = ? AND status = 'failed' AND external_message_id IS NULL",
        (now_db_time(), outbox_id),
    )
    return cursor.rowcount > 0


async def cancel_outbox(conn: aiosqlite.Connection, outbox_id: int) -> bool:
    """Снятие записи с отправки. Уже отправленное не трогаем - оно у человека."""
    # next_attempt_at объявлен NOT NULL, поэтому не обнуляем его, а отодвигаем
    # смыслом статуса: failed воркер не берёт независимо от срока.
    #
    # Прежнюю ошибку не затираем, а дописываем: причина неудачной отправки
    # больше нигде не хранится, а панель её показывает - обменять «Telegram
    # ответил 403» на «отменено из панели» значит потерять единственный след
    # того, почему запись вообще не ушла.
    cursor = await conn.execute(
        "UPDATE outbox SET status = 'failed',"
        " last_error = CASE"
        "   WHEN last_error IS NULL OR last_error = '' THEN 'отменено из панели'"
        "   ELSE last_error || ' (затем отменено из панели)'"
        " END"
        " WHERE id = ? AND status IN ('pending', 'failed')",
        (outbox_id,),
    )
    return cursor.rowcount > 0


async def list_media(
    conn: aiosqlite.Connection, status: str | None = None, limit: int = 100
) -> list[dict[str, Any]]:
    async with conn.execute(
        """
        SELECT f.*,
               (SELECT c.title FROM messages m JOIN chats c ON c.id = m.chat_id
                 WHERE m.media_file_id = f.id ORDER BY m.id DESC LIMIT 1) AS chat_title,
               (SELECT a.label FROM messages m
                  JOIN chats c ON c.id = m.chat_id
                  JOIN accounts a ON a.id = c.account_id
                 WHERE m.media_file_id = f.id ORDER BY m.id DESC LIMIT 1) AS account
        FROM media_files f
        WHERE :status IS NULL OR f.status = :status
        ORDER BY f.id DESC
        LIMIT :limit
        """,
        {"status": status, "limit": limit},
    ) as cursor:
        rows = await cursor.fetchall()
    return [row_to_dict(row) for row in rows]


async def retry_media(conn: aiosqlite.Connection, media_id: int) -> bool:
    """Повторная попытка выкачки. Из failed - счётчик попыток обнуляется."""
    cursor = await conn.execute(
        "UPDATE media_files SET status = 'pending', attempts = 0, next_attempt_at = ?,"
        " last_error = NULL"
        " WHERE id = ? AND status = 'failed'",
        (now_db_time(), media_id),
    )
    return cursor.rowcount > 0


# --- Ключи интеграций -------------------------------------------------------
#
# Запросы к integration_keys. Значение ключа сюда не попадает никогда - только
# его sha256: всё, что связано с самим секретом (генерация, хеширование,
# сверка), живёт в spool/auth.py, здесь остаётся один SQL.


async def create_integration_key(
    conn: aiosqlite.Connection,
    name: str,
    key_hash: str,
    prefix: str,
    scope: str = "write",
    expires_at: datetime | None = None,
) -> dict[str, Any]:
    """Заводит ключ и возвращает заведённую строку.

    Возвращаем строку целиком, а не id: вызывающему (CLI, а дальше панель)
    нужно показать человеку срок и время выпуска ровно в том виде, в каком их
    проставила база, - иначе на экране окажется время, посчитанное отдельно от
    того, что записано.
    """
    async with conn.execute(
        "INSERT INTO integration_keys (name, key_hash, prefix, scope, expires_at)"
        " VALUES (?, ?, ?, ?, ?)"
        " RETURNING *",
        (name, key_hash, prefix, scope, to_db_time(expires_at)),
    ) as cursor:
        row = await cursor.fetchone()
    return row_to_dict(row)


async def get_live_integration_key(
    conn: aiosqlite.Connection, key_hash: str
) -> dict[str, Any] | None:
    """Действующий ключ по хешу значения. Отозванный и истёкший - как отсутствующий.

    Отзыв и срок - часть условия, а не проверка после выборки: для вызывающего
    такого ключа не должно существовать вовсе. Так отзыв действует сразу, без
    перезапуска сервиса, - в процессе ничего не закешировано.
    """
    async with conn.execute(
        "SELECT * FROM integration_keys"
        " WHERE key_hash = ? AND revoked_at IS NULL"
        "   AND (expires_at IS NULL OR expires_at > ?)",
        (key_hash, now_db_time()),
    ) as cursor:
        row = await cursor.fetchone()
    return row_to_dict(row) if row else None


async def list_integration_keys(conn: aiosqlite.Connection) -> list[dict[str, Any]]:
    """Все ключи, включая отозванные и истёкшие.

    Отозванные не прячем: «ключ такой-то отозван тогда-то» - это ответ на
    вопрос «почему интеграция перестала ходить», а исчезнувшая из списка
    строка такого ответа не даёт.
    """
    async with conn.execute(
        "SELECT * FROM integration_keys ORDER BY id"
    ) as cursor:
        rows = await cursor.fetchall()
    return [row_to_dict(row) for row in rows]


async def count_live_integration_keys(conn: aiosqlite.Connection) -> int:
    """Сколько ключей действует сейчас: не отозваны и не истекли.

    Условие то же, что у get_live_integration_key, - иначе счётчик отвечал бы
    не про те ключи, которые пускают в сервис.
    """
    async with conn.execute(
        "SELECT COUNT(*) FROM integration_keys"
        " WHERE revoked_at IS NULL AND (expires_at IS NULL OR expires_at > ?)",
        (now_db_time(),),
    ) as cursor:
        row = await cursor.fetchone()
    return row[0]


async def revoke_integration_key(conn: aiosqlite.Connection, key_id: int) -> bool:
    """Отзывает ключ. False - такого ключа нет или он уже отозван.

    Условие на revoked_at в WHERE, а не проверка до обновления: повторный отзыв
    не должен переписывать время первого - по нему потом и разбираются, когда
    интеграция замолчала.
    """
    cursor = await conn.execute(
        "UPDATE integration_keys SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL",
        (now_db_time(), key_id),
    )
    return cursor.rowcount > 0


async def mark_integration_key_used(
    conn: aiosqlite.Connection, key_id: int, remote_addr: str | None = None
) -> None:
    """Отмечает использование ключа.

    Звать на каждый запрос нельзя: это запись, а запись в SQLite берёт
    глобальную блокировку, которой ждут коллектор и воркеры. Частоту ограничивает
    вызывающий - см. spool.auth.resolve_scope.
    """
    await conn.execute(
        "UPDATE integration_keys SET last_used_at = ?, last_used_ip = ? WHERE id = ?",
        (now_db_time(), remote_addr, key_id),
    )
