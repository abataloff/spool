"""MCP-сервер: то, чем пользуется Claude Code.

Ходит в ту же БД, что и REST. Каждый потребитель представляется своим именем
(consumer), поэтому непрочитанное у Claude и у автоворкеров не пересекается.
"""

import uuid
from datetime import datetime

from mcp.server.mcpserver import MCPServer

from spool import repository
from spool.db import connect

server = MCPServer("spool")

#: Имя потребителя по умолчанию - под ним ведётся отдельный курсор чтения.
DEFAULT_CONSUMER = "claude"


@server.tool()
async def list_chats(
    unread_only: bool = True, consumer: str = DEFAULT_CONSUMER, limit: int = 50
) -> list[dict]:
    """Список чатов с числом непрочитанных сообщений и последним сообщением.

    Отсюда стоит начинать: показывает, где с прошлого раза что-то появилось.
    """
    async with connect() as conn:
        return await repository.list_chats(conn, consumer, unread_only, limit)


@server.tool()
async def get_messages(
    chat_id: int, after_id: int | None = None, before_id: int | None = None, limit: int = 50
) -> list[dict]:
    """Сообщения чата, новые сверху.

    after_id - только новее указанного id (для дочитывания), before_id - листать в прошлое.
    """
    async with connect() as conn:
        return await repository.get_messages(conn, chat_id, after_id, before_id, limit)


@server.tool()
async def search_messages(
    query: str, chat_id: int | None = None, since: str | None = None, limit: int = 50
) -> list[dict]:
    """Полнотекстовый поиск по всему архиву. since - ISO-дата, ограничивает выдачу снизу."""
    since_dt = datetime.fromisoformat(since) if since else None
    async with connect() as conn:
        return await repository.search_messages(conn, query, chat_id, since_dt, limit)


@server.tool()
async def send_message(
    chat_id: int,
    text: str,
    reply_to_external_id: int | None = None,
    idempotency_key: str | None = None,
    parse_mode: str | None = None,
) -> dict:
    """Ставит сообщение в очередь отправки.

    Возвращается сразу; отправляет outbox-воркер. Повторный вызов с тем же
    idempotency_key не создаст второе сообщение.

    parse_mode - разметка текста: "MarkdownV2", "HTML" или устаревший
    "Markdown". По умолчанию текст уходит как есть, без форматирования.
    MarkdownV2 капризен: в нём обязательно экранировать обратным слэшем все
    символы _ * [ ] ( ) ~ ` > # + - = | { } . ! везде, даже внутри обычного
    текста, иначе Telegram ответит ошибкой разбора и сообщение не уйдёт. Точка
    в конце предложения и дефис - самые частые грабли. Если текст не состоит из
    заранее заэкранированной разметки, надёжнее HTML: в нём экранируются только
    три символа - & < >.

    Текст длиннее 4096 символов Telegram не принимает, поэтому такой вызов
    отклоняется с ошибкой: разбейте текст сами и отправьте частями, каждую со
    своим idempotency_key.
    """
    async with connect() as conn:
        return await repository.enqueue_outbox(
            conn,
            chat_id,
            text,
            idempotency_key or str(uuid.uuid4()),
            reply_to_external_id,
            parse_mode,
        )


@server.tool()
async def mark_read(
    chat_id: int, up_to_message_id: int | None = None, consumer: str = DEFAULT_CONSUMER
) -> dict:
    """Двигает курсор прочитанного. Без up_to_message_id - до конца чата."""
    async with connect() as conn:
        last_seen = await repository.mark_read(conn, consumer, chat_id, up_to_message_id)
    return {"chat_id": chat_id, "last_seen_message_id": last_seen}


def main() -> None:
    server.run()


if __name__ == "__main__":
    main()
