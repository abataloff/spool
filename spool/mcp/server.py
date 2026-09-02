"""MCP-сервер: то, чем пользуется Claude Code.

Ходит в ту же БД, что и REST. Каждый потребитель представляется своим именем
(consumer), поэтому непрочитанное у Claude и у автоворкеров не пересекается.

Два транспорта. stdio - для запуска на той же машине, где живёт Claude Code:
авторизации там нет и не нужно, доступ определяется тем, кто запустил процесс.
streamable-http - для подключения по сети; вот он без токена работать не имеет
права, потому что открытый порт равносилен раздаче архива всем, кто до него
дотянулся.
"""

import asyncio
import logging
import uuid
from datetime import datetime

from mcp.server.mcpserver import MCPServer

from spool import __version__, repository
from spool.auth import (
    TOKEN_HEADER,
    check_network_exposure,
    check_token_is_transferable,
    token_is_valid,
    warn_if_keys_are_ignored,
)
from spool.config import settings
from spool.db import connect
from spool.migrate import ensure_schema

log = logging.getLogger(__name__)

# Версия попадает в serverInfo ответа initialize - по живому сервису видно,
# какой образ крутится, ровно как по version в /health у REST.
server = MCPServer("spool", version=__version__)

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

    У сообщений с вложением заполнены media_status и media_local_path.
    media_status: pending / downloading - ещё качается, failed - не скачался,
    skipped - пропущен намеренно (например стикер), done - файл лежит на диске.
    media_local_path заполнен только при done и относителен каталогу медиа
    (SPOOL_MEDIA_DIR); чтобы открыть файл, получите абсолютный путь через
    get_media_path, а не склеивайте пути сами.
    """
    async with connect() as conn:
        return await repository.get_messages(conn, chat_id, after_id, before_id, limit)


@server.tool()
async def get_media_path(media_local_path: str) -> dict:
    """Абсолютный путь к скачанному вложению по media_local_path из get_messages.

    Файлы лежат на этой же машине, их можно читать напрямую (Read и т.п.).
    Возвращает absolute_path и exists; exists=False значит, что файл удалили
    с диска, - тогда полагаться на архив вложения уже нельзя.
    """
    # Путь склеивается с каталогом медиа и проверяется после разрешения:
    # инструмент не должен превращаться в чтение произвольных файлов, если
    # ему передадут `../../...` вместо значения из get_messages.
    media_root = settings.media_root
    absolute = (media_root / media_local_path).resolve()
    if not absolute.is_relative_to(media_root):
        raise ValueError(
            f"Путь {media_local_path!r} выходит за каталог медиа - "
            "передавайте media_local_path из get_messages как есть"
        )
    return {"absolute_path": str(absolute), "exists": absolute.is_file()}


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


class TokenAuthMiddleware:
    """Проверяет X-Spool-Token у каждого HTTP-запроса к MCP.

    Написан как ASGI-middleware, а не через BaseHTTPMiddleware из Starlette:
    streamable-http отвечает потоком (SSE), а BaseHTTPMiddleware буферизует
    ответ и такой поток ломает.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http":
            # Пропускаем служебные события запуска (lifespan): секрет проверяется
            # у запросов. Сейчас это безопасно, потому что у приложения ровно
            # один маршрут - HTTP-эндпоинт /mcp, websocket-роутов транспорт не
            # заводит. Если он их когда-нибудь заведёт, эту ветку надо
            # пересмотреть первой: иначе авторизацию обойдут подключением по ws.
            await self.app(scope, receive, send)
            return

        provided = None
        header_name = TOKEN_HEADER.lower().encode()
        for name, value in scope.get("headers", []):
            if name == header_name:
                provided = value.decode("latin-1")
                break

        # Адрес клиента - для отметки использования ключа (last_used_ip).
        # В scope он лежит парой (хост, порт) и отсутствует у транспортов без
        # сокета, поэтому разбираем его с оглядкой.
        client = scope.get("client")
        remote_addr = client[0] if client else None

        if not await token_is_valid(provided, remote_addr):
            log.warning("MCP: отказ, неверный или отсутствующий %s", TOKEN_HEADER)
            await _send_unauthorized(send)
            return

        await self.app(scope, receive, send)


async def _send_unauthorized(send) -> None:
    body = f"Неверный или отсутствующий {TOKEN_HEADER}".encode()
    await send({
        "type": "http.response.start",
        "status": 401,
        "headers": [
            (b"content-type", b"text/plain; charset=utf-8"),
            (b"content-length", str(len(body)).encode()),
        ],
    })
    await send({"type": "http.response.body", "body": body})


def build_http_app(path: str | None = None):
    """Starlette-приложение MCP с проверкой токена поверх.

    Своё приложение, а не server.run(transport="streamable-http"): туда своё
    middleware не вставить, а без проверки токена сетевой вход поднимать нельзя.
    """
    app = server.streamable_http_app(streamable_http_path=path or settings.mcp_path)
    app.add_middleware(TokenAuthMiddleware)
    return app


def run_http(host: str | None = None, port: int | None = None, path: str | None = None) -> None:
    import uvicorn

    host = host or settings.mcp_host
    port = port or settings.mcp_port
    path = path or settings.mcp_path

    # То же правило, что у REST: без токена дальше loopback не пускаем.
    check_network_exposure(host, "MCP", "SPOOL_MCP_HOST")
    # Токен, непредставимый в latin-1, не передать заголовком - см. spool/auth.py.
    check_token_is_transferable()

    async def _database_checks() -> None:
        # Полнота миграций - первым делом: без неё проверка ключей ниже пойдёт
        # в таблицу, которой может не быть, а сам сервер начнёт отвечать
        # пятисотками на первом же запросе (#32).
        async with connect() as conn:
            await ensure_schema(conn)
        # Ответ лежит в базе, поэтому отдельным вызовом: при пустом
        # SPOOL_API_TOKEN выпущенные ключи не ограничивают ничего, и сказать об
        # этом надо на старте.
        await warn_if_keys_are_ignored()

    asyncio.run(_database_checks())

    log.info("MCP слушает http://%s:%s%s", host, port, path)
    # То же правило, что у REST (см. команду api в spool/cli.py): по умолчанию
    # uvicorn переписывает адрес клиента из X-Forwarded-For, если соединение
    # пришло с loopback. Здесь этот адрес попадает в last_used_ip ключа, то
    # есть в журнал использования, - и подделывался бы одной строкой заголовка.
    # Доверие включается только явным списком прокси.
    trusted = settings.trusted_proxy_addresses
    uvicorn.run(
        build_http_app(path),
        host=host,
        port=port,
        log_level=settings.log_level.lower(),
        proxy_headers=bool(trusted),
        forwarded_allow_ips=trusted or None,
    )


def main() -> None:
    server.run()


if __name__ == "__main__":
    main()
