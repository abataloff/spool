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

from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings
from mcp.shared.exceptions import MCPError
from mcp_types import INVALID_REQUEST

from spool import __version__, repository
from spool.auth import (
    DEFAULT_SCOPE,
    SCOPE_READ,
    SCOPE_WRITE,
    TOKEN_HEADER,
    check_network_exposure,
    check_token_is_transferable,
    required_scope_for_tool,
    resolve_scope,
    scope_allows,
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

#: Под каким ключом область запроса кладётся в ASGI-scope. Точка в имени - по
#: соглашению ASGI о чужих ключах: свои имена там принято отделять пространством.
SCOPE_KEY = "spool.scope"

#: Сколько символов имени инструмента доезжает до лога и до текста отказа.
#: Шестидесяти хватает на любое настоящее имя с запасом, а чужую простыню
#: текста в журнал не пустит.
MAX_TOOL_NAME_SHOWN = 60


def _tool_label(name: object) -> str:
    """Имя инструмента в виде, пригодном для лога и текста отказа.

    Имя приезжает из тела JSON-RPC, то есть его пишет вызывающий. Подставленное
    как есть, оно подделывает журнал: перевод строки внутри имени превращается
    в отдельную строку лога, которую потом читают как настоящую запись сервиса.
    Поэтому repr - в нём перевод строки остаётся видимым `\\n`, а не разрывом, -
    и обрезка по длине, чтобы килобайтом чужого текста нельзя было залить лог.

    Не-строку (в params можно положить что угодно) сначала приводим к repr:
    сравнение с перечнем её всё равно не примет, а показать её надо так же
    безопасно, как и строку.
    """
    text = name if isinstance(name, str) else repr(name)
    if len(text) > MAX_TOOL_NAME_SHOWN:
        text = text[:MAX_TOOL_NAME_SHOWN] + "…"
    return repr(text)


# Проверка области - на сервере, а не на HTTP-приложении: она нужна и stdio
# (там просто всегда проходит), и любому будущему транспорту. Регистрация здесь,
# а не в build_http_app, чтобы сетевой вход нельзя было собрать без неё.
# Сам класс объявлен ниже, рядом с проверкой токена; регистрация - в конце
# модуля, когда объявлены и он, и инструменты.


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
async def get_reactions(external_chat_id: str, external_message_id: int) -> dict:
    """Раскладка реакций по посту: какие эмодзи и сколько их сейчас.

    Адресация внешняя - id чата и message_id Telegram (поля external_chat_id и
    external_message_id из get_messages), а не внутренний chat_id: реакция
    приходит и на сообщение, которого в архиве нет, и тогда внутреннего id у
    него просто не существует. Пост без реакций - пустая раскладка, а не ошибка.

    Поле source называет, чем раскладка измерена: snapshot - анонимные
    счётчики канала, actors - сумма по поимённым реакциям группы, null -
    реакций не было вовсе. Числа из разных source между собой не
    сравниваются: это две несопоставимые половины, и у чата, менявшего
    анонимность реакций, счётчик при смене source законно падает.
    """
    async with connect() as conn:
        return await repository.get_reactions(conn, external_chat_id, external_message_id)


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


class ScopeMiddleware:
    """Не даёт ключу с областью read вызывать пишущие инструменты.

    Middleware самого MCP, а не ASGI: имя инструмента лежит в теле JSON-RPC, и
    на уровне ASGI его пришлось бы выковыривать из ещё не прочитанного потока -
    с разбором пакетных запросов и подменой receive. Здесь же оно приходит
    готовым в ctx.params, до валидации и вызова обработчика.

    Проверка одна на все инструменты, и перечень пишущих лежит не здесь, а в
    spool.auth рядом с определением области - тот же перечень, что у REST.
    Инструмента, которого в перечне нет, это касается тоже: ему требуется
    write, так что новый пишущий инструмент закрыт для read-ключей с момента
    появления, а не с момента, когда про него вспомнят.

    Отказ - ошибка JSON-RPC, а не HTTP-код: на этом уровне ответ уже принят
    транспортом, да и отказать надо одному вызову, а не всему запросу, в
    котором их может быть несколько. Кода «нет прав» в JSON-RPC не существует,
    поэтому берём INVALID_REQUEST: запрос корректен по форме, но неприемлем -
    ближайшее по смыслу. Разница с 401 та же, что у REST: секрет верный, менять
    надо не его, а область ключа, - и об этом прямо сказано в тексте.
    """

    async def __call__(self, ctx: ServerRequestContext, call_next: CallNext) -> HandlerResult:
        # Пишут в MCP только инструменты: ресурсов и промптов сервер не
        # объявляет вовсе (это проверяет тест), а остальные методы протокола -
        # рукопожатие, список инструментов, ping - чтение и служебка. Гасить их
        # по незнанию нельзя: read-ключ обязан продолжать работать целиком,
        # включая методы, которые SDK добавит в следующей версии.
        if ctx.method == "tools/call":
            name = (ctx.params or {}).get("name")
            required = required_scope_for_tool(name if isinstance(name, str) else None)
            granted = _granted_scope(ctx.request)
            if not scope_allows(granted, required):
                # Имя - чужой ввод, поэтому и в лог, и в текст отказа оно едет
                # обрезанным и в repr: см. _tool_label.
                label = _tool_label(name)
                log.warning("MCP: отказ, области %s не хватает для %s", granted, label)
                raise MCPError(
                    INVALID_REQUEST,
                    f"Инструмент {label} требует ключа с областью {SCOPE_WRITE}, а ключ "
                    f"выпущен с областью {SCOPE_READ} - это доступ только на чтение.",
                )
        return await call_next(ctx)


def _granted_scope(request) -> str:
    """Область запроса, положенную в ASGI-scope проверкой токена.

    request - HTTP-запрос, которым приехало сообщение, или None у stdio. У
    stdio авторизации нет вовсе (доступ определяется тем, кто запустил
    процесс), поэтому там область полная - иначе локальный Claude Code
    перестал бы отправлять сообщения.

    Область берётся из ASGI-scope того самого запроса, а не из переменной
    контекста: сессия streamable-http живёт дольше одного запроса, и задача,
    которая её обслуживает, унаследовала бы контекст того запроса, который
    сессию открыл. То есть область первого запроса применялась бы ко всем
    последующим - вплоть до чужих, если сессию переиспользуют.

    Отсутствие ключа в scope значит, что запрос пришёл мимо TokenAuthMiddleware.
    Так быть не должно, но исход выбран в сторону меньших прав: read.
    """
    if request is None:
        return DEFAULT_SCOPE
    granted = request.scope.get(SCOPE_KEY)
    if granted is None:
        log.warning(
            "MCP: у запроса нет области доступа - он пришёл мимо проверки токена. "
            "Считаем область %s.", SCOPE_READ,
        )
        return SCOPE_READ
    return granted


class TokenAuthMiddleware:
    """Проверяет X-Spool-Token у каждого HTTP-запроса к MCP и запоминает его область.

    Написан как ASGI-middleware, а не через BaseHTTPMiddleware из Starlette:
    streamable-http отвечает потоком (SSE), а BaseHTTPMiddleware буферизует
    ответ и такой поток ломает.

    Область запроса кладётся в ASGI-scope, откуда её читает ScopeMiddleware:
    так проверка секрета остаётся одна на запрос (второй поход в базу на
    каждый вызов инструмента был бы платой ни за что), а область при этом
    привязана к запросу, а не к сессии.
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

        granted = await resolve_scope(provided, remote_addr)
        if granted is None:
            log.warning("MCP: отказ, неверный или отсутствующий %s", TOKEN_HEADER)
            await _send_unauthorized(send)
            return

        scope[SCOPE_KEY] = granted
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


#: Что транспорт streamable-http принимает в Host и Origin, когда ему не задали
#: своих настроек, - петля во всех написаниях (см. streamable_http_app в
#: mcp.server.lowlevel.server). Повторено здесь, потому что передать «дефолт
#: плюс моё имя» транспорту нечем: он берёт либо свои умолчания, либо целиком
#: наш список. Петлю из него не убираем - по ней ходят с самой машины.
LOOPBACK_ALLOWED_HOSTS = ["127.0.0.1:*", "localhost:*", "[::1]:*"]
LOOPBACK_ALLOWED_ORIGINS = ["http://127.0.0.1:*", "http://localhost:*", "http://[::1]:*"]


def _transport_security() -> TransportSecuritySettings | None:
    """Настройки защиты от DNS-rebinding для streamable-http.

    None означает «оставить транспорту его умолчания» - ровно то, что было до
    появления SPOOL_MCP_ALLOWED_HOSTS. Непустая настройка только расширяет
    список разрешённых имён: сама защита остаётся включённой, и выключить её
    настройкой нельзя - чужой Host по-прежнему получает 421.

    Названное имя разрешается и в Origin: транспорт проверяет оба заголовка, и
    браузерный клиент (тот же MCP Inspector за этим прокси) шлёт Origin со
    своим именем. Разрешив только Host, мы бы чинили половину проверки, а
    вторая отвечала бы 403 «Invalid Origin header» - такой же невнятный отказ,
    ради устранения которого настройка и заведена.
    """
    names = settings.mcp_allowed_host_names
    if not names:
        return None
    origins = list(LOOPBACK_ALLOWED_ORIGINS)
    for name in names:
        origins += [f"http://{name}", f"https://{name}"]
    return TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=LOOPBACK_ALLOWED_HOSTS + names,
        allowed_origins=origins,
    )


def build_http_app(path: str | None = None):
    """Starlette-приложение MCP с проверкой токена поверх.

    Своё приложение, а не server.run(transport="streamable-http"): туда своё
    middleware не вставить, а без проверки токена сетевой вход поднимать нельзя.
    """
    app = server.streamable_http_app(
        streamable_http_path=path or settings.mcp_path,
        transport_security=_transport_security(),
    )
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
        # SPOOL_API_TOKEN выпущенные ключи границей доступа не служат, и
        # сказать об этом надо на старте.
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
        # То же, что у REST (см. команду api в spool/cli.py): log_config=None
        # означает «logging не трогать». Тогда uvicorn не заводит своих
        # обработчиков и не отвязывает свои логгеры от корня - его записи и
        # записи сервиса выходят одним потоком, в одном формате и по одному
        # разу. Без этого строка «MCP слушает http://...» выше и строки
        # uvicorn печатались бы двумя разными обработчиками.
        log_config=None,
        proxy_headers=bool(trusted),
        forwarded_allow_ips=trusted or None,
    )


server.middleware.append(ScopeMiddleware())


def main() -> None:
    # Отметка живости, парная к «MCP слушает http://...» у сетевого входа: по
    # ней в журнале клиента видно, что процесс поднялся и дошёл до транспорта,
    # а не умер на импорте. Уходит в stderr - stdout здесь занят протоколом.
    log.info("MCP слушает stdio")
    server.run()


if __name__ == "__main__":
    main()
