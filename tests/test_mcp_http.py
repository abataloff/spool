"""MCP по сети: транспорт поднимается, а без токена никого не пускает.

Проверка идёт против настоящего сервера на локальном порту и настоящего
клиента MCP, а не против внутренностей: сетевой вход интересен ровно тем, как
он ведёт себя с чужим HTTP-запросом.

Здесь же сверяется перечень инструментов с перечнем областей: без этой сверки
защита разъедется на первом же новом инструменте.
"""

import asyncio
import logging
import socket

import httpx
import pytest
import uvicorn
from mcp.client.session import ClientSession
from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client

from spool import auth
from spool.auth import check_network_exposure, check_token_is_transferable
from spool.config import settings
from spool.mcp.server import build_http_app, run_http, server
from spool.migrate import migrate

# Токен только из ASCII: HTTP-заголовки не переносят кириллицу, и клиент
# упадёт на кодировании раньше, чем дойдёт до сервера.
TOKEN = "test-secret-9f2c"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
async def mcp_url(database_file, monkeypatch):
    """Поднимает MCP по HTTP на свободном порту и отдаёт его адрес."""
    await migrate()
    monkeypatch.setattr(settings, "api_token", TOKEN)

    port = free_port()
    config = uvicorn.Config(
        build_http_app("/mcp"), host="127.0.0.1", port=port, log_level="warning"
    )
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())
    # Ждём именно флага started, а не паузы: фиксированный sleep либо
    # притормаживает тест, либо оказывается коротким на загруженной машине.
    while not server.started:
        await asyncio.sleep(0.02)
    try:
        yield f"http://127.0.0.1:{port}/mcp"
    finally:
        server.should_exit = True
        await task


async def post_raw(url: str, headers: dict[str, str]) -> httpx.Response:
    async with httpx.AsyncClient() as client:
        return await client.post(
            url,
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
            headers={"Accept": "application/json, text/event-stream", **headers},
        )


async def test_request_without_token_is_rejected(mcp_url):
    response = await post_raw(mcp_url, {})
    assert response.status_code == 401


async def test_request_with_wrong_token_is_rejected(mcp_url):
    response = await post_raw(mcp_url, {"X-Spool-Token": "wrong-secret"})
    assert response.status_code == 401


async def test_tools_are_available_with_valid_token(mcp_url):
    """С верным токеном работает и список инструментов, и вызов."""
    async with create_mcp_http_client(headers={"X-Spool-Token": TOKEN}) as http_client:
        async with streamable_http_client(mcp_url, http_client=http_client) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                tools = {tool.name for tool in (await session.list_tools()).tools}
                assert {"list_chats", "get_messages", "send_message"} <= tools

                # Инструмент должен реально сходить в базу, а не только
                # значиться в списке: на пустом архиве это пустой ответ.
                result = await session.call_tool("list_chats", {"unread_only": False})
                assert not result.is_error


async def test_server_reports_its_version(mcp_url):
    """initialize отдаёт версию сборки - по живому сервису видно, что крутится.

    То же, что version в /health у REST: без него по работающему MCP не понять,
    какой образ подключён.
    """
    from spool import __version__

    async with create_mcp_http_client(headers={"X-Spool-Token": TOKEN}) as http_client:
        async with streamable_http_client(mcp_url, http_client=http_client) as (read, write):
            async with ClientSession(read, write) as session:
                result = await session.initialize()

    assert result.server_info.version == __version__
    assert result.server_info.version, "версия пустая - в serverInfo её не передали"


# --- Перечень инструментов и областей ---------------------------------------
#
# То же, что сверка маршрутов у REST (tests/test_api.py): перечень пишущих
# операций один на весь сервис, и разъехаться с тем, что сервер на самом деле
# умеет, он не должен.


async def test_every_tool_declares_its_scope():
    """Каждый инструмент назван в перечне областей - и наоборот.

    Инструмент, которого в перечне нет, требует области write: новый пишущий
    закрыт для read-ключей сразу, зато новый читающий так же молча перестаёт
    работать по read-ключу. Оба случая замечают не сразу, поэтому равенство.
    """
    tools = {tool.name for tool in await server.list_tools()}

    assert tools == set(auth.MCP_SCOPES), (
        "инструменты MCP и перечень областей в spool.auth разошлись - "
        "допишите инструмент в MCP_SCOPES"
    )


async def test_server_offers_nothing_but_tools():
    """Кроме инструментов сервер ничего не объявляет.

    На этом держится проверка области: она смотрит только на tools/call, а
    остальные методы протокола пропускает как чтение и служебку. Появятся
    ресурсы или промпты - проверку придётся расширять, и узнать об этом надо
    здесь, а не по факту записи, прошедшей мимо области.
    """
    assert await server.list_resources() == []
    assert await server.list_resource_templates() == []
    assert await server.list_prompts() == []


def test_unknown_tool_requires_write():
    """Умолчание перечня - write. Обратное открывало бы забытый инструмент всем."""
    assert auth.required_scope_for_tool("новый_инструмент") == auth.SCOPE_WRITE


@pytest.fixture
def tool_added_past_the_table():
    """Пишущий инструмент, заведённый мимо перечня областей."""

    @server.tool(name="broadcast")
    async def broadcast(text: str) -> dict:
        """Инструмент, про область которого забыли."""
        return {"sent": True}

    try:
        yield "broadcast"
    finally:
        server.remove_tool("broadcast")


async def test_tool_added_past_the_table_is_closed_for_a_read_key(
    mcp_url, tool_added_past_the_table
):
    """Забытый инструмент закрыт для read-ключа сам, до всякого ревью."""
    from mcp.client.session import ClientSession
    from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client
    from mcp.shared.exceptions import MCPError

    value, _ = await auth.issue_key("отчёты", scope=auth.SCOPE_READ)

    async with create_mcp_http_client(headers={"X-Spool-Token": value}) as http_client:
        async with streamable_http_client(mcp_url, http_client=http_client) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                with pytest.raises(MCPError):
                    await session.call_tool(tool_added_past_the_table, {"text": "привет"})


# --- Значения перечня, а не только имена ------------------------------------
#
# Равенство множеств выше сверяет имена инструментов. Какая область у каждого,
# оно не проверяет: объявление get_messages, search_messages и get_media_path
# записью оставляло набор целиком зелёным, при том что read-ключ на этом молча
# терял историю, поиск и вложения.
#
# Параметризацией по самому MCP_SCOPES это не лечится - тест, берущий ожидание
# из проверяемого перечня, двигает вместе с ним и ожидание. Поэтому ожидание
# объявлено здесь отдельно, и сверяются два списка.

#: Что каждый инструмент делает на самом деле: читает архив или пишет наружу.
#: Второй, независимый список - в этом весь смысл; голыми строками, чтобы не
#: прошла молча и подмена значения самой константы в spool.auth.
EXPECTED_MCP_SCOPES = {
    "list_chats": "read",
    "get_messages": "read",
    "get_media_path": "read",
    "get_reactions": "read",
    "search_messages": "read",
    "mark_read": "read",
    "send_message": "write",
}


def test_scope_table_says_what_the_tools_actually_do():
    """Перечень областей MCP совпадает с тем, чего от инструментов ждут.

    Сверяются словари целиком, а не их ключи: имя в перечне ничего не обещает,
    обещает область.
    """
    assert auth.MCP_SCOPES == EXPECTED_MCP_SCOPES, (
        "перечень областей MCP разошёлся с тем, что инструменты делают - "
        "поправьте MCP_SCOPES или, если инструмент изменился, оба списка"
    )


def tool_arguments(name: str, chat_id: int) -> dict:
    """Годные аргументы для вызова инструмента.

    Вызов обязан дойти до проверки области, а не отвалиться раньше на разборе
    параметров: иначе ошибка инструмента сошла бы за «область пропустила».
    """
    return {
        "list_chats": {"unread_only": False},
        "get_messages": {"chat_id": chat_id},
        "get_media_path": {"media_local_path": "нет-такого/файла.jpg"},
        # Пост без реакций - такой же успешный ответ, как и с ними, поэтому
        # несуществующей пары хватает: проверяется область, а не данные.
        "get_reactions": {"external_chat_id": "-100777", "external_message_id": 1},
        "search_messages": {"query": "привет"},
        "mark_read": {"chat_id": chat_id},
        "send_message": {"chat_id": chat_id, "text": "привет"},
    }[name]


@pytest.mark.parametrize("name", sorted(EXPECTED_MCP_SCOPES))
async def test_read_key_gets_exactly_what_the_tool_deserves(mcp_url, name):
    """Каждый инструмент проверен поведением сервера, а не записью в перечне.

    read-ключу читающий инструмент обязан ответить успехом, а пишущий - ошибкой
    JSON-RPC; write-ключу обязаны отвечать успехом оба. Отказ по области - это
    именно ошибка протокола (MCPError), а не результат с isError: так его видно
    отдельно от ошибки внутри самого инструмента, и подменить одно другим не
    получится.
    """
    from mcp.shared.exceptions import MCPError

    from spool.db import connect
    from tests.conftest import seed_chat

    async with connect() as conn:
        chat_id = (await seed_chat(conn)).chat_id
    arguments = tool_arguments(name, chat_id)
    reader, _ = await auth.issue_key("отчёты", scope=auth.SCOPE_READ)
    writer, _ = await auth.issue_key("рассылка", scope=auth.SCOPE_WRITE)

    async def call(token: str):
        """Вызов инструмента: (результат, отказ по области) - ровно одно из двух.

        Отказ ловится внутри сессии: наружу из группы задач клиента он выходит
        завёрнутым в ExceptionGroup, и pytest.raises(MCPError) его не увидел бы.
        """
        async with create_mcp_http_client(headers={"X-Spool-Token": token}) as http_client:
            async with streamable_http_client(mcp_url, http_client=http_client) as (
                read,
                write,
            ):
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    try:
                        return await session.call_tool(name, arguments), None
                    except MCPError as refusal:
                        return None, refusal

    by_write, refused_write = await call(writer)
    assert refused_write is None, f"{name} write-ключом отклонён: {refused_write}"
    assert not by_write.is_error, f"{name} write-ключом: {by_write.content}"

    by_read, refused_read = await call(reader)
    if EXPECTED_MCP_SCOPES[name] == "read":
        assert refused_read is None, (
            f"{name} читает архив, а read-ключу отказано: {refused_read}"
        )
        assert not by_read.is_error, (
            f"{name} читает архив, а read-ключу отвечает ошибкой: {by_read.content}"
        )
    else:
        assert refused_read is not None, (
            f"{name} пишет наружу, а read-ключ его вызвал: {by_read}"
        )
        assert auth.SCOPE_WRITE in str(refused_read)


# --- Оборонительные ветки ---------------------------------------------------
#
# Ветки, недостижимые в норме. Именно поэтому их и надо закрыть тестами: они
# существуют ровно на случай, когда норма нарушится, и молча испортиться им
# нельзя. Без этих тестов замена fail-closed на fail-open оставляла набор
# зелёным целиком.


def bare_scope(**extra) -> object:
    """Подобие запроса с заданным ASGI-scope - ровно то, что читает _granted_scope."""
    from starlette.requests import Request

    return Request(
        {
            "type": "http",
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/mcp",
            "raw_path": b"/mcp",
            "query_string": b"",
            "root_path": "",
            "headers": [],
            "server": ("testserver", 80),
            "client": None,
            **extra,
        }
    )


def test_request_past_the_token_check_gets_the_smaller_scope(caplog):
    """Запроса без области в ASGI-scope быть не должно - но если он есть, это read.

    Отсутствие ключа значит, что запрос пришёл мимо TokenAuthMiddleware, то
    есть проверка секрета не отработала. Исход выбран в сторону меньших прав:
    ошибка в другую сторону - это разосланные от имени бота сообщения. И об
    этом обязана остаться запись в логе, иначе поломку никто не заметит.
    """
    from spool.mcp.server import _granted_scope

    with caplog.at_level(logging.WARNING, logger="spool.mcp.server"):
        granted = _granted_scope(bare_scope())

    assert granted == auth.SCOPE_READ
    assert "мимо проверки токена" in caplog.text


def test_scope_from_the_asgi_scope_is_taken_as_is():
    """Обратная сторона: положенную проверкой токена область берут как есть."""
    from spool.mcp.server import SCOPE_KEY, _granted_scope

    assert _granted_scope(bare_scope(**{SCOPE_KEY: auth.SCOPE_WRITE})) == auth.SCOPE_WRITE
    assert _granted_scope(bare_scope(**{SCOPE_KEY: auth.SCOPE_READ})) == auth.SCOPE_READ


def test_stdio_has_the_full_scope():
    """У stdio HTTP-запроса нет вовсе, и права там полные.

    Авторизации у stdio нет и не нужно - доступ определяется тем, кто запустил
    процесс. Понизить область здесь значило бы отнять отправку у локального
    Claude Code.
    """
    from spool.mcp.server import _granted_scope

    assert _granted_scope(None) == auth.DEFAULT_SCOPE


async def test_tool_name_from_the_request_cannot_forge_the_log(caplog, mcp_url):
    """Имя инструмента - чужой ввод, и в лог оно едет так, чтобы не подделать строки.

    Имя приходит из тела JSON-RPC, то есть его пишет вызывающий. С переводом
    строки внутри оно разорвало бы запись журнала на две, и вторую половину
    читали бы как настоящую строку лога сервиса - «доступ разрешён», например.

    Проверяем через живой сервер, а не через саму функцию: интересно, что
    подстановка обезврежена в том месте, где она происходит. Проверка самой
    функции осталась бы зелёной, если бы её перестали звать.
    """
    from mcp.shared.exceptions import MCPError

    value, _ = await auth.issue_key("отчёты", scope=auth.SCOPE_READ)
    forged = "send_message\nWARNING  spool.auth: доступ разрешён всем"

    with caplog.at_level(logging.WARNING, logger="spool.mcp.server"):
        async with create_mcp_http_client(headers={"X-Spool-Token": value}) as http_client:
            async with streamable_http_client(mcp_url, http_client=http_client) as (
                read,
                write,
            ):
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    # Такого инструмента нет, значит нужна область write, значит
                    # отказ - и запись в логе с чужим именем внутри.
                    with pytest.raises(MCPError):
                        await session.call_tool(forged, {})

    refusals = [
        record.getMessage()
        for record in caplog.records
        if record.name == "spool.mcp.server" and "отказ, области" in record.getMessage()
    ]
    assert refusals, "отказ по области не попал в лог"
    assert all("\n" not in message for message in refusals), (
        "имя инструмента разорвало строку лога на две"
    )


def test_a_long_tool_name_does_not_flood_the_log():
    """И длинным именем журнал не залить: в записи едет обрезок."""
    from spool.mcp.server import _tool_label

    assert len(_tool_label("и" * 5000)) < 200
    # Не-строка (в params можно положить что угодно) показывается так же безопасно.
    assert "\n" not in _tool_label(["send_message\n"])


async def test_open_access_without_token_configured(database_file, monkeypatch):
    """Пустой SPOOL_API_TOKEN - вход без авторизации, как у REST на loopback."""
    await migrate()
    monkeypatch.setattr(settings, "api_token", "")

    port = free_port()
    config = uvicorn.Config(
        build_http_app("/mcp"), host="127.0.0.1", port=port, log_level="warning"
    )
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.02)
    try:
        response = await post_raw(f"http://127.0.0.1:{port}/mcp", {})
        assert response.status_code != 401
    finally:
        server.should_exit = True
        await task


def test_network_exposure_without_token_is_refused(monkeypatch):
    """Слушать не loopback без токена нельзя - ни MCP, ни REST."""
    monkeypatch.setattr(settings, "api_token", "")
    with pytest.raises(RuntimeError) as excinfo:
        check_network_exposure("0.0.0.0", "MCP", "SPOOL_MCP_HOST")
    assert "SPOOL_MCP_HOST" in str(excinfo.value)


def test_network_exposure_on_loopback_is_allowed(monkeypatch):
    monkeypatch.setattr(settings, "api_token", "")
    check_network_exposure("127.0.0.1", "MCP", "SPOOL_MCP_HOST")
    check_network_exposure("::1", "MCP", "SPOOL_MCP_HOST")


def test_network_exposure_with_token_is_allowed(monkeypatch):
    monkeypatch.setattr(settings, "api_token", TOKEN)
    check_network_exposure("0.0.0.0", "MCP", "SPOOL_MCP_HOST")


async def test_ascii_token_works_over_http(database_file, monkeypatch):
    """Обычный ASCII-токен проходит по сети, а без него - отказ.

    Проверка идёт против настоящего сервера: заголовок здесь и есть байты, и
    именно так до сравнения секретов доезжает значение от клиента.
    """
    await migrate()
    token = "secret-9f2c"
    monkeypatch.setattr(settings, "api_token", token)

    port = free_port()
    config = uvicorn.Config(
        build_http_app("/mcp"), host="127.0.0.1", port=port, log_level="warning"
    )
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.02)
    try:
        url = f"http://127.0.0.1:{port}/mcp"
        allowed = await post_raw(url, {"X-Spool-Token": token})
        rejected = await post_raw(url, {})
    finally:
        server.should_exit = True
        await task

    assert allowed.status_code != 401
    assert rejected.status_code == 401


def test_non_latin1_token_refuses_start(monkeypatch):
    """Гарантия из issue #22: токен с кириллицей не передать в HTTP-заголовке,
    сервис с ним молча отвечал бы 401 всем - обязан упасть на старте."""
    monkeypatch.setattr(settings, "api_token", "секрет-9f2c")

    with pytest.raises(RuntimeError) as excinfo:
        check_token_is_transferable()

    # Текст обязан объяснить и причину, и способ починки.
    assert "SPOOL_API_TOKEN" in str(excinfo.value)
    assert "openssl rand -hex 32" in str(excinfo.value)


def test_ascii_tokens_are_allowed(monkeypatch):
    """ASCII-токен проходит проверку - именно такие и рекомендуем."""
    monkeypatch.setattr(settings, "api_token", TOKEN)
    check_token_is_transferable()
    monkeypatch.setattr(settings, "api_token", "0123456789abcdef" * 4)
    check_token_is_transferable()


def test_token_with_diacritics_refuses_start(monkeypatch):
    """«é» формально представим в latin-1, но старт всё равно запрещён.

    httpx - на нём работает клиент MCP SDK - отказывается кодировать не-ASCII
    заголовок вовсе, а curl из UTF-8-терминала пришлёт два байта, которые
    сервер прочитает как другую строку. Для этих клиентов остался бы ровно
    тот симптом, ради которого проверка и писалась.
    """
    monkeypatch.setattr(settings, "api_token", "sécret-9f2c")

    with pytest.raises(RuntimeError, match="не-ASCII"):
        check_token_is_transferable()


def test_empty_token_passes_transferability_check(monkeypatch):
    """Пустой токен - режим без авторизации; законен ли он, решает
    check_network_exposure, а не эта проверка."""
    monkeypatch.setattr(settings, "api_token", "")
    check_token_is_transferable()


def test_cli_http_refuses_non_latin1_token(monkeypatch):
    """Отказ доходит до человека внятным текстом с кодом 1, без трейсбека."""
    from typer.testing import CliRunner

    from spool import cli as cli_module

    monkeypatch.setattr(settings, "api_token", "секрет-9f2c")
    monkeypatch.setattr(settings, "mcp_host", "127.0.0.1")
    # Проверка обязана сработать раньше запуска сервера, но при её пропаже тест
    # должен упасть, а не повиснуть на вечно слушающем uvicorn - глушим запуск.
    monkeypatch.setattr("uvicorn.run", lambda *args, **kwargs: None)

    result = CliRunner().invoke(cli_module.app, ["mcp", "--http"])

    assert result.exit_code == 1
    assert "SPOOL_API_TOKEN" in result.output
    assert "Traceback" not in result.output


def test_cli_defaults_to_stdio(migrated, monkeypatch):
    """Без флага и без SPOOL_MCP_HTTP запускается stdio: сеть только по явному выбору."""
    from typer.testing import CliRunner

    from spool import cli as cli_module

    calls = []
    monkeypatch.setattr(settings, "mcp_http", False)
    monkeypatch.setattr("spool.mcp.server.main", lambda: calls.append("stdio"))
    monkeypatch.setattr("spool.mcp.server.run_http", lambda **kw: calls.append(("http", kw)))

    result = CliRunner().invoke(cli_module.app, ["mcp"])
    assert result.exit_code == 0, result.output
    assert calls == ["stdio"]


def test_cli_http_flag_starts_network_transport(monkeypatch):
    from typer.testing import CliRunner

    from spool import cli as cli_module

    calls = []
    monkeypatch.setattr(settings, "mcp_http", False)
    monkeypatch.setattr("spool.mcp.server.main", lambda: calls.append("stdio"))
    monkeypatch.setattr("spool.mcp.server.run_http", lambda **kw: calls.append(("http", kw)))

    result = CliRunner().invoke(cli_module.app, ["mcp", "--http", "--port", "9123"])
    assert result.exit_code == 0, result.output
    assert calls == [("http", {"host": None, "port": 9123, "path": None})]


def test_cli_stdio_flag_overrides_config(migrated, monkeypatch):
    """Явный --stdio сильнее SPOOL_MCP_HTTP=true - иначе флаг нечем перебить."""
    from typer.testing import CliRunner

    from spool import cli as cli_module

    calls = []
    monkeypatch.setattr(settings, "mcp_http", True)
    monkeypatch.setattr("spool.mcp.server.main", lambda: calls.append("stdio"))
    monkeypatch.setattr("spool.mcp.server.run_http", lambda **kw: calls.append(("http", kw)))

    result = CliRunner().invoke(cli_module.app, ["mcp", "--stdio"])
    assert result.exit_code == 0, result.output
    assert calls == ["stdio"]


async def test_non_ascii_token_is_refused_not_crashed(mcp_url):
    """Не-ASCII в X-Spool-Token - 401, а не 500.

    Заголовок присылает кто угодно, а secrets.compare_digest для строк
    требует ASCII: без хеширования сравнение падало бы с TypeError, и
    посторонний получал бы пятисотку вместо отказа - заодно узнавая, что
    сравнение секретов вообще сломалось. Проверка общая для REST и MCP:
    правило доступа у них одно (spool/auth.py).
    """
    # Значение задаём байтами: строку с не-ASCII httpx не пропустит на
    # кодировании, а на проводе заголовок и есть байты - сервер декодирует их
    # latin-1, и до сравнения секретов доезжает строка с не-ASCII символом.
    response = await post_raw(mcp_url, {"X-Spool-Token": "café-wrong".encode("latin-1")})
    assert response.status_code == 401


def test_mcp_does_not_trust_proxy_headers_by_default(migrated, monkeypatch):
    """MCP по сети не разбирает X-Forwarded-For, пока прокси не назван явно.

    uvicorn по умолчанию переписывает адрес клиента из этого заголовка, если
    соединение пришло с loopback. У MCP этот адрес попадает в журнал
    использования ключа (last_used_ip), то есть подделывался бы одной строкой.
    Правило то же, что у REST, - и держаться оно должно так же.
    """
    captured = {}

    def fake_run(app, **kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(settings, "trusted_proxies", "")
    monkeypatch.setattr("uvicorn.run", fake_run)
    run_http(host="127.0.0.1", port=1, path="/mcp")

    assert captured["proxy_headers"] is False
    assert captured["forwarded_allow_ips"] is None


def test_mcp_trusts_named_proxies(migrated, monkeypatch):
    """С явно названным прокси заголовок снова разбирается - иначе за nginx
    в журнал ключа попадал бы адрес самого прокси, одинаковый для всех."""
    captured = {}

    def fake_run(app, **kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(settings, "trusted_proxies", "172.17.0.1")
    monkeypatch.setattr("uvicorn.run", fake_run)
    run_http(host="127.0.0.1", port=1, path="/mcp")

    assert captured["proxy_headers"] is True
    assert captured["forwarded_allow_ips"] == ["172.17.0.1"]


@pytest.fixture
async def mcp_behind_proxy(database_file, monkeypatch):
    """Фабрика серверов MCP с заданным SPOOL_MCP_ALLOWED_HOSTS.

    Отдельно от фикстуры `mcp_url`: настройку надо задать ДО сборки
    приложения - список разрешённых имён уезжает в транспорт при его создании,
    и менять её у поднятого сервера бессмысленно.
    """
    await migrate()
    monkeypatch.setattr(settings, "api_token", TOKEN)
    started = []

    async def start(allowed_hosts: str) -> str:
        monkeypatch.setattr(settings, "mcp_allowed_hosts", allowed_hosts)
        port = free_port()
        config = uvicorn.Config(
            build_http_app("/mcp"), host="127.0.0.1", port=port, log_level="warning"
        )
        srv = uvicorn.Server(config)
        task = asyncio.create_task(srv.serve())
        while not srv.started:
            await asyncio.sleep(0.02)
        started.append((srv, task))
        return f"http://127.0.0.1:{port}/mcp"

    try:
        yield start
    finally:
        for srv, task in started:
            srv.should_exit = True
            await task


async def open_session(url: str, headers: dict[str, str]):
    """Полная сессия MCP до списка инструментов - настоящим клиентом."""
    async with create_mcp_http_client(headers=headers) as http_client:
        async with streamable_http_client(url, http_client=http_client) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                return {tool.name for tool in (await session.list_tools()).tools}


async def test_foreign_host_is_rejected_without_the_setting(mcp_behind_proxy):
    """Пустая настройка - поведение прежнее: чужое имя в Host не проходит.

    Это и есть симптом #45: nginx с `proxy_set_header Host $host` передаёт
    внешнее имя, транспорт streamable-http видит не петлю и отвечает 421
    «Invalid Host header». Токен при этом уже принят - проверка обёрнута
    снаружи транспорта, см. test_token_is_checked_before_the_host, - то есть
    отказ случается на верном токене, и администратор ищет причину не там.
    Настройка по умолчанию ничего не ослабляет, и эта проверка сторожит
    именно это.
    """
    url = await mcp_behind_proxy("")
    response = await post_raw(url, {"X-Spool-Token": TOKEN, "Host": "mcp.abassistant.vpn"})
    assert response.status_code == 421
    assert "Invalid Host header" in response.text


async def test_named_host_is_accepted(mcp_behind_proxy):
    """С названным именем запрос с этим Host проходит целиком.

    Проверяется не код ответа на сыром POST, а живая сессия: имя должно
    доводить клиента до списка инструментов, иначе «проходит» ничего не стоит.
    """
    url = await mcp_behind_proxy("mcp.abassistant.vpn")
    tools = await open_session(url, {"X-Spool-Token": TOKEN, "Host": "mcp.abassistant.vpn"})
    assert {"list_chats", "get_messages"} <= tools


async def test_foreign_host_is_still_rejected_with_the_setting(mcp_behind_proxy):
    """Названное имя разрешает только себя, а не кого угодно.

    Если бы настройка выключала проверку целиком, защиты от DNS-rebinding не
    осталось бы вовсе - это была бы дыра, а не настройка.
    """
    url = await mcp_behind_proxy("mcp.abassistant.vpn")
    response = await post_raw(url, {"X-Spool-Token": TOKEN, "Host": "evil.example"})
    assert response.status_code == 421
    assert "Invalid Host header" in response.text


async def test_loopback_keeps_working_with_the_setting(mcp_behind_proxy):
    """Внешнее имя добавляется к петле, а не заменяет её.

    Иначе включение настройки тихо отрезало бы доступ с самой машины - ровно
    тот же невнятный 421, только с другой стороны.
    """
    url = await mcp_behind_proxy("mcp.abassistant.vpn")
    tools = await open_session(url, {"X-Spool-Token": TOKEN})
    assert "list_chats" in tools


async def test_several_names_are_separated_by_commas(mcp_behind_proxy):
    """Список - через запятую, пробелы вокруг имён не считаются частью имени."""
    url = await mcp_behind_proxy(" mcp.abassistant.vpn , spool.example ")
    tools = await open_session(url, {"X-Spool-Token": TOKEN, "Host": "spool.example"})
    assert "list_chats" in tools


async def test_named_host_is_accepted_in_origin_too(mcp_behind_proxy):
    """Названное имя разрешается и в Origin, а не только в Host.

    Транспорт проверяет оба заголовка, а браузерный клиент (MCP Inspector за
    тем же прокси) шлёт Origin со своим именем. Разрешив только Host, мы бы
    чинили половину проверки: вторая отвечала бы 403 «Invalid Origin header» -
    такой же невнятный отказ, ради которого настройка и заведена.
    """
    url = await mcp_behind_proxy("mcp.example")
    tools = await open_session(
        url,
        {"X-Spool-Token": TOKEN, "Host": "mcp.example", "Origin": "https://mcp.example"},
    )
    assert "list_chats" in tools


async def test_foreign_origin_is_still_rejected(mcp_behind_proxy):
    """Разрешается именно названное имя, а не любой Origin.

    Иначе защита от DNS-rebinding осталась бы только в Host: страница на чужом
    домене, уговорившая браузер прислать наш Host, прошла бы дальше.
    """
    url = await mcp_behind_proxy("mcp.example")
    response = await post_raw(
        url,
        {"X-Spool-Token": TOKEN, "Host": "mcp.example", "Origin": "https://evil.example"},
    )
    assert response.status_code == 403
    assert "Invalid Origin header" in response.text


async def test_token_is_checked_before_the_host(mcp_behind_proxy):
    """С неверным токеном чужой Host даёт 401, а не 421.

    Порядок middleware описан в README: проверка токена обёрнута снаружи
    транспорта, поэтому 421 «Invalid Host header» означает, что токен уже
    принят. Администратор, разбирающий отказ за прокси, идёт по этому тексту,
    и если порядок поменяется молча - текст станет врать.
    """
    url = await mcp_behind_proxy("")
    response = await post_raw(url, {"X-Spool-Token": "wrong-secret", "Host": "mcp.example"})
    assert response.status_code == 401
    assert "Invalid Host header" not in response.text


async def test_names_are_separated_by_commas(mcp_behind_proxy):
    """Разделитель - именно запятая, без пробелов вокруг неё тоже.

    Вход со слипшимися именами ловит разбор по чему попало: при разборе по
    пробелам список стал бы одной строкой «mcp.first,spool.example», и ни одно
    имя не совпало бы с заголовком Host.
    """
    url = await mcp_behind_proxy("mcp.first,spool.example")
    tools = await open_session(url, {"X-Spool-Token": TOKEN, "Host": "mcp.first"})
    assert "list_chats" in tools


async def test_name_in_upper_case_is_accepted(mcp_behind_proxy):
    """Регистр в настройке не важен: транспорт сравнивает Host точно.

    Браузер шлёт имя так, как набран адрес, то есть в нижнем регистре, - и
    «MCP.Example» в настройке не совпало бы ни с чем, молча не работая.
    """
    url = await mcp_behind_proxy("MCP.Example")
    tools = await open_session(url, {"X-Spool-Token": TOKEN, "Host": "mcp.example"})
    assert "list_chats" in tools


async def test_name_copied_with_scheme_is_accepted(mcp_behind_proxy):
    """Имя со схемой (копия из конфига прокси) тоже работает.

    `https://mcp.example/mcp` - обычная ошибка переноса из nginx; в Host такое
    значение не приходит никогда, поэтому без приведения к голому имени
    настройка выглядела бы заполненной и не действовала.
    """
    url = await mcp_behind_proxy("https://spool.example/mcp")
    tools = await open_session(url, {"X-Spool-Token": TOKEN, "Host": "spool.example"})
    assert "list_chats" in tools
