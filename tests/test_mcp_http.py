"""MCP по сети: транспорт поднимается, а без токена никого не пускает.

Проверка идёт против настоящего сервера на локальном порту и настоящего
клиента MCP, а не против внутренностей: сетевой вход интересен ровно тем, как
он ведёт себя с чужим HTTP-запросом.

Здесь же сверяется перечень инструментов с перечнем областей: без этой сверки
защита разъедется на первом же новом инструменте.
"""

import asyncio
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
