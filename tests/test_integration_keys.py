"""Ключи интеграций: выпуск, проверка на обоих входах, отзыв, срок и отметка использования.

Проверка идёт через сами входы - TestClient для REST и настоящий сервер для
MCP, - а не через token_is_valid напрямую: правило доступа общее у обоих, и
интересно именно то, что ключ доезжает до сервиса заголовком и там срабатывает.
"""

import asyncio
import socket
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from spool import auth, repository
from spool import cli as cli_module
from spool.api.app import app
from spool.config import settings
from spool.db import connect, transaction
from spool.mcp.server import build_http_app
from spool.migrate import migrate
from tests.conftest import API_TOKEN, scalar, seed_chat


def issue(name: str = "интеграция", expires_at: datetime | None = None) -> tuple[str, dict]:
    """Синхронная обёртка над выпуском ключа: тесты REST и CLI сами не async."""
    return asyncio.run(auth.issue_key(name, expires_at))


def revoke(key_id: int) -> bool:
    async def _run() -> bool:
        async with connect() as conn:
            async with transaction(conn):
                return await repository.revoke_integration_key(conn, key_id)

    return asyncio.run(_run())


def read_key(key_id: int) -> dict:
    async def _run() -> dict:
        async with connect() as conn:
            rows = await repository.list_integration_keys(conn)
        return next(row for row in rows if row["id"] == key_id)

    return asyncio.run(_run())


@pytest.fixture
def chat_id(migrated) -> int:
    async def _run() -> int:
        async with connect() as conn:
            return (await seed_chat(conn)).chat_id

    return asyncio.run(_run())


@pytest.fixture
def client(chat_id, monkeypatch):
    """REST с заданным SPOOL_API_TOKEN: конфиговый токен никуда не делся."""
    monkeypatch.setattr(settings, "api_token", API_TOKEN)
    with TestClient(app) as test_client:
        yield test_client


def get_chats(client: TestClient, token: str) -> httpx.Response:
    return client.get("/chats", headers={"X-Spool-Token": token})


# --- REST -------------------------------------------------------------------


def test_issued_key_opens_rest(client):
    """Выпущенный ключ пускает в REST наравне с конфиговым токеном."""
    value, _ = issue("Claude Code на ноутбуке")

    assert get_chats(client, value).status_code == 200


def test_config_token_still_works_when_keys_exist(client):
    """SPOOL_API_TOKEN продолжает работать: обновление сервиса не имеет права
    отключить интеграции, которые ещё не переехали на ключи."""
    issue("уже переехавшая интеграция")

    assert get_chats(client, API_TOKEN).status_code == 200


def test_unknown_key_is_rejected(client):
    """Ключ, которого не выпускали, - обычный неверный секрет."""
    value, _ = issue()

    # Значение той же длины и того же алфавита: отказ должен быть про то, что
    # такого ключа нет, а не про форму строки.
    assert get_chats(client, "f" * len(value)).status_code == 401


def test_revoked_key_stops_working_immediately(client):
    """Отозванный ключ перестаёт работать сразу, без перезапуска сервиса.

    Ради этого проверка и ходит в базу на каждом запросе: отзыв нужен ровно
    тогда, когда ждать перезапуска нельзя.
    """
    value, row = issue("утёкший ключ")
    assert get_chats(client, value).status_code == 200

    assert revoke(row["id"]) is True

    # Тот же самый клиент и то же приложение - между запросами ничего не
    # перезапускалось.
    assert get_chats(client, value).status_code == 401


def test_expired_key_is_rejected(client):
    """Ключ со вчерашним сроком не работает, с завтрашним - работает."""
    stale, _ = issue("вчерашний", datetime.now(UTC) - timedelta(days=1))
    fresh, _ = issue("завтрашний", datetime.now(UTC) + timedelta(days=1))

    assert get_chats(client, stale).status_code == 401
    assert get_chats(client, fresh).status_code == 200


def test_revoking_one_key_does_not_touch_others(client):
    """Отзыв точечный: это и есть то, чего не умел общий SPOOL_API_TOKEN."""
    first, first_row = issue("первая интеграция")
    second, _ = issue("вторая интеграция")

    revoke(first_row["id"])

    assert get_chats(client, first).status_code == 401
    assert get_chats(client, second).status_code == 200
    assert get_chats(client, API_TOKEN).status_code == 200


def test_repeated_revoke_keeps_the_first_time(migrated):
    """Повторный отзыв не переписывает время первого: по нему потом и
    разбираются, когда интеграция замолчала."""
    _, row = issue("отзываемая дважды")
    assert revoke(row["id"]) is True
    revoked_at = read_key(row["id"])["revoked_at"]

    assert revoke(row["id"]) is False
    assert read_key(row["id"])["revoked_at"] == revoked_at


# --- Хранение ---------------------------------------------------------------


def test_database_stores_hash_not_value(migrated, database_file):
    """В базе лежит хеш: утёкший дамп не должен давать доступ."""
    value, row = issue("ключ для дампа")

    assert row["key_hash"] == auth.hash_key(value)
    assert row["prefix"] == value[:8]

    # Смотрим не только строку, но и сам файл вместе с WAL: значение не должно
    # всплыть ни в колонке, ни в хвосте журнала.
    dump = b""
    for path in (Path(database_file), Path(database_file + "-wal")):
        if path.exists():
            dump += path.read_bytes()
    assert value.encode() not in dump, "значение ключа осталось в файле базы"
    assert row["key_hash"].encode() in dump


def test_generated_key_is_ascii_hex(migrated):
    """Ключ обязан быть представим в HTTP-заголовке.

    Гарантия из issue #22: не-ASCII заголовок часть клиентов не кодирует вовсе,
    а часть отправляет в другой кодировке. token_hex снимает вопрос на этапе
    генерации - проверяем, что так оно и есть.
    """
    value = auth.generate_key()

    value.encode("ascii")
    assert len(value) == 2 * auth.KEY_RANDOM_BYTES
    assert set(value) <= set("0123456789abcdef")
    assert value.strip() == value


def test_issued_key_has_write_scope_by_default(migrated):
    """Выпущенный ключ получает область write: он выдаётся взамен
    SPOOL_API_TOKEN, а тот умеет всё. Иначе появление проверки области (#28)
    молча урезало бы права уже выданным ключам. (Дефолт самой колонки проверяет
    тест миграции - там строка заводится без scope вовсе.)"""
    _, row = issue("ключ без явной области")

    assert row["scope"] == "write"


# --- Отметка использования --------------------------------------------------


def test_use_is_recorded_but_not_on_every_request(client, monkeypatch):
    """Сотня запросов даёт одну запись в базу, а не сотню.

    Проверка ключа - горячий путь, а запись в SQLite берёт глобальную
    блокировку, которой ждут коллектор и воркеры. Ровно из-за этого у сессий
    панели в своё время убрали last_seen_at.
    """
    value, row = issue("болтливая интеграция")

    writes = []
    original = repository.mark_integration_key_used

    async def counting(conn, key_id, remote_addr=None):
        writes.append((key_id, remote_addr))
        await original(conn, key_id, remote_addr)

    monkeypatch.setattr(repository, "mark_integration_key_used", counting)

    for _ in range(100):
        assert get_chats(client, value).status_code == 200

    assert len(writes) == 1, f"на 100 запросов пришлось записей: {len(writes)}"

    stored = read_key(row["id"])
    assert stored["last_used_at"] is not None
    assert stored["last_used_ip"] == writes[0][1] is not None


def test_use_is_recorded_again_after_the_interval(client, monkeypatch):
    """Через минуту отметка обновляется - иначе «последний раз ходили» замерло бы
    на первом запросе и перестало отвечать на вопрос, жива ли интеграция."""
    value, row = issue("интеграция с паузой")

    writes = []
    original = repository.mark_integration_key_used

    async def counting(conn, key_id, remote_addr=None):
        writes.append(key_id)
        await original(conn, key_id, remote_addr)

    monkeypatch.setattr(repository, "mark_integration_key_used", counting)

    assert get_chats(client, value).status_code == 200
    assert get_chats(client, value).status_code == 200
    assert len(writes) == 1

    # Отматываем не часы теста, а сам счётчик: он ведётся по monotonic, и
    # ждать минуту в тесте незачем.
    auth._use_marked_at[row["id"]] -= auth.USE_MARK_INTERVAL + 1

    assert get_chats(client, value).status_code == 200
    assert len(writes) == 2


def test_rejected_key_is_not_recorded(client):
    """Неверный ключ не должен становиться записью в базу: иначе поток чужих
    попыток превратился бы в поток блокировок записи."""
    value, row = issue("настоящий ключ")
    revoke(row["id"])

    assert get_chats(client, value).status_code == 401
    assert read_key(row["id"])["last_used_at"] is None


# --- Поведение без миграции и без токена -------------------------------------


def test_missing_table_falls_back_to_config_token(client, monkeypatch):
    """Новый код на базе без миграции 005 не отключает работающие интеграции.

    Обещание из #27 - обновление сервиса не имеет права закрыть доступ всем,
    поэтому при отсутствии таблицы проверка уходит на SPOOL_API_TOKEN, а в лог
    попадает, что чинить.
    """
    monkeypatch.setattr(auth, "_missing_table_reported", False)

    async def drop() -> None:
        async with connect() as conn:
            await conn.execute("DROP TABLE integration_keys")

    asyncio.run(drop())

    assert get_chats(client, API_TOKEN).status_code == 200
    assert get_chats(client, "wrong-secret").status_code == 401


def test_key_use_is_recorded_even_without_config_token(chat_id, monkeypatch):
    """При пустом SPOOL_API_TOKEN пускают всех, но пришедший со своим ключом
    всё равно должен отметиться: иначе он растворился бы в анонимном потоке."""
    monkeypatch.setattr(settings, "api_token", "")
    value, row = issue("ключ на loopback")

    with TestClient(app) as test_client:
        assert get_chats(test_client, value).status_code == 200

    assert read_key(row["id"])["last_used_at"] is not None


# --- MCP --------------------------------------------------------------------


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
async def mcp_url(database_file, monkeypatch):
    """MCP по HTTP на свободном порту - тот же приём, что в test_mcp_http."""
    await migrate()
    monkeypatch.setattr(settings, "api_token", API_TOKEN)

    port = free_port()
    config = uvicorn.Config(
        build_http_app("/mcp"), host="127.0.0.1", port=port, log_level="warning"
    )
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.02)
    try:
        yield f"http://127.0.0.1:{port}/mcp"
    finally:
        server.should_exit = True
        await task


async def post_raw(url: str, token: str | None) -> httpx.Response:
    headers = {"Accept": "application/json, text/event-stream"}
    if token is not None:
        headers["X-Spool-Token"] = token
    async with httpx.AsyncClient() as client:
        return await client.post(
            url, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"}, headers=headers
        )


async def test_key_opens_mcp_and_revoke_closes_it(mcp_url):
    """Ключ работает в MCP так же, как в REST, и отзывается так же - на живом
    сервере, без перезапуска."""
    value, row = await auth.issue_key("MCP-интеграция")

    assert (await post_raw(mcp_url, value)).status_code != 401

    async with connect() as conn:
        async with transaction(conn):
            await repository.revoke_integration_key(conn, row["id"])

    assert (await post_raw(mcp_url, value)).status_code == 401
    # Конфиговый токен при этом продолжает пускать.
    assert (await post_raw(mcp_url, API_TOKEN)).status_code != 401


async def test_key_works_for_a_real_mcp_client(mcp_url):
    """Полное рукопожатие настоящим клиентом MCP и вызов инструмента ключом.

    Сырой POST проверяет только заслон авторизации; здесь интересно, что с
    ключом работает вся связка целиком - ровно так к сервису и подключается
    Claude Code.
    """
    from mcp.client.session import ClientSession
    from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client

    value, _ = await auth.issue_key("живой клиент MCP")

    async with create_mcp_http_client(headers={"X-Spool-Token": value}) as http_client:
        async with streamable_http_client(mcp_url, http_client=http_client) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                tools = {tool.name for tool in (await session.list_tools()).tools}
                assert {"list_chats", "send_message"} <= tools
                result = await session.call_tool("list_chats", {"unread_only": False})
                assert not result.is_error


async def test_expired_key_is_rejected_by_mcp(mcp_url):
    value, _ = await auth.issue_key("протухшая", datetime.now(UTC) - timedelta(minutes=1))

    assert (await post_raw(mcp_url, value)).status_code == 401


async def test_mcp_records_the_client_address(mcp_url):
    """Адрес клиента доезжает до отметки: в списке ключей видно не только
    «ходят», но и откуда."""
    value, row = await auth.issue_key("интеграция с адресом")

    assert (await post_raw(mcp_url, value)).status_code != 401

    async with connect() as conn:
        rows = await repository.list_integration_keys(conn)
    stored = next(item for item in rows if item["id"] == row["id"])
    assert stored["last_used_ip"] == "127.0.0.1"


# --- CLI --------------------------------------------------------------------


def test_cli_add_prints_the_value_once_and_stores_only_the_hash(migrated):
    """`spool keys add` печатает значение один раз - в базе остаётся хеш."""
    result = CliRunner().invoke(cli_module.app, ["keys", "add", "воркер отчётов"])

    assert result.exit_code == 0, result.output
    value = next(
        word for word in result.output.split() if len(word) == 64 and word.isalnum()
    )
    stored = read_key(1)
    assert stored["name"] == "воркер отчётов"
    assert stored["key_hash"] == auth.hash_key(value)
    assert value not in str(stored)
    # Человеку надо честно сказать, что второй раз значение не покажут.
    assert "второй раз" in result.output

    # Напечатанное значение действительно работает.
    listing = CliRunner().invoke(cli_module.app, ["keys", "list"])
    assert value[:8] in listing.output
    assert value not in listing.output, "список печатает значение ключа, а не префикс"


def test_cli_add_respects_expiry(migrated):
    result = CliRunner().invoke(
        cli_module.app, ["keys", "add", "временный", "--expires-days", "7"]
    )

    assert result.exit_code == 0, result.output
    expires_at = read_key(1)["expires_at"]
    assert expires_at is not None
    listing = CliRunner().invoke(cli_module.app, ["keys", "list"]).output
    assert "действует до" in listing


def test_cli_add_refuses_non_positive_expiry(migrated):
    """Ноль дней дал бы ключ, истёкший в момент выпуска, - это опечатка."""
    result = CliRunner().invoke(
        cli_module.app, ["keys", "add", "мертворождённый", "--expires-days", "0"]
    )

    assert result.exit_code == 1
    assert "Traceback" not in result.output


def test_cli_revoke_marks_the_key_and_reports_unknown_ids(migrated):
    issue("отзываемая")

    revoked = CliRunner().invoke(cli_module.app, ["keys", "revoke", "1"])
    assert revoked.exit_code == 0, revoked.output
    assert read_key(1)["revoked_at"] is not None

    again = CliRunner().invoke(cli_module.app, ["keys", "revoke", "1"])
    assert again.exit_code == 1
    assert "уже отозван" in again.output

    missing = CliRunner().invoke(cli_module.app, ["keys", "revoke", "404"])
    assert missing.exit_code == 1
    assert "нет" in missing.output
    assert "Traceback" not in missing.output


def test_cli_list_shows_revoked_keys(migrated):
    """Отозванные не прячем: «отозван тогда-то» - и есть ответ на вопрос,
    почему интеграция перестала ходить."""
    issue("отозванная")
    revoke(1)

    listing = CliRunner().invoke(cli_module.app, ["keys", "list"]).output

    assert "отозванная" in listing
    assert "отозван" in listing


def test_cli_list_without_keys_explains_how_to_add(migrated):
    result = CliRunner().invoke(cli_module.app, ["keys", "list"])

    assert result.exit_code == 0, result.output
    assert "spool keys add" in result.output


def test_cli_keys_without_migration_asks_to_migrate(database_file):
    """На базе без миграций - внятный текст и код 1, а не трейсбек `no such table`."""
    result = CliRunner().invoke(cli_module.app, ["keys", "list"])

    assert result.exit_code == 1
    assert "spool migrate" in result.output
    assert "Traceback" not in result.output


async def test_key_rows_survive_a_second_migrate_run(migrated):
    """Повторный накат миграций не трогает уже выпущенные ключи."""
    await auth.issue_key("переживший накат")
    await migrate()

    async with connect() as conn:
        assert await scalar(conn, "SELECT COUNT(*) FROM integration_keys") == 1
