"""REST API: авторизация, трансляция ошибок валидации и отдача вложений.

Тесты синхронные: TestClient сам крутит приложение вместе с lifespan, а тот
проверяет, что база доступна и миграции накачены.

Здесь же живёт сверка маршрутов с перечнем областей: без неё защита разъедется
на первом же новом эндпоинте, и заметят это не сразу.

Сюда же добавлены проверки MCP-инструмента get_media_path: он решает ровно ту
же задачу, что и /media - выдать потребителю файл по записи в БД, - и обязан
так же не выпускать его за каталог медиа. Держать эти проверки рядом
полезнее, чем разносить по файлам.
"""

import asyncio
from pathlib import Path

import pytest
from fastapi import Depends
from fastapi.testclient import TestClient

from spool import auth
from spool.api.app import app, require_token
from spool.config import settings
from spool.db import connect
from spool.mcp.server import get_media_path
from tests.conftest import API_TOKEN, seed_chat

#: Всё, что обязано требовать токен. /health сюда сознательно не входит.
PROTECTED = [
    ("get", "/chats", None),
    ("get", "/chats/1/messages", None),
    ("get", "/search?q=привет", None),
    ("post", "/messages", {"chat_id": 1, "text": "привет"}),
    ("post", "/cursors", {"consumer": "claude", "chat_id": 1}),
]


@pytest.fixture
def chat_id(migrated) -> int:
    async def go() -> int:
        async with connect() as conn:
            return (await seed_chat(conn)).chat_id

    return asyncio.run(go())


@pytest.fixture
def client(chat_id, monkeypatch):
    monkeypatch.setattr(settings, "api_token", API_TOKEN)
    with TestClient(app) as test_client:
        yield test_client


def test_api_refuses_to_start_without_token_on_public_host(migrated, monkeypatch):
    """Главная гарантия из issue #4: пустой токен на не-loopback адресе - это
    открытый наружу архив личной переписки, сервис обязан упасть на старте."""
    monkeypatch.setattr(settings, "api_token", "")
    monkeypatch.setattr(settings, "api_host", "0.0.0.0")

    with pytest.raises(RuntimeError, match="SPOOL_API_TOKEN"), TestClient(app):
        pass


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost", "::1", "[::1]"])
def test_api_starts_without_token_on_loopback(migrated, monkeypatch, host):
    """Зеркальная проверка: на loopback (включая обе формы IPv6) пустой токен
    допустим - снаружи машины до сервиса не достучаться."""
    monkeypatch.setattr(settings, "api_token", "")
    monkeypatch.setattr(settings, "api_host", host)

    with TestClient(app) as test_client:
        assert test_client.get("/health").status_code == 200


def test_api_refuses_to_start_with_non_ascii_token(migrated, monkeypatch):
    """Гарантия из issue #22: токен с кириллицей не передать в HTTP-заголовке,
    сервис с ним молча отвечал бы 401 всем - обязан упасть на старте."""
    monkeypatch.setattr(settings, "api_token", "секрет-9f2c")

    with pytest.raises(RuntimeError, match="SPOOL_API_TOKEN"), TestClient(app):
        pass


def test_api_refuses_a_token_it_cannot_deliver(migrated, monkeypatch):
    """Токен с «é» не даёт стартовать, хотя формально он представим в latin-1.

    Заголовок на проводе - байты latin-1, но клиенты расходятся: http.client и
    requests такое значение отправят, httpx (на нём клиент MCP SDK) откажется
    кодировать не-ASCII заголовок вовсе, а curl из UTF-8-терминала пришлёт два
    байта, которые сервер прочитает как другую строку. Для части потребителей
    остался бы ровно тот симптом, ради которого проверка и писалась, поэтому
    граница - ASCII, а не latin-1.
    """
    monkeypatch.setattr(settings, "api_token", "sécret-9f2c")

    with pytest.raises(RuntimeError, match="не-ASCII"), TestClient(app):
        pass


def test_api_refuses_a_token_with_spaces(migrated, monkeypatch):
    """Пробелы и переводы строк в токене - та же молчаливая поломка.

    Символы ASCII, но в заголовке живут не лучше: клиент либо обрежет их, либо
    откажется отправлять, и токен не совпадёт.
    """
    monkeypatch.setattr(settings, "api_token", "token with space")

    with pytest.raises(RuntimeError, match="пробелы"), TestClient(app):
        pass


def test_cli_api_refuses_non_ascii_token(monkeypatch):
    """Отказ доходит до человека внятным текстом с кодом 1, а не трейсбеком
    uvicorn с кодом 3, - как у команды mcp."""
    from typer.testing import CliRunner

    from spool import cli as cli_module

    monkeypatch.setattr(settings, "api_token", "секрет-9f2c")
    # Проверка обязана сработать раньше запуска сервера, но при её пропаже тест
    # должен упасть, а не повиснуть на вечно слушающем uvicorn - глушим запуск.
    monkeypatch.setattr("uvicorn.run", lambda *args, **kwargs: None)

    result = CliRunner().invoke(cli_module.app, ["api"])

    assert result.exit_code == 1
    assert "SPOOL_API_TOKEN" in result.output
    assert "Traceback" not in result.output


def test_health_needs_no_token(client):
    """Мониторинг не научишь секретам, поэтому /health открыт."""
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "ok"


@pytest.mark.parametrize(("method", "path", "body"), PROTECTED, ids=lambda v: str(v))
def test_protected_endpoints_reject_request_without_token(client, method, path, body):
    response = client.request(method, path, json=body)
    assert response.status_code == 401, f"{path} отдал архив без токена"


@pytest.mark.parametrize(("method", "path", "body"), PROTECTED, ids=lambda v: str(v))
def test_protected_endpoints_reject_wrong_token(client, method, path, body):
    response = client.request(method, path, json=body, headers={"X-Spool-Token": "wrong"})
    assert response.status_code == 401, f"{path} принял чужой токен"


@pytest.mark.parametrize(("method", "path", "body"), PROTECTED, ids=lambda v: str(v))
def test_protected_endpoints_accept_valid_token(client, chat_id, method, path, body):
    if body is not None and "chat_id" in body:
        body = {**body, "chat_id": chat_id}
    path = path.replace("/chats/1/", f"/chats/{chat_id}/")

    response = client.request(method, path, json=body, headers={"X-Spool-Token": API_TOKEN})

    assert response.status_code == 200, f"{path} с верным токеном: {response.text}"


# --- Перечень маршрутов и областей ------------------------------------------
#
# Область проверяется одной зависимостью на весь защищённый роутер, а перечень
# операций лежит в spool.auth. Молча ломаются от этого две вещи: эндпоинт,
# добавленный мимо роутера (он тогда вообще без токена), и эндпоинт, которого
# нет в перечне областей. Оба ловятся здесь: заметить их глазами на ревью -
# вопрос везения.
#
# Сверяемся со схемой OpenAPI, а не с внутренностями роутера: схема - публичный
# перечень всего, что приложение отвечает, и она не меняет формы от версии
# FastAPI к версии.

#: Маршруты схемы, которым токен не нужен. Пока это только /health: мониторинг
#: неудобно учить секретам, а ничего из архива он не отдаёт. Служебные страницы
#: самого FastAPI (/docs, /openapi.json) в схему не входят.
OPEN_OPERATIONS = {("GET", "/health")}


def declared_operations() -> set[tuple[str, str]]:
    """(метод, шаблон пути) всего, что приложение объявляет в схеме, кроме панели.

    Панель исключена намеренно: у неё свой вход по паролю и свои сессии, ключи
    интеграций её не касаются.

    Кеш схемы сбрасывается: маршруты в тестах заводятся на время, а схема
    считается один раз и потом отдаётся из памяти.
    """
    app.openapi_schema = None
    return {
        (method.upper(), path)
        for path, operations in app.openapi()["paths"].items()
        for method in operations
        if not path.startswith("/admin")
    }


def test_every_endpoint_declares_its_scope():
    """Каждый эндпоинт назван в перечне областей - и наоборот.

    Это и есть тот тест, без которого защита разъезжается. Новый эндпоинт,
    добавленный мимо REST_SCOPES, ведёт себя по-разному в зависимости от того,
    что он делает: пишущий тихо работает (в перечне его нет - значит нужна
    область write), а читающий так же тихо перестаёт работать по read-ключу.
    Оба случая обнаруживаются не сразу, поэтому - равенство множеств, которое
    заодно ловит строку, оставшуюся в перечне от удалённого маршрута.
    """
    assert declared_operations() - OPEN_OPERATIONS == set(auth.REST_SCOPES), (
        "маршруты REST и перечень областей в spool.auth разошлись - "
        "допишите эндпоинт в REST_SCOPES (и в PROTECTED в этом файле)"
    )


@pytest.mark.parametrize(("method", "path"), sorted(auth.REST_SCOPES), ids=lambda v: str(v))
def test_every_declared_route_asks_for_a_token(client, chat_id, method, path):
    """Каждая операция из перечня закрыта проверкой токена.

    Перечень областей - это только «что кому можно»; если эндпоинт при этом
    добавлен мимо защищённого роутера, спрашивать про область не у кого.
    """
    url = path.format(chat_id=chat_id, media_id=1)

    assert client.request(method, url, json={}).status_code == 401


@pytest.fixture
def endpoint_added_past_the_table(migrated):
    """Пишущий эндпоинт, добавленный в защищённый роутер мимо перечня областей.

    Ровно та ошибка, ради которой умолчание сделано «нужен write»: человек
    добавил отправку, про области не вспомнил. Заводим его в живом приложении,
    а не выдумываем ответ функции: интересно поведение приложения целиком.
    """
    path = "/broadcasts"

    async def broadcast() -> dict:
        return {"sent": True}

    app.add_api_route(path, broadcast, methods=["POST"], dependencies=[Depends(require_token)])
    try:
        yield path
    finally:
        app.router.routes = [
            route for route in app.router.routes if getattr(route, "path", None) != path
        ]
        # Схема кешируется на приложении: с временным маршрутом внутри она
        # утекла бы в следующие тесты.
        app.openapi_schema = None


def test_endpoint_added_past_the_table_is_closed_for_a_read_key(
    client, endpoint_added_past_the_table
):
    """Забытый эндпоинт закрыт для read-ключа сам, до всякого ревью."""
    value, _ = asyncio.run(auth.issue_key("отчёты", scope=auth.SCOPE_READ))

    response = client.post(endpoint_added_past_the_table, headers={"X-Spool-Token": value})

    assert response.status_code == 403


def test_endpoint_added_past_the_table_is_caught_by_the_check(endpoint_added_past_the_table):
    """И тот же забытый эндпоинт роняет сверку перечня - иначе про него никто
    бы не узнал."""
    assert declared_operations() - OPEN_OPERATIONS - set(auth.REST_SCOPES) == {
        ("POST", endpoint_added_past_the_table)
    }


def test_unknown_route_requires_write():
    """Умолчание перечня - write. Обратное открывало бы забытый эндпоинт всем."""
    assert auth.required_scope_for_route("POST", "/чего-то-нового") == auth.SCOPE_WRITE


def test_send_returns_400_on_too_long_text(client, chat_id):
    """Негодный ввод - 400 с текстом проверки, а не 500 «сломался сервис»."""
    response = client.post(
        "/messages",
        json={"chat_id": chat_id, "text": "я" * 4097},
        headers={"X-Spool-Token": API_TOKEN},
    )

    assert response.status_code == 400
    assert "4096" in response.json()["detail"]


def test_send_returns_400_on_unknown_parse_mode(client, chat_id):
    response = client.post(
        "/messages",
        json={"chat_id": chat_id, "text": "привет", "parse_mode": "LaTeX"},
        headers={"X-Spool-Token": API_TOKEN},
    )

    assert response.status_code == 400


def test_send_is_idempotent_over_http(client, chat_id):
    """Повтор запроса с тем же ключом обязан вернуть ту же запись очереди."""
    body = {"chat_id": chat_id, "text": "привет", "idempotency_key": "http-1"}
    headers = {"X-Spool-Token": API_TOKEN}

    first = client.post("/messages", json=body, headers=headers).json()
    second = client.post("/messages", json=body, headers=headers).json()

    assert first["id"] == second["id"]


# --- Отдача вложений ------------------------------------------------------


@pytest.fixture
def add_media(migrated):
    """Заводит запись media_files и возвращает её id.

    Пишем прямо в таблицу, а не через очередь: тут проверяется поведение
    эндпоинта на произвольном состоянии записи, включая то, которое очередь
    никогда не создаст (испорченный local_path).
    """
    counter = iter(range(1, 1000))

    def add(status: str = "done", local_path: str | None = None, mime_type: str | None = None):
        async def go() -> int:
            async with connect() as conn:
                async with conn.execute(
                    "INSERT INTO media_files"
                    " (source, file_unique_id, file_id, type, mime_type, status, local_path)"
                    " VALUES ('telegram_bot', ?, 'file-1', 'photo', ?, ?, ?) RETURNING id",
                    (f"uniq-{next(counter)}", mime_type, status, local_path),
                ) as cursor:
                    row = await cursor.fetchone()
            return row["id"]

        return asyncio.run(go())

    return add


def put_file(media_directory: Path, relative: str, content: bytes) -> None:
    path = media_directory / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)


def test_media_returns_the_downloaded_file(client, add_media, media_directory):
    content = "содержимое картинки".encode()
    put_file(media_directory, "un/uniq-1.jpg", content)
    media_id = add_media(local_path="un/uniq-1.jpg", mime_type="image/jpeg")

    response = client.get(f"/media/{media_id}", headers={"X-Spool-Token": API_TOKEN})

    assert response.status_code == 200
    assert response.content == content, "отдан не тот файл"
    assert response.headers["content-type"] == "image/jpeg"


@pytest.mark.parametrize(
    ("mime_type", "expected"),
    [
        ("image/jpeg", "image/jpeg"),
        ("IMAGE/JPEG", "image/jpeg"),
        ("text/plain; charset=utf-8", "text/plain"),
        ("application/pdf", "application/pdf"),
        ("audio/ogg", "audio/ogg"),
    ],
)
def test_media_keeps_known_safe_mime_types(
    client, add_media, media_directory, mime_type, expected
):
    """Знакомые пассивные форматы отдаются под своим типом - иначе просмотрщик
    у потребителя не поймёт, что ему прислали."""
    put_file(media_directory, "un/uniq-safe.bin", b"body")
    media_id = add_media(local_path="un/uniq-safe.bin", mime_type=mime_type)

    response = client.get(f"/media/{media_id}", headers={"X-Spool-Token": API_TOKEN})

    assert response.status_code == 200
    # Сравниваем без параметров: к text/* starlette сам дописывает charset.
    served = response.headers["content-type"].split(";")[0].strip()
    assert served == expected


@pytest.mark.parametrize(
    "mime_type",
    [
        "text/html",
        "text/html; charset=utf-8",
        "TEXT/HTML",
        "image/svg+xml",
        "application/xhtml+xml",
        "application/javascript",
    ],
)
def test_media_never_serves_an_executable_mime_type(client, add_media, media_directory, mime_type):
    """mime_type пришёл от того, кто прислал документ в Telegram.

    Отдав его как есть, эндпоинт исполнил бы чужой скрипт в origin API при
    открытии ссылки в браузере. Ошибка молчаливая: ответ выглядит успешным.
    SVG в этом списке не случайно - это XML со скриптами, а не картинка.
    """
    body = b"<script>alert(document.domain)</script>"
    put_file(media_directory, "un/uniq-active.bin", body)
    media_id = add_media(local_path="un/uniq-active.bin", mime_type=mime_type)

    response = client.get(f"/media/{media_id}", headers={"X-Spool-Token": API_TOKEN})

    assert response.status_code == 200
    assert response.content == body, "отдан не тот файл"
    assert response.headers["content-type"] == "application/octet-stream", (
        f"{mime_type} ушёл в Content-Type как есть - браузер исполнит вложение"
    )
    assert response.headers["content-disposition"].startswith("attachment")


@pytest.mark.parametrize("mime_type", ["image/jpeg", "text/html", None])
def test_media_is_always_served_as_an_attachment(client, add_media, media_directory, mime_type):
    """Архив отдаёт файлы для сохранения: браузер обязан скачать, а не открыть."""
    put_file(media_directory, "un/uniq-disposition.bin", b"body")
    media_id = add_media(local_path="un/uniq-disposition.bin", mime_type=mime_type)

    response = client.get(f"/media/{media_id}", headers={"X-Spool-Token": API_TOKEN})

    assert response.headers["content-disposition"] == "attachment"


def test_media_falls_back_to_octet_stream_without_mime_type(client, add_media, media_directory):
    """У photo Telegram mime_type не присылает - эндпоинт всё равно обязан отдать файл."""
    put_file(media_directory, "un/uniq-2.jpg", b"body")
    media_id = add_media(local_path="un/uniq-2.jpg")

    response = client.get(f"/media/{media_id}", headers={"X-Spool-Token": API_TOKEN})

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/octet-stream"


def test_media_requires_a_token(client, add_media, media_directory):
    """Вложения - та же личная переписка, отдавать их без токена нельзя."""
    content = "секретная картинка".encode()
    put_file(media_directory, "un/uniq-3.jpg", content)
    media_id = add_media(local_path="un/uniq-3.jpg")

    assert client.get(f"/media/{media_id}").status_code == 401
    wrong = client.get(f"/media/{media_id}", headers={"X-Spool-Token": "wrong"})
    assert wrong.status_code == 401
    assert content not in wrong.content, "файл утёк вместе с 401"


@pytest.mark.parametrize("status", ["pending", "downloading", "failed", "skipped"])
def test_media_not_downloaded_yet_answers_409(client, add_media, status):
    """409, а не 404: запись есть, но её состояние не позволяет отдать файл.

    404 заставил бы клиента считать id неверным и выбросить ссылку, хотя
    pending - это «подожди», а skipped - осознанное решение.
    """
    media_id = add_media(status=status)

    response = client.get(f"/media/{media_id}", headers={"X-Spool-Token": API_TOKEN})

    assert response.status_code == 409
    assert status in response.json()["detail"]


def test_media_with_unknown_id_answers_404(client):
    response = client.get("/media/999999", headers={"X-Spool-Token": API_TOKEN})

    assert response.status_code == 404


def test_media_missing_on_disk_answers_404_not_500(client, add_media):
    """Файл удалили руками: внятная ошибка вместо трейсбека из FileResponse."""
    media_id = add_media(local_path="un/удалённый.jpg")

    response = client.get(f"/media/{media_id}", headers={"X-Spool-Token": API_TOKEN})

    assert response.status_code == 404, f"вместо 404 пришло {response.status_code}"
    assert "detail" in response.json()


# --- Выход за каталог медиа -----------------------------------------------


@pytest.fixture
def secret_file(tmp_path) -> Path:
    """Файл рядом с каталогом медиа - цель, до которой не должны дотянуться.

    Каталог медиа в тестах - tmp_path/media, так что `..` из него ведёт
    ровно сюда.
    """
    path = tmp_path / "secret"
    path.write_bytes("пароли из соседнего каталога".encode())
    return path


def traversal_paths(secret: Path) -> dict[str, str]:
    return {
        "relative": "../secret",
        "deep": "../../../etc/passwd",
        "absolute": str(secret),
        "middle": "a/../../secret",
    }


@pytest.mark.parametrize("kind", ["relative", "deep", "absolute", "middle"])
def test_media_never_serves_a_file_outside_the_media_directory(
    client, add_media, secret_file, kind
):
    """Проверяется разрешённый путь, а не строка в БД.

    Если сюда когда-нибудь попадёт `../../etc/passwd` - хоть от чужого
    источника, хоть по ошибке миграции, - эндпоинт не должен превращаться в
    чтение произвольных файлов машины. Ошибка тут молчаливая ровно в обратную
    сторону: утечка выглядит как успешный ответ 200.
    """
    local_path = traversal_paths(secret_file)[kind]
    # Цель обхода обязана существовать, иначе тест пустой: 404 означал бы
    # просто «файла нет», а не сработавшую защиту.
    target = (Path(settings.media_dir) / local_path).resolve()
    if not target.exists():
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(secret_file.read_bytes())
    media_id = add_media(local_path=local_path)

    response = client.get(f"/media/{media_id}", headers={"X-Spool-Token": API_TOKEN})

    assert response.status_code == 404, f"{kind}: отдан файл вне каталога медиа"
    assert secret_file.read_bytes() not in response.content, f"{kind}: содержимое утекло"


# --- MCP: get_media_path --------------------------------------------------


async def test_get_media_path_returns_absolute_path(migrated, media_directory):
    """MCP отдаёт абсолютный путь: относительный Claude открыть не сможет."""
    put_file(media_directory, "un/uniq-1.jpg", b"body")

    result = await get_media_path("un/uniq-1.jpg")

    assert Path(result["absolute_path"]).is_absolute()
    assert Path(result["absolute_path"]).read_bytes() == b"body"
    assert result["exists"] is True


async def test_get_media_path_reports_a_deleted_file(migrated, media_directory):
    """exists=False - сигнал, что на архив вложения полагаться уже нельзя."""
    result = await get_media_path("un/пропал.jpg")

    assert result["exists"] is False


@pytest.mark.parametrize("kind", ["relative", "deep", "absolute", "middle"])
async def test_get_media_path_rejects_paths_outside_the_media_directory(
    migrated, secret_file, kind
):
    """Тот же запрет, что и у /media: инструмент не читалка произвольных файлов."""
    with pytest.raises(ValueError):
        await get_media_path(traversal_paths(secret_file)[kind])


def test_non_ascii_token_is_refused_not_crashed(client):
    """Заголовок с не-ASCII символом - 401, а не 500.

    Правило доступа общее у REST и MCP (spool/auth.py), и сравнение секретов
    в нём не имеет права падать: compare_digest для строк требует ASCII, а
    заголовок присылает кто угодно. Пятисотка вместо отказа - и сбой наружу,
    и подсказка постороннему, что проверка сломана.
    """
    response = client.get("/chats", headers={"X-Spool-Token": "café-wrong".encode("latin-1")})

    assert response.status_code == 401


async def test_non_ascii_secret_in_settings_does_not_break_authorization(migrated, monkeypatch):
    """Не-ASCII в самом SPOOL_API_TOKEN не роняет проверку.

    Этот сценарий страшнее заголовка: там падал один запрос постороннего, а
    здесь - каждая проверка, включая проверку верного токена, то есть сервис
    переставал пускать кого бы то ни было. Проверяем сам resolve_scope, а не
    эндпоинт: до эндпоинта такой токен не доедет - HTTP-заголовки не переносят
    кириллицу, и это отдельная проблема настройки (см. задачу про проверку
    токена на старте), но падать сравнение не имеет права.
    """
    from spool.auth import SCOPE_WRITE, resolve_scope

    monkeypatch.setattr(settings, "api_token", "секрет-9f2c")

    assert await resolve_scope("секрет-9f2c") == SCOPE_WRITE
    assert await resolve_scope("другой") is None


def test_cli_api_refuses_unsafe_exposure_without_traceback(monkeypatch):
    """Пустой токен на не-loopback: строка и код 1, а не трейсбек с кодом 3.

    Тот же отказ, что и при непередаваемом токене: обе ситуации означают
    «запускать нельзя», и разное поведение у них выглядело бы случайностью.
    """
    from typer.testing import CliRunner

    from spool import cli as cli_module

    monkeypatch.setattr(settings, "api_token", "")
    monkeypatch.setattr(settings, "api_host", "0.0.0.0")
    monkeypatch.setattr("uvicorn.run", lambda *args, **kwargs: None)

    result = CliRunner().invoke(cli_module.app, ["api"])

    assert result.exit_code == 1
    assert "SPOOL_API_TOKEN" in result.output
    assert "Traceback" not in result.output
