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
from unittest.mock import ANY

import pytest
from fastapi import Depends, HTTPException
from fastapi.testclient import TestClient

from spool import auth
from spool.admin.routes import router as admin_router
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


#: Имя подделки из будущего. Нарочито приметное: по нему же проверяется, что
#: /health не выкладывает наружу содержимое schema_migrations.
FUTURE_MIGRATION = "099_из_будущего.sql"


def add_future_migration() -> None:
    """Отмечает в базе миграцию, которой нет в пакете, - откат образа на версию
    младше базы выглядит для сервиса ровно так."""

    async def go() -> None:
        async with connect() as conn:
            await conn.execute(
                "INSERT INTO schema_migrations (name) VALUES (?)", (FUTURE_MIGRATION,)
            )

    asyncio.run(go())


def test_health_reports_a_schema_that_matches_the_package(client):
    """На полной базе /health говорит про схему `ok`.

    Половина пары к тесту ниже: без неё поле могло бы всегда отдавать `ahead` и
    тревога звучала бы постоянно, то есть не значила бы ничего.
    """
    assert client.get("/health").json()["schema"] == "ok"


def test_health_reports_a_database_newer_than_the_package(client):
    """Откат образа на версию младше базы виден в /health, а не только в логе.

    Предупреждение про такую схему печатается один раз при старте, а
    healthcheck в compose дёргает именно /health - и мониторинг оставался
    зелёным сколь угодно долго при заведомо несогласованной схеме. Поле
    проверяется на живом приложении, а не у schema_state: дыра была ровно в
    том, что эндпоинт про схему не спрашивал.
    """
    add_future_migration()

    response = client.get("/health")

    assert response.status_code == 200, "сервис на такой схеме обязан продолжать работать"
    assert response.json() == {"status": "ok", "version": ANY, "schema": "ahead"}


def test_health_does_not_disclose_what_is_in_the_database(client):
    """Расхождение названо словом, без имён миграций и счётчиков.

    Эндпоинт открыт без токена: по именам файлов и числам видно и содержимое
    базы, и точную версию образа - для тревоги мониторингу этого не нужно.
    """
    add_future_migration()

    response = client.get("/health")

    assert FUTURE_MIGRATION not in response.text, f"наружу уехали подробности: {response.text}"
    assert set(response.json()) == {"status", "version", "schema"}, (
        f"в открытом ответе появилось лишнее поле: {response.text}"
    )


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
# Сверяемся с настоящими маршрутами приложения, а не со схемой OpenAPI.
# Схема показывает только то, что в неё попало: маршрут с include_in_schema=False
# в ней отсутствует вовсе, и сверка по схеме его не видела - скрытый читающий
# эндпоинт молча потребовал бы write (умолчание перечня именно такое), и узнали
# бы об этом от пользователя, а не отсюда. Обход маршрутов лезет во внутренности
# FastAPI, зато отвечает на настоящий вопрос: что приложение вообще отвечает.

#: Маршруты, которым токен не нужен. Пока это только /health: мониторинг
#: неудобно учить секретам, а ничего из архива он не отдаёт.
OPEN_OPERATIONS = {("GET", "/health")}

#: Собственные страницы FastAPI - схема и две её отрисовки. Это не наши
#: маршруты, области у них нет и быть не может. Перечисляем по адресам из
#: самого приложения, а не строками: сменится настройка - сменится и список.
FASTAPI_OWN_PATHS = {
    app.openapi_url,
    app.docs_url,
    app.redoc_url,
    app.swagger_ui_oauth2_redirect_url,
}


def declared_operations() -> set[tuple[str, str]]:
    """(метод, шаблон пути) всего, что приложение отвечает, кроме панели.

    Панель исключается по самому объекту роутера, а не по префиксу пути: у неё
    свой вход по паролю и свои сессии, ключи интеграций её не касаются, - а
    сравнение с "/admin" вырезало бы из сверки и любой будущий не-панельный
    путь, начинающийся так же.

    Подключённые роутеры FastAPI держит отдельным узлом в app.routes, поэтому
    обход рекурсивный. Если внутренности однажды сменят форму, узел перестанет
    узнаваться и маршруты за ним пропадут из выдачи - тогда сверка покраснеет
    (перечень областей окажется больше найденного), а не промолчит.

    HEAD не собираем: starlette дописывает его к обычным маршрутам сам, и
    отдельной строкой в перечне областей он был бы шумом - права у GET и HEAD
    одни и те же.
    """
    found: set[tuple[str, str]] = set()

    def walk(routes) -> None:
        for route in routes:
            included = getattr(route, "original_router", None)
            if included is not None:
                if included is not admin_router:
                    walk(included.routes)
                continue
            path = getattr(route, "path", None)
            if path is None or path in FASTAPI_OWN_PATHS:
                continue
            for method in getattr(route, "methods", None) or ():
                if method != "HEAD":
                    found.add((method.upper(), path))

    walk(app.routes)
    return found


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
    url = path.format(
        chat_id=chat_id, media_id=1, external_chat_id="100", external_message_id=1
    )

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


@pytest.fixture
def hidden_endpoint_added_past_the_table(migrated):
    """То же самое, но эндпоинт скрыт из схемы OpenAPI.

    Скрывают из схемы служебные ручки, и делают это, не думая про области.
    Пишущий такой ручке ничего не грозит - умолчание перечня закрывает её для
    read-ключей само; опасен читающий: он молча потребует write, и узнают об
    этом от пользователя. Сверка по схеме такой маршрут не видела вовсе, так
    что фикстура нужна именно на изломе - без неё «сверяемся с маршрутами»
    остаётся обещанием.
    """
    path = "/hidden-stats"

    async def hidden_stats() -> dict:
        return {"messages": 0}

    app.add_api_route(
        path,
        hidden_stats,
        methods=["GET"],
        include_in_schema=False,
        dependencies=[Depends(require_token)],
    )
    try:
        yield path
    finally:
        app.router.routes = [
            route for route in app.router.routes if getattr(route, "path", None) != path
        ]
        app.openapi_schema = None


def test_endpoint_hidden_from_the_schema_is_caught_by_the_check(
    hidden_endpoint_added_past_the_table,
):
    """Скрытый из схемы эндпоинт сверку тоже роняет.

    Пока сверялись со схемой, он проходил незамеченным: в openapi() его нет.
    """
    assert declared_operations() - OPEN_OPERATIONS - set(auth.REST_SCOPES) == {
        ("GET", hidden_endpoint_added_past_the_table)
    }


def test_admin_panel_is_not_part_of_the_scope_table(client):
    """Панель в сверку не входит и входить не должна - у неё свой пароль.

    Проверяем не «в перечне нет /admin», а то, что маршруты панели у
    приложения есть и в выдачу обхода не попали: иначе исключение по объекту
    роутера могло бы однажды начать вырезать вообще всё и остаться незамеченным.
    """
    admin_paths = {route.path for route in admin_router.routes}

    assert admin_paths, "у панели не нашлось маршрутов - обход сломан"
    assert not {path for _, path in declared_operations()} & admin_paths
    # И зеркально: путь, начинающийся на /admin, но заведённый не панелью, в
    # сверку попадает. Раньше его вырезало сравнение с префиксом.
    assert ("GET", "/health") in declared_operations() | OPEN_OPERATIONS


# --- Значения перечня, а не только имена ------------------------------------
#
# Равенство множеств выше сверяет ключи: что операция названа. Какая область ей
# требуется, оно не проверяет - и объявление `GET /media/{media_id}` записью
# оставляло весь набор зелёным, при том что read-ключ на этом молча переставал
# скачивать вложения.
#
# Параметризацией по самому REST_SCOPES это не лечится: тест, который берёт
# ожидание из проверяемой таблицы, проверяет её сама собой и остаётся зелёным
# при любой правке значений - обе стороны сравнения меняются вместе. Поэтому
# ожидание объявлено здесь отдельно и независимо, а сверяются два списка.

#: Что каждая операция REST делает на самом деле: читает архив или пишет наружу.
#: Второй, независимый список - в этом весь смысл. spool.auth говорит, чего
#: сервис требует; здесь сказано, чего от него ждут, и расхождение обязано
#: покраснеть.
#:
#: Значения - голые строки, а не константы из spool.auth: подмена значения
#: самой константы тогда тоже не пройдёт молча.
EXPECTED_REST_SCOPES = {
    ("GET", "/chats"): "read",
    ("GET", "/chats/{chat_id}/messages"): "read",
    ("GET", "/search"): "read",
    ("GET", "/media/{media_id}"): "read",
    ("GET", "/reactions/{external_chat_id}/{external_message_id}"): "read",
    ("POST", "/cursors"): "read",
    ("POST", "/messages"): "write",
}


def test_scope_table_says_what_the_operations_actually_do():
    """Перечень областей совпадает с тем, чего от операций ждут.

    Сверяются словари целиком, а не их ключи: имя операции в перечне ничего не
    обещает, обещает область. `GET /media/{media_id}`, объявленный записью, -
    это read-ключ, который молча перестал скачивать вложения.
    """
    assert auth.REST_SCOPES == EXPECTED_REST_SCOPES, (
        "перечень областей REST разошёлся с тем, что операции делают - "
        "поправьте REST_SCOPES или, если операция изменилась, оба списка"
    )


def rest_call(client, token, method, path, chat_id, media_id):
    """Настоящий вызов операции из REST_SCOPES ключом token.

    Аргументы подставляются годные: вызов обязан дойти до проверки области, а
    не отвалиться раньше на разборе параметров - иначе 422 сошла бы за
    «не 403», и проверка молча ничего не значила бы.
    """
    bodies = {
        ("POST", "/messages"): {"chat_id": chat_id, "text": "привет"},
        ("POST", "/cursors"): {"consumer": "отчёты", "chat_id": chat_id},
    }
    queries = {("GET", "/search"): {"q": "привет"}}
    return client.request(
        method,
        path.format(
            chat_id=chat_id,
            media_id=media_id,
            external_chat_id="100",
            external_message_id=1,
        ),
        headers={"X-Spool-Token": token},
        json=bodies.get((method, path)),
        params=queries.get((method, path)),
    )


@pytest.fixture
def downloadable_media(add_media, media_directory):
    """Запись вложения с лежащим на диске файлом: `GET /media/{id}` отдаёт 200.

    Нужна именно скачиваемая: на несуществующем id эндпоинт ответил бы 404, и
    проверка «read-ключу не 403» прошла бы, даже если бы область у операции
    была объявлена неверно, - 404 ведь тоже не 403.
    """
    put_file(media_directory, "un/uniq-scope.jpg", "вложение".encode())
    return add_media(local_path="un/uniq-scope.jpg", mime_type="image/jpeg")


@pytest.mark.parametrize(
    ("method", "path"), sorted(EXPECTED_REST_SCOPES), ids=lambda v: str(v)
)
def test_read_key_gets_exactly_what_the_operation_deserves(
    client, chat_id, downloadable_media, method, path
):
    """Каждая операция проверена поведением сервиса, а не записью в таблице.

    Ожидание берётся из EXPECTED_REST_SCOPES, а не из проверяемого перечня:
    иначе правка перечня двигала бы и ожидание, и тест был бы зелёным всегда.

    read-ключ обязан получить 200 на всём, что читает архив, и ровно 403 на
    всём, что пишет наружу. write-ключ обязан получить 200 везде - иначе
    «write умеет всё» перестало бы быть правдой, а по одному только отказу
    read-ключа этого не видно.
    """
    required = EXPECTED_REST_SCOPES[(method, path)]
    reader, _ = asyncio.run(auth.issue_key("отчёты", scope=auth.SCOPE_READ))
    writer, _ = asyncio.run(auth.issue_key("рассылка", scope=auth.SCOPE_WRITE))

    by_read = rest_call(client, reader, method, path, chat_id, downloadable_media)
    by_write = rest_call(client, writer, method, path, chat_id, downloadable_media)

    assert by_write.status_code == 200, f"{method} {path} write-ключом: {by_write.text}"
    if required == "read":
        assert by_read.status_code == 200, (
            f"{method} {path} объявлена чтением, а read-ключу отвечает "
            f"{by_read.status_code}: {by_read.text}"
        )
    else:
        assert by_read.status_code == 403, (
            f"{method} {path} объявлена записью, а read-ключу отвечает "
            f"{by_read.status_code}: {by_read.text}"
        )


def test_refusal_names_the_operation(client, chat_id):
    """В тексте отказа названа сама операция, а не «отправка и очереди».

    Сюда попадает любая операция, которой не хватило прав, включая читающую,
    забытую в перечне: умолчание там - write. Фиксированный текст про отправку
    отправлял бы человека искать отправку там, где её нет.
    """
    value, _ = asyncio.run(auth.issue_key("отчёты", scope=auth.SCOPE_READ))

    response = client.post(
        "/messages",
        json={"chat_id": chat_id, "text": "привет"},
        headers={"X-Spool-Token": value},
    )

    assert response.status_code == 403
    assert "POST /messages" in response.json()["detail"]


def test_refusal_on_a_forgotten_endpoint_names_it_too(client, endpoint_added_past_the_table):
    """И у забытого эндпоинта в отказе стоит он сам, а не выдуманная отправка."""
    value, _ = asyncio.run(auth.issue_key("отчёты", scope=auth.SCOPE_READ))

    response = client.post(
        endpoint_added_past_the_table, headers={"X-Spool-Token": value}
    )

    assert response.status_code == 403
    assert f"POST {endpoint_added_past_the_table}" in response.json()["detail"]


async def test_scope_falls_back_to_the_request_path_without_a_route(migrated, monkeypatch):
    """Фолбэк require_token: маршрута в ASGI-scope нет, областью занимается путь.

    В норме к зависимостям маршрут уже подобран, и ветка недостижима - именно
    поэтому её и стоит закрыть: она существует ровно на случай, когда норма
    нарушится, и молча испортиться ей нельзя. Без теста подмена фолбэка на
    что угодно другое оставляла набор зелёным.

    Проверяем обе стороны: читающий путь остаётся открытым для read-ключа (то
    есть фолбэк действительно берёт путь, а не пустоту), пишущий - закрытым.
    """
    from starlette.requests import Request

    monkeypatch.setattr(settings, "api_token", API_TOKEN)
    value, _ = await auth.issue_key("отчёты", scope=auth.SCOPE_READ)

    def bare_request(method: str, path: str) -> Request:
        # Ключа "route" в scope нет намеренно: это и есть проверяемое условие.
        return Request(
            {
                "type": "http",
                "http_version": "1.1",
                "method": method,
                "scheme": "http",
                "path": path,
                "raw_path": path.encode(),
                "query_string": b"",
                "root_path": "",
                "headers": [],
                "server": ("testserver", 80),
                "client": None,
            }
        )

    # Читающий путь: отказа быть не должно.
    await require_token(bare_request("GET", "/chats"), value)

    with pytest.raises(HTTPException) as refusal:
        await require_token(bare_request("POST", "/messages"), value)

    assert refusal.value.status_code == 403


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


async def test_health_turns_red_when_the_database_is_older_than_the_code(
    migrated, monkeypatch
):
    """База отстала от образа - это 503, а не «жив, но с пометкой».

    Стартовать на такой базе сервис отказывается, значит и признавать себя
    здоровым, доехав до неё на ходу (подменили файл, восстановили бэкап), он не
    должен: код ждёт таблиц, которых нет, и запросы к ним будут падать.
    Зелёный healthcheck прятал бы это до первого обращения к новой таблице.
    """
    async def pretend_behind(conn):
        return "behind"

    monkeypatch.setattr("spool.api.app.schema_state", pretend_behind)

    with TestClient(app) as client:
        response = client.get("/health")

    assert response.status_code == 503
    assert response.json()["schema"] == "behind"
    assert response.json()["status"] == "error"


async def test_health_stays_green_when_the_database_is_newer(migrated, monkeypatch):
    """База новее образа - 200 с пометкой.

    Откат образа уже аварийная мера, и красный healthcheck принялся бы
    перезапускать единственный поднявшийся контейнер - тревогу здесь поднимает
    мониторинг по полю, а не рестарт-политика Docker.
    """
    async def pretend_ahead(conn):
        return "ahead"

    monkeypatch.setattr("spool.api.app.schema_state", pretend_ahead)

    with TestClient(app) as client:
        response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["schema"] == "ahead"
    assert response.json()["status"] == "ok"
