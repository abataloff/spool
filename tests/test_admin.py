"""Веб-панель: вход по паролю, сессии, CSRF и действия с очередями.

Тесты синхронные: TestClient сам крутит приложение вместе с lifespan, а панель
живёт на cookie, которые httpx хранит в клиенте, - так проверка ближе к тому,
что делает браузер, чем прямые вызовы обработчиков.

Главное правило этого файла: у каждого действия проверяется не только код
ответа, но и состояние базы. Панель умеет писать живым людям от имени бота и
менять очередь доставки, поэтому «ответил 403, но сообщение всё-таки ушло» -
ровно тот отказ, который здесь надо ловить.
"""

import asyncio
import logging
import re
import shutil
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import count
from typing import Any

import pytest
from fastapi.testclient import TestClient

from spool import __version__, auth, repository
from spool import db as db_module
from spool.admin import routes as admin_routes
from spool.admin import session as admin_session
from spool.admin import throttle
from spool.admin.routes import (
    MAX_EXPIRES_DAYS,
    MAX_KEY_NAME_LENGTH,
    MAX_USER_AGENT_SHOWN,
    STATIC_FILES,
)
from spool.admin.session import (
    COOKIE_NAME,
    PUBLIC_ID_LENGTH,
    hash_token,
    password_fingerprint,
    public_id,
)
from spool.api.app import app
from spool.config import settings
from spool.db import connect, from_db_time, transaction
from spool.media.serve import SAFE_MEDIA_TYPES
from tests.conftest import API_TOKEN, scalar, seed_chat

#: Пароль панели. Только латиница: сверка идёт через secrets.compare_digest, а
#: он отказывается сравнивать строки с не-ASCII символами.
PASSWORD = "admin-password-latin-only"

#: Адреса, с которых «ходят» тестовые клиенты. TestClient по умолчанию
#: представляется хостом `testclient`, а панель считает паузу по разобранному
#: IP-адресу (throttle.client_key), и все такие «адреса» сваливаются в одно
#: ведро UNKNOWN_CLIENT - на нём тест про адресность паузы ничего бы не
#: проверил. Оба из диапазонов, отведённых RFC 5737 под примеры.
CLIENT_ADDRESS = "203.0.113.10"
OTHER_ADDRESS = "198.51.100.7"

#: Страницы, которые без сессии обязаны отправлять на форму входа.
PAGES = [
    "/admin/",
    "/admin/chats",
    "/admin/chats/1",
    "/admin/outbox",
    "/admin/media",
    "/admin/integrations",
    "/admin/sessions",
]

#: Страницы, доступные вошедшему. Страница чата проверяется отдельно - ей
#: нужен id чата из фикстуры.
AUTHORIZED_PAGES = [
    "/admin/",
    "/admin/status-cards",
    "/admin/chats",
    "/admin/outbox",
    "/admin/media",
    "/admin/integrations",
    "/admin/sessions",
]

#: Действия панели - все POST, все меняют состояние, все требуют CSRF-токен.
ACTIONS = [
    "send",
    "outbox-retry",
    "outbox-cancel",
    "media-retry",
    "key-issue",
    "key-revoke",
    "session-close",
]

#: Значение ключа интеграции в разметке: 64 шестнадцатеричных символа подряд.
#: Ищем регуляркой, потому что проверяется именно то, что видит человек на
#: странице, - а второй раз это значение взять неоткуда, в базе только хеш.
#: Хеш такой же длины, поэтому «ровно одно совпадение» заодно ловит его показ.
KEY_VALUE = re.compile(r"\b[0-9a-f]{64}\b")


# --- Работа с базой из синхронного теста -----------------------------------


def db_scalar(sql: str, params: Any = ()) -> Any:
    """Одно значение из базы посреди синхронного теста."""

    async def go() -> Any:
        async with connect() as conn:
            return await scalar(conn, sql, params)

    return asyncio.run(go())


def db_execute(sql: str, params: Any = ()) -> None:
    async def go() -> None:
        async with connect() as conn:
            async with transaction(conn):
                await conn.execute(sql, params)

    asyncio.run(go())


def outbox_state(outbox_id: int) -> str:
    """Снимок записи очереди одной строкой - его удобно сравнивать «до/после»."""
    return db_scalar(
        "SELECT status || '/' || attempts || '/' || COALESCE(last_error, '-')"
        " FROM outbox WHERE id = ?",
        (outbox_id,),
    )


def media_state(media_id: int) -> str:
    return db_scalar(
        "SELECT status || '/' || attempts || '/' || COALESCE(last_error, '-')"
        " FROM media_files WHERE id = ?",
        (media_id,),
    )


# --- Фикстуры --------------------------------------------------------------


@pytest.fixture
def chat_id(migrated) -> int:
    async def go() -> int:
        async with connect() as conn:
            return (await seed_chat(conn)).chat_id

    return asyncio.run(go())


@pytest.fixture(autouse=True)
def forget_login_attempts(monkeypatch) -> None:
    """Неудачные входы не переезжают из теста в тест.

    Счётчик попыток живёт в памяти процесса, а весь файл идёт одним процессом
    с одним адресом клиента: без сброса неудачные входы из соседних тестов
    складывались бы, и первый же тест после пятой такой попытки получал бы
    паузу вместо ответа, который проверяет.
    """
    monkeypatch.setattr(throttle, "_failures", {})
    # И отметку последней уборки: она решает, выметет ли ближайший вызов
    # отстоявшееся, а тесты про уборку двигают её сами.
    monkeypatch.setattr(throttle, "_last_cleanup", time.monotonic())


@pytest.fixture
def client(chat_id, monkeypatch) -> TestClient:
    """Приложение с включённой панелью и одним чатом в архиве."""
    monkeypatch.setattr(settings, "admin_password", PASSWORD)
    with TestClient(app, client=(CLIENT_ADDRESS, 40000)) as test_client:
        yield test_client


@pytest.fixture
def disabled_client(chat_id, monkeypatch) -> TestClient:
    """То же приложение, но SPOOL_ADMIN_PASSWORD пуст - панель выключена."""
    monkeypatch.setattr(settings, "admin_password", "")
    with TestClient(app) as test_client:
        yield test_client


def login(test_client: TestClient) -> str:
    """Вход в панель. Возвращает CSRF-токен сессии.

    Токен берём из admin_sessions, а не выкусываем из HTML: в базе это
    отдельное поле - контракт, на котором держится проверка, - а разметка форм
    меняется при любом редизайне шаблонов, и регулярка по HTML краснела бы от
    правки вёрстки. Что шаблон действительно подставляет токен в форму,
    проверяет отдельный тест ниже.
    """
    response = test_client.post(
        "/admin/login", data={"password": PASSWORD}, follow_redirects=False
    )
    assert response.status_code == 303, "вход с верным паролем не удался"
    return db_scalar(
        "SELECT csrf_token FROM admin_sessions WHERE token_hash = ?",
        (hash_token(test_client.cookies[COOKIE_NAME]),),
    )


@pytest.fixture
def logged_in(client) -> tuple[TestClient, str]:
    return client, login(client)


@pytest.fixture
def second_client(chat_id, monkeypatch) -> TestClient:
    """Второй «браузер»: своя банка cookie и свой адрес.

    Именно клиент, а не строка в базе: тесты про точечное закрытие обязаны
    проверять то, ради чего раздел написан, - что одна сессия перестала
    открывать панель, а вторая продолжает. На вставленной руками строке
    «перестала открывать» не проверишь: cookie к ней нет.
    """
    monkeypatch.setattr(settings, "admin_password", PASSWORD)
    with TestClient(app, client=(OTHER_ADDRESS, 40001)) as test_client:
        yield test_client


def add_session(
    *,
    marker: str = "чужая вкладка",
    user_agent: str | None = "Mozilla/5.0 (X11; Linux x86_64) Firefox/141.0",
    remote_addr: str | None = OTHER_ADDRESS,
    created_at: str = "2026-01-01 09:00:00",
    expires_at: str = "2099-01-01 00:00:00",
    last_seen_at: str | None = None,
    password_hash: str | None = None,
) -> str:
    """Чужая сессия прямо в базе. Возвращает её token_hash.

    Прямым INSERT, а не вторым входом, там где важно содержимое строки: время
    входа, user-agent и отпечаток пароля форма входа берёт из запроса и из
    настроек, а тестам нужны и заведомо старая сессия, и подделанный
    user-agent, и сессия от прежнего пароля.
    """
    token_hash = hash_token(marker)
    db_execute(
        "INSERT INTO admin_sessions"
        " (token_hash, csrf_token, password_hash, created_at, expires_at,"
        "  user_agent, remote_addr, last_seen_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (
            token_hash,
            f"csrf-{marker}",
            password_fingerprint() if password_hash is None else password_hash,
            created_at,
            expires_at,
            user_agent,
            remote_addr,
            last_seen_at,
        ),
    )
    return token_hash


def session_exists(token_hash: str) -> int:
    return db_scalar(
        "SELECT COUNT(*) FROM admin_sessions WHERE token_hash = ?", (token_hash,)
    )


@pytest.fixture(autouse=True)
def forget_seen_marks() -> None:
    """Отметки «эту сессию уже отмечали» не переезжают из теста в тест.

    Словарь живёт в памяти процесса, а база у каждого теста своя. Значения
    cookie случайные, так что случайно совпасть ключи не могут, но тесты, где
    строка сессии вставлена руками с предсказуемым хешем, иначе зависели бы от
    порядка запуска.
    """
    admin_session._seen_marked_at.clear()


@pytest.fixture
def add_outbox(chat_id) -> Callable[..., int]:
    """Запись в очереди исходящих в нужном статусе.

    Ставим через enqueue_outbox, а статус доводим прямым UPDATE: очередь сама
    статусы не раздаёт, их проставляет воркер, а тестам нужны и те состояния,
    до которых воркер в тесте не доберётся.
    """
    counter = count(1)

    def add(status: str = "pending", attempts: int = 0, last_error: str | None = None) -> int:
        async def go() -> int:
            async with connect() as conn:
                async with transaction(conn):
                    row = await repository.enqueue_outbox(
                        conn, chat_id, "привет", f"admin-test-{next(counter)}"
                    )
                    await conn.execute(
                        "UPDATE outbox SET status = ?, attempts = ?, last_error = ? WHERE id = ?",
                        (status, attempts, last_error, row["id"]),
                    )
            return row["id"]

        return asyncio.run(go())

    return add


@pytest.fixture
def add_media(migrated) -> Callable[..., int]:
    """Запись media_files в нужном статусе - пишем прямо в таблицу."""
    counter = count(1)

    def add(status: str = "failed", attempts: int = 3, last_error: str | None = "таймаут") -> int:
        async def go() -> int:
            async with connect() as conn:
                async with transaction(conn):
                    async with conn.execute(
                        "INSERT INTO media_files"
                        " (source, file_unique_id, file_id, type, status, attempts, last_error)"
                        " VALUES ('telegram_bot', ?, 'file-1', 'photo', ?, ?, ?)"
                        " RETURNING id",
                        (f"uniq-{next(counter)}", status, attempts, last_error),
                    ) as cursor:
                        row = await cursor.fetchone()
            return row["id"]

        return asyncio.run(go())

    return add


@pytest.fixture
def add_key() -> Callable[..., int]:
    """Выпущенный ключ интеграции - тем же путём, каким его выпускает панель.

    Через spool.auth.issue_key, а не прямым INSERT: тестам про отзыв важно,
    чтобы в базе лежала настоящая строка с настоящим хешем, - иначе проверка
    «ключ перестал пускать» проверяла бы не то, что происходит на самом деле.
    """
    counter = count(1)

    def add(name: str | None = None, expires_at: Any = None) -> int:
        _, row = asyncio.run(auth.issue_key(name or f"интеграция {next(counter)}", expires_at))
        return row["id"]

    return add


@dataclass(frozen=True)
class Action:
    """Одно действие панели: куда слать форму, чем и как выглядит состояние в БД."""

    path: str
    form: dict[str, str]
    state: Callable[[], Any]


@pytest.fixture
def action(request, client, chat_id, add_outbox, add_media, add_key) -> Action:
    """Действие панели вместе со способом убедиться, что оно не применилось.

    Зависимость от client не ради запросов: она гарантирует, что к моменту
    сборки действия SPOOL_ADMIN_PASSWORD уже подменён, - иначе чужая сессия
    для «закрыть» завелась бы с отпечатком другого пароля и не попала бы в
    список живых, то есть проверять было бы нечего.
    """
    kind = request.param
    if kind == "send":
        return Action(
            path=f"/admin/chats/{chat_id}/send",
            form={"text": "письмо, которого человек не заказывал", "confirm": "yes"},
            state=lambda: db_scalar("SELECT COUNT(*) FROM outbox"),
        )
    if kind.startswith("outbox-"):
        outbox_id = add_outbox(status="failed", attempts=3, last_error="сеть недоступна")
        return Action(
            path=f"/admin/outbox/{outbox_id}/{kind.removeprefix('outbox-')}",
            form={},
            state=lambda: outbox_state(outbox_id),
        )
    if kind == "key-issue":
        return Action(
            path="/admin/integrations/issue",
            form={"name": "ключ, которого никто не выпускал", "expires_days": ""},
            state=lambda: db_scalar("SELECT COUNT(*) FROM integration_keys"),
        )
    if kind == "key-revoke":
        key_id = add_key("работающая интеграция")
        return Action(
            path=f"/admin/integrations/{key_id}/revoke",
            form={"confirm": "yes"},
            state=lambda: db_scalar(
                "SELECT COALESCE(revoked_at, '-') FROM integration_keys WHERE id = ?", (key_id,)
            ),
        )
    if kind == "session-close":
        token_hash = add_session(marker="сессия, которую никто не закрывал")
        return Action(
            path=f"/admin/sessions/{public_id(token_hash)}/close",
            form={},
            # Именно эта строка, а не общее число сессий: тест про чужой
            # CSRF-токен по дороге входит и выходит сам, и счётчик менялся бы
            # не от проверяемого действия.
            state=lambda: session_exists(token_hash),
        )
    media_id = add_media(status="failed")
    return Action(
        path=f"/admin/media/{media_id}/retry",
        form={},
        state=lambda: media_state(media_id),
    )


# --- Вход ------------------------------------------------------------------


def test_login_with_correct_password_starts_a_session(client):
    """Верный пароль обменивается на серверную сессию и cookie к ней.

    Cookie обязана быть HttpOnly и SameSite=strict: панель показывает всю
    переписку, и ни XSS на странице, ни форма с чужого сайта не должны иметь к
    ней доступа.
    """
    response = client.post(
        "/admin/login", data={"password": PASSWORD}, follow_redirects=False
    )

    assert response.status_code == 303
    assert response.headers["location"] == "/admin/"
    assert client.cookies[COOKIE_NAME], "cookie сессии не выставлена"
    set_cookie = response.headers["set-cookie"].lower()
    assert "httponly" in set_cookie
    assert "samesite=strict" in set_cookie
    assert db_scalar("SELECT COUNT(*) FROM admin_sessions") == 1


def test_session_is_stored_as_a_hash_not_as_the_cookie_value(client):
    """В базе лежит только sha256 от cookie.

    Смысл ровно один: утёкший дамп базы (бэкап, копия на ноутбуке) не должен
    давать вход в панель - из хеша значение cookie не восстановить.
    """
    login(client)
    cookie = client.cookies[COOKIE_NAME]

    stored = db_scalar("SELECT token_hash FROM admin_sessions")

    assert stored == hash_token(cookie)
    assert stored != cookie, "в базе лежит само значение cookie"
    assert cookie not in db_scalar("SELECT GROUP_CONCAT(token_hash) FROM admin_sessions")


def test_login_with_wrong_password_gives_nothing(client):
    """Неверный пароль - 401 без cookie и без записи в admin_sessions."""
    response = client.post(
        "/admin/login", data={"password": "not-the-password"}, follow_redirects=False
    )

    assert response.status_code == 401
    assert COOKIE_NAME not in client.cookies
    assert db_scalar("SELECT COUNT(*) FROM admin_sessions") == 0


def test_login_page_is_disabled_without_password(disabled_client):
    """Пустой SPOOL_ADMIN_PASSWORD выключает панель целиком.

    503, а не форма входа: «панель включена, но секрета нет» - состояние, в
    котором любой, кто дотянулся до порта, читает личную переписку.
    """
    response = disabled_client.get("/admin/login")

    assert response.status_code == 503
    assert "Панель выключена" in response.text


def test_login_attempt_is_refused_while_the_panel_is_disabled(disabled_client):
    """Выключенная панель не проверяет пароль, а отвечает 503 на сам вход."""
    response = disabled_client.post(
        "/admin/login", data={"password": PASSWORD}, follow_redirects=False
    )

    assert response.status_code == 503
    assert COOKIE_NAME not in disabled_client.cookies
    assert db_scalar("SELECT COUNT(*) FROM admin_sessions") == 0


@pytest.mark.parametrize("configured", [PASSWORD, ""], ids=["password-set", "password-empty"])
def test_empty_password_never_opens_the_panel(chat_id, monkeypatch, configured):
    """Пустой пароль не пускает ни при каких настройках.

    Случай, ради которого тест написан, - пустой SPOOL_ADMIN_PASSWORD: без
    явной проверки в password_matches сверка пустого с пустым дала бы True, и
    выключенная панель пускала бы кого угодно. Код ответа тут неважен (FastAPI
    отбивает пустое обязательное поле формы своей валидацией ещё до
    обработчика), важно, что сессии не появилось.
    """
    monkeypatch.setattr(settings, "admin_password", configured)

    with TestClient(app) as test_client:
        response = test_client.post(
            "/admin/login", data={"password": ""}, follow_redirects=False
        )

        assert response.status_code != 303, "пустой пароль пустил в панель"
        assert COOKIE_NAME not in test_client.cookies
    assert db_scalar("SELECT COUNT(*) FROM admin_sessions") == 0


def test_login_page_sends_an_authorized_visitor_to_the_panel(logged_in):
    """Вошедшему форма входа не нужна - он идёт на статус."""
    client, _ = logged_in

    response = client.get("/admin/login", follow_redirects=False)

    assert response.status_code == 303
    assert response.headers["location"] == "/admin/"


# --- Доступ без сессии -----------------------------------------------------


@pytest.mark.parametrize("path", PAGES)
def test_pages_send_an_anonymous_visitor_to_login(client, path):
    """Без cookie сессии страница не отдаётся, а ведёт на форму входа."""
    response = client.get(path, follow_redirects=False)

    assert response.status_code == 303
    assert response.headers["location"] == "/admin/login"


def test_status_cards_answer_401_instead_of_redirecting(client):
    """Фрагмент для HTMX отвечает кодом, а не редиректом.

    Его тянет таймер уже отрисованной страницы: редирект браузер прошёл бы
    молча, и в карточки состояния подставилась бы форма входа целиком.
    """
    response = client.get("/admin/status-cards", follow_redirects=False)

    assert response.status_code == 401


def test_expired_session_sends_back_to_login(logged_in):
    """Протухшая сессия равна отсутствию сессии.

    Срок правим прямым UPDATE: ждать реальные admin_session_hours в тесте
    нечем, а проверить надо именно то, что запрос сверяется со сроком, а не
    только с наличием строки в таблице.
    """
    client, _ = logged_in
    db_execute("UPDATE admin_sessions SET expires_at = '2000-01-01 00:00:00'")

    response = client.get("/admin/", follow_redirects=False)

    assert response.status_code == 303
    assert response.headers["location"] == "/admin/login"


@pytest.mark.parametrize("action", ACTIONS, indirect=True)
def test_actions_without_session_change_nothing(client, action):
    """Действие без сессии не выполняется, а отправляет на вход."""
    before = action.state()

    response = client.post(action.path, data=action.form, follow_redirects=False)

    assert response.status_code == 303
    assert response.headers["location"] == "/admin/login"
    assert action.state() == before, "действие применилось без входа в панель"


def test_logout_removes_the_session_from_the_database(logged_in):
    """Выход убивает сессию на сервере, а не только чистит cookie.

    Разница принципиальная: cookie могла быть уже скопирована, и «забыли на
    чужом компьютере» лечится только удалением строки из admin_sessions.
    """
    client, csrf = logged_in

    response = client.post(
        "/admin/logout", data={"csrf_token": csrf}, follow_redirects=False
    )

    assert response.status_code == 303
    assert response.headers["location"] == "/admin/login"
    assert db_scalar("SELECT COUNT(*) FROM admin_sessions") == 0
    assert COOKIE_NAME not in client.cookies
    assert client.get("/admin/", follow_redirects=False).status_code == 303


def test_logged_out_cookie_no_longer_opens_the_panel(client):
    """Значение cookie, украденное до выхода, после выхода бесполезно."""
    csrf = login(client)
    stolen = client.cookies[COOKIE_NAME]
    client.post("/admin/logout", data={"csrf_token": csrf}, follow_redirects=False)

    client.cookies.set(COOKIE_NAME, stolen)
    response = client.get("/admin/", follow_redirects=False)

    assert response.status_code == 303
    assert response.headers["location"] == "/admin/login"


# --- Страницы вошедшего ----------------------------------------------------


@pytest.mark.parametrize("path", AUTHORIZED_PAGES)
def test_pages_open_for_a_valid_session(logged_in, path):
    client, _ = logged_in

    response = client.get(path)

    assert response.status_code == 200, f"{path}: {response.text[:200]}"


def test_form_carries_the_csrf_token_of_the_session(logged_in, chat_id):
    """Токен сессии действительно попадает в форму страницы.

    Отдельным тестом, потому что во всех остальных токен берётся из базы: если
    шаблон перестанет его подставлять, панель сломается для человека, а тесты,
    ходящие мимо HTML, этого не заметят.
    """
    client, csrf = logged_in

    response = client.get(f"/admin/chats/{chat_id}")

    assert response.status_code == 200
    assert f'name="csrf_token" value="{csrf}"' in response.text


# --- CSRF ------------------------------------------------------------------


@pytest.mark.parametrize("action", ACTIONS, indirect=True)
def test_actions_reject_a_form_without_csrf_token(logged_in, action):
    """Форма без токена отклоняется, и действие не выполняется.

    Проверяется состояние базы, а не только код: смысл защиты не в ответе 403,
    а в том, что чужая страница не смогла ничего изменить.
    """
    client, _ = logged_in
    before = action.state()

    response = client.post(action.path, data=action.form, follow_redirects=False)

    assert response.status_code == 403
    assert action.state() == before, "действие применилось без CSRF-токена"


@pytest.mark.parametrize("action", ACTIONS, indirect=True)
def test_actions_reject_the_csrf_token_of_another_session(client, action):
    """Токен чужой сессии не подходит к этой.

    Токен настоящий, но выданный другому входу: сессия обязана принимать
    только свой, иначе одного утёкшего токена хватило бы на все сессии сразу.
    """
    foreign_csrf = login(client)
    client.post("/admin/logout", data={"csrf_token": foreign_csrf}, follow_redirects=False)
    login(client)
    before = action.state()

    response = client.post(
        action.path,
        data={**action.form, "csrf_token": foreign_csrf},
        follow_redirects=False,
    )

    assert response.status_code == 403
    assert action.state() == before, "принят CSRF-токен чужой сессии"


# --- Отправка сообщения ----------------------------------------------------


def test_send_without_confirmation_enqueues_nothing(logged_in, chat_id):
    """Без галочки подтверждения сообщение в очередь не попадает.

    Отправка идёт живому человеку от имени бота: промах мимо кнопки стоит
    дороже лишнего клика, и отменить доставленное уже нельзя.
    """
    client, csrf = logged_in

    response = client.post(
        f"/admin/chats/{chat_id}/send",
        data={"text": "не отправляй это", "csrf_token": csrf},
        follow_redirects=False,
    )

    assert response.status_code == 400
    assert "не подтверждена" in response.text
    assert db_scalar("SELECT COUNT(*) FROM outbox") == 0


def test_send_with_confirmation_enqueues_exactly_one_message(logged_in, chat_id):
    """Подтверждённая отправка кладёт в очередь ровно одну запись нужному чату."""
    client, csrf = logged_in

    response = client.post(
        f"/admin/chats/{chat_id}/send",
        data={"text": "привет из панели", "csrf_token": csrf, "confirm": "yes"},
        follow_redirects=False,
    )

    assert response.status_code == 303
    assert response.headers["location"] == f"/admin/chats/{chat_id}?sent=1"
    assert db_scalar("SELECT COUNT(*) FROM outbox") == 1
    assert db_scalar("SELECT text FROM outbox") == "привет из панели"
    assert db_scalar("SELECT chat_id FROM outbox") == chat_id
    assert db_scalar("SELECT status FROM outbox") == "pending"


def test_send_refuses_a_text_longer_than_telegram_allows(logged_in, chat_id):
    """Слишком длинный текст - 400 с объяснением, а не 500 и не молчаливая
    запись, которую воркер потом не сможет отправить."""
    client, csrf = logged_in

    response = client.post(
        f"/admin/chats/{chat_id}/send",
        data={"text": "я" * 4097, "csrf_token": csrf, "confirm": "yes"},
        follow_redirects=False,
    )

    assert response.status_code == 400
    assert db_scalar("SELECT COUNT(*) FROM outbox") == 0


# --- Очередь исходящих -----------------------------------------------------


def test_retry_returns_a_failed_message_to_the_queue(logged_in, add_outbox):
    """Повтор из панели возвращает запись в pending и обнуляет счётчик попыток.

    Без обнуления воркер увидел бы исчерпанный лимит и уронил бы её обратно в
    failed на первой же ошибке - кнопка «повторить» была бы бесполезной.
    """
    client, csrf = logged_in
    outbox_id = add_outbox(status="failed", attempts=5, last_error="сеть недоступна")

    response = client.post(
        f"/admin/outbox/{outbox_id}/retry", data={"csrf_token": csrf}, follow_redirects=False
    )

    assert response.status_code == 303
    assert response.headers["location"] == "/admin/outbox"
    assert outbox_state(outbox_id) == "pending/0/-"


def test_cancel_takes_a_pending_message_off_the_queue(logged_in, add_outbox):
    """Отмена снимает запись с отправки и оставляет след, почему она снята."""
    client, csrf = logged_in
    outbox_id = add_outbox(status="pending")

    response = client.post(
        f"/admin/outbox/{outbox_id}/cancel", data={"csrf_token": csrf}, follow_redirects=False
    )

    assert response.status_code == 303
    assert db_scalar("SELECT status FROM outbox WHERE id = ?", (outbox_id,)) == "failed"
    assert "отменено" in db_scalar(
        "SELECT last_error FROM outbox WHERE id = ?", (outbox_id,)
    )


@pytest.mark.parametrize("action", ["retry", "cancel"])
def test_actions_refuse_an_already_sent_message(logged_in, add_outbox, action):
    """Отправленное сообщение не повторяют и не отменяют.

    Оно уже у человека в переписке: повтор был бы вторым сообщением, а не
    повторной доставкой, а отменять нечего - вернуть отправленное нельзя.
    Панель обязана ответить 409 «состояние изменилось» и ничего не трогать.
    """
    client, csrf = logged_in
    outbox_id = add_outbox(status="sent", attempts=1)
    before = outbox_state(outbox_id)

    response = client.post(
        f"/admin/outbox/{outbox_id}/{action}", data={"csrf_token": csrf}, follow_redirects=False
    )

    assert response.status_code == 409
    assert outbox_state(outbox_id) == before, "отправленное сообщение изменено из панели"


@pytest.mark.parametrize("status", ["pending", "sending", "sent"])
def test_retry_refuses_a_message_that_is_not_failed(logged_in, add_outbox, status):
    """Повтор возможен только из failed: pending и так ждёт очереди, sending
    держит воркер, sent повторять нельзя."""
    client, csrf = logged_in
    outbox_id = add_outbox(status=status, attempts=2)
    before = outbox_state(outbox_id)

    response = client.post(
        f"/admin/outbox/{outbox_id}/retry", data={"csrf_token": csrf}, follow_redirects=False
    )

    assert response.status_code == 409
    assert outbox_state(outbox_id) == before


def test_unknown_queue_action_is_not_invented(logged_in, add_outbox):
    """Действие берётся из пути, поэтому на неизвестное имя нужен явный отказ."""
    client, csrf = logged_in
    outbox_id = add_outbox(status="failed")
    before = outbox_state(outbox_id)

    response = client.post(
        f"/admin/outbox/{outbox_id}/purge", data={"csrf_token": csrf}, follow_redirects=False
    )

    assert response.status_code == 404
    assert outbox_state(outbox_id) == before


# --- Очередь вложений ------------------------------------------------------


def test_media_retry_returns_a_failed_file_to_the_queue(logged_in, add_media):
    """Повтор выкачки: failed возвращается в pending с обнулённым счётчиком."""
    client, csrf = logged_in
    media_id = add_media(status="failed", attempts=5, last_error="таймаут")

    response = client.post(
        f"/admin/media/{media_id}/retry", data={"csrf_token": csrf}, follow_redirects=False
    )

    assert response.status_code == 303
    assert response.headers["location"] == "/admin/media"
    assert media_state(media_id) == "pending/0/-"


@pytest.mark.parametrize("status", ["pending", "downloading", "done", "skipped"])
def test_media_retry_refuses_a_file_that_is_not_failed(logged_in, add_media, status):
    """Не-failed запись повтором не трогаем: done уже на диске, downloading
    держит воркер, а pending и skipped и без панели в нужном состоянии."""
    client, csrf = logged_in
    media_id = add_media(status=status, attempts=2)
    before = media_state(media_id)

    response = client.post(
        f"/admin/media/{media_id}/retry", data={"csrf_token": csrf}, follow_redirects=False
    )

    assert response.status_code == 409
    assert media_state(media_id) == before


# --- Найденное ревью тестов: четыре случая, ронявшие панель или обходившие её ---


def test_logout_requires_csrf_token(logged_in):
    """Выход - тоже POST, меняющий состояние: чужая страница не разлогинит.

    Правило «каждый POST с токеном» держать в голове проще, чем список
    безопасных исключений, а стоит проверка одну строку.
    """
    client, _ = logged_in

    response = client.post(
        "/admin/logout", data={"csrf_token": "чужой"}, follow_redirects=False
    )

    assert response.status_code == 403
    assert db_scalar("SELECT COUNT(*) FROM admin_sessions") == 1, "сессия всё же убита"


def test_non_ascii_password_is_refused_not_crashed(client, monkeypatch):
    """Кириллица в пароле - отказ, а не 500.

    secrets.compare_digest для строк требует ASCII и на кириллице бросает
    TypeError. Через форму пароль присылает кто угодно, так что это была бы
    пятисотка вместо отказа - и заодно наводка, что сравнение вообще упало.
    """
    response = client.post(
        "/admin/login", data={"password": "пароль-мимо"}, follow_redirects=False
    )

    assert response.status_code == 401
    assert db_scalar("SELECT COUNT(*) FROM admin_sessions") == 0


def test_non_ascii_password_can_be_used(client, monkeypatch):
    """С кириллическим SPOOL_ADMIN_PASSWORD вход обязан работать.

    Худший исход прежнего сравнения: такой пароль не пускал никого и никогда -
    каждая попытка входа падала в 500, включая попытку с верным паролем.
    """
    monkeypatch.setattr(settings, "admin_password", "пароль-панели")

    response = client.post(
        "/admin/login", data={"password": "пароль-панели"}, follow_redirects=False
    )

    assert response.status_code == 303
    assert db_scalar("SELECT COUNT(*) FROM admin_sessions") == 1


def test_non_ascii_csrf_token_is_refused_not_crashed(logged_in):
    """Не-ASCII в поле csrf_token - 403, а не 500. Причина та же."""
    client, _ = logged_in

    response = client.post(
        "/admin/logout", data={"csrf_token": "токен"}, follow_redirects=False
    )

    assert response.status_code == 403


def test_empty_password_field_shows_the_form_not_json(client):
    """Пустое поле пароля - снова форма входа, а не голый JSON 422.

    FastAPI считает пустую строку в обязательном поле формы отсутствующей,
    и человек, нажавший «Войти» вслепую, видел бы техническую ошибку.
    """
    response = client.post("/admin/login", data={"password": ""}, follow_redirects=False)

    assert response.status_code == 401
    assert "Неверный пароль" in response.text


def test_session_stops_working_when_the_panel_is_switched_off(logged_in, monkeypatch):
    """Снятый SPOOL_ADMIN_PASSWORD гасит и уже выданные сессии.

    Сессии живут в базе и переживают перезапуск. Если бы выключение панели
    проверялось только на форме входа, сервис со снятым паролем считался бы
    выключенным, а на деле открывался бы по старой cookie до конца её срока.
    """
    client, _ = logged_in
    assert client.get("/admin/", follow_redirects=False).status_code == 200

    monkeypatch.setattr(settings, "admin_password", "")

    response = client.get("/admin/", follow_redirects=False)
    assert response.status_code == 303
    assert response.headers["location"] == "/admin/login"


# --- Найденное ревью PR: отзыв сессий, несуществующий чат, отдача файла ---


def test_changing_the_password_revokes_existing_sessions(logged_in, monkeypatch):
    """Смена SPOOL_ADMIN_PASSWORD гасит все выданные сессии.

    Это штатная реакция на утечку cookie: «сменил пароль» обязано выгонять
    чужую вкладку. Пока сессия помечена отпечатком прежнего пароля, она
    открывала бы панель до конца своего срока - сутки по умолчанию.
    """
    client, csrf = logged_in
    assert client.get("/admin/", follow_redirects=False).status_code == 200

    monkeypatch.setattr(settings, "admin_password", "другой-пароль")

    assert client.get("/admin/", follow_redirects=False).status_code == 303
    # И действие по той же cookie тоже не проходит - не только просмотр.
    response = client.post(
        "/admin/logout", data={"csrf_token": csrf}, follow_redirects=False
    )
    assert response.status_code == 303
    assert response.headers["location"] == "/admin/login"


def test_new_session_after_password_change_cleans_the_old_rows(client, monkeypatch):
    """Вход при новом пароле убирает строки сессий от прежнего.

    Они уже недействительны, и держать их в базе значит копить мусор, который
    никто никогда не подчистит: сроком они живут сутки.
    """
    login(client)
    assert db_scalar("SELECT COUNT(*) FROM admin_sessions") == 1

    monkeypatch.setattr(settings, "admin_password", "новый-пароль")
    client.post("/admin/login", data={"password": "новый-пароль"}, follow_redirects=False)

    assert db_scalar("SELECT COUNT(*) FROM admin_sessions") == 1, "старая сессия осталась"


def test_chat_page_shows_the_requested_chat(logged_in, chat_id):
    """Страница чата показывает переписку именно этого чата.

    Тест на содержимое, а не на код ответа: подмена chat_id в запросе к базе
    осталась бы незамеченной, а это чужая переписка на экране.
    """
    client, _ = logged_in
    with sqlite3.connect(settings.database_path) as conn:
        conn.execute(
            "INSERT INTO messages (chat_id, account_id, external_message_id, direction,"
            " text, sent_at) VALUES (?, 1, 991, 'in', 'сообщение нужного чата',"
            " '2026-01-01 10:00:00')",
            (chat_id,),
        )

    body = client.get(f"/admin/chats/{chat_id}").text

    assert "сообщение нужного чата" in body


def test_missing_chat_gives_404_not_a_form_into_nowhere(logged_in):
    """Несуществующий чат - 404, а не страница с рабочей формой отправки."""
    client, csrf = logged_in

    assert client.get("/admin/chats/999999", follow_redirects=False).status_code == 404

    response = client.post(
        "/admin/chats/999999/send",
        data={"text": "в никуда", "csrf_token": csrf, "confirm": "yes"},
        follow_redirects=False,
    )
    assert response.status_code == 404, "отправка в несуществующий чат не дала 404"
    assert db_scalar("SELECT COUNT(*) FROM outbox") == 0


def test_media_file_is_served_to_a_session_and_denied_without_one(logged_in, tmp_path):
    """Файл вложения отдаётся по сессии панели и не отдаётся без неё.

    Ссылка на файл ведёт в панель, а не в REST, именно потому, что браузер не
    пошлёт X-Spool-Token при обычном переходе.
    """
    client, _ = logged_in
    media_root = settings.media_root
    (media_root / "ab").mkdir(parents=True, exist_ok=True)
    (media_root / "ab" / "u1.png").write_bytes(b"PNGDATA")
    with sqlite3.connect(settings.database_path) as conn:
        conn.execute(
            "INSERT INTO media_files (id, source, file_unique_id, file_id, type,"
            " mime_type, file_size, local_path, status) VALUES (77, 'telegram_bot',"
            " 'u1', 'f1', 'photo', 'image/png', 7, 'ab/u1.png', 'done')"
        )

    response = client.get("/admin/media/77/file")
    assert response.status_code == 200
    assert response.content == b"PNGDATA"
    assert response.headers["content-disposition"] == "attachment"

    client.cookies.clear()
    anonymous = client.get("/admin/media/77/file", follow_redirects=False)
    assert anonymous.status_code == 303, "файл отдан без сессии"


def test_retry_refuses_a_message_that_was_actually_delivered(logged_in, chat_id):
    """Запись в failed с проставленным external_message_id повторять нельзя.

    Такое сочетание не выдумка: зависший воркер отпускает аренду, вторая
    попытка уходит успешно, а запоздалый ответ первого помечает запись failed.
    Статус в этот момент врёт, а проставленный external_message_id - нет.
    Повтор здесь означает второе сообщение живому человеку.
    """
    client, csrf = logged_in
    with sqlite3.connect(settings.database_path) as conn:
        conn.execute(
            "INSERT INTO outbox (id, chat_id, text, idempotency_key, status, attempts,"
            " external_message_id, last_error) VALUES (55, ?, 'ушло, но помечено failed',"
            " 'k55', 'failed', 1, 888, 'таймаут')",
            (chat_id,),
        )

    response = client.post(
        "/admin/outbox/55/retry", data={"csrf_token": csrf}, follow_redirects=False
    )

    assert response.status_code == 409
    assert db_scalar("SELECT status FROM outbox WHERE id = 55") == "failed"


def test_cancel_keeps_the_reason_the_message_failed(logged_in, chat_id):
    """Отмена дописывает пометку, а не затирает прежнюю ошибку.

    Причина неудачи больше нигде не хранится, а панель её показывает: обменять
    «Telegram ответил 403» на «отменено из панели» значит потерять
    единственный след того, почему запись не ушла.
    """
    client, csrf = logged_in
    with sqlite3.connect(settings.database_path) as conn:
        conn.execute(
            "INSERT INTO outbox (id, chat_id, text, idempotency_key, status, attempts,"
            " last_error) VALUES (56, ?, 'не ушло', 'k56', 'failed', 5,"
            " 'Telegram API 403: bot was blocked')",
            (chat_id,),
        )

    client.post("/admin/outbox/56/cancel", data={"csrf_token": csrf}, follow_redirects=False)

    last_error = db_scalar("SELECT last_error FROM outbox WHERE id = 56")
    assert "403" in last_error, "причина неудачи потеряна"
    assert "отменено" in last_error


def test_search_finds_a_message_and_survives_fts_syntax(logged_in, chat_id):
    """Поиск находит сообщение, а операторы FTS5 во вводе не ломают страницу.

    В синтаксисе FTS5 кавычки, скобки и слово OR - операторы, поэтому сырой
    пользовательский ввод дал бы синтаксическую ошибку вместо результата.
    """
    client, _ = logged_in
    with sqlite3.connect(settings.database_path) as conn:
        conn.execute(
            "INSERT INTO messages (chat_id, account_id, external_message_id, direction,"
            " text, sent_at) VALUES (?, 1, 771, 'in', 'договорились на среду',"
            " '2026-01-01 10:00:00')",
            (chat_id,),
        )

    found = client.get("/admin/search", params={"q": "договорились"})
    assert found.status_code == 200
    assert "договорились на среду" in found.text

    dangerous = client.get("/admin/search", params={"q": 'OR "( AND'})
    assert dangerous.status_code == 200, "операторы FTS5 во вводе уронили страницу"


def test_status_marks_a_silent_source_as_stale(logged_in):
    """Источник без свежей отметки показывается замолчавшим, а не работающим.

    Остановку в контейнере коллектор записать не успевает: SIGTERM убивает
    процесс мгновенно. Поэтому панель судит по свежести отметки - иначе
    остановленный `docker compose stop` бот вечно значился бы работающим.
    """
    client, _ = logged_in
    with sqlite3.connect(settings.database_path) as conn:
        conn.execute("UPDATE accounts SET last_poll_at = '2020-01-01 00:00:00'")

    body = client.get("/admin/").text
    assert "молчит" in body
    assert "работает" not in body

    with sqlite3.connect(settings.database_path) as conn:
        conn.execute(
            "UPDATE accounts SET last_poll_at = strftime('%Y-%m-%d %H:%M:%S', 'now')"
        )

    body = client.get("/admin/").text
    assert "работает" in body
    assert "молчит" not in body


# --- Content-Security-Policy -----------------------------------------------


def csp_directives(response) -> dict[str, list[str]]:
    """Заголовок политики, разобранный на директивы."""
    header = response.headers["content-security-policy"]
    parts = [item.split() for item in header.split(";") if item.strip()]
    return {directive[0]: directive[1:] for directive in parts}


@pytest.mark.parametrize("path", AUTHORIZED_PAGES)
def test_pages_carry_a_content_security_policy(logged_in, path):
    """Каждая страница панели отдаётся с политикой, и она не пускает инлайн.

    Политика - второй рубеж после автоэкранирования Jinja2: если экранирование
    где-то не сработает, вставленный в страницу скрипт всё равно не выполнится.
    'unsafe-inline' в script-src отменял бы ровно это, поэтому проверяем не
    наличие заголовка, а его содержимое.
    """
    client, _ = logged_in

    directives = csp_directives(client.get(path))

    assert "'unsafe-inline'" not in directives["script-src"], "политика разрешает инлайн"
    assert "'unsafe-eval'" not in directives["script-src"]
    assert directives["script-src"] == ["'self'"]
    assert directives["default-src"] == ["'none'"]
    assert directives["frame-ancestors"] == ["'none'"]


def test_the_login_page_carries_the_policy_too(client):
    """Страница входа защищена не меньше остальных - на ней вводят пароль."""
    response = client.get("/admin/login")

    assert "'unsafe-inline'" not in csp_directives(response)["script-src"]
    assert "<style" not in response.text
    assert "style=" not in response.text


def test_styles_and_script_are_files_not_inline(logged_in, chat_id):
    """В разметке нет ни <style>, ни инлайнового <script>, ни атрибутов style=.

    Тест ровно на то, чем политика оплачена: инлайн браузер молча не применит,
    страница поедет вёрсткой или перестанет обновлять статус, а сервер при этом
    ответит 200 - тестам, которые смотрят только на код ответа, ловить нечего.
    """
    client, _ = logged_in
    inline_script = re.compile(r"<script(?![^>]*\bsrc=)", re.IGNORECASE)

    for path in [*AUTHORIZED_PAGES, "/admin/search", f"/admin/chats/{chat_id}"]:
        body = client.get(path).text
        assert "<style" not in body, f"{path}: инлайновые стили"
        assert "style=" not in body, f"{path}: атрибут style="
        assert not inline_script.search(body), f"{path}: инлайновый скрипт"


def test_static_files_are_served_to_the_browser(client):
    """Стили и скрипт отдаются, и отдаются без сессии.

    Без сессии - потому что их просит в том числе форма входа, которую видит
    невошедший: с проверкой страница ввода пароля осталась бы голым HTML.
    Ничего из архива в этих файлах нет, только вёрстка и обновление статуса.
    """
    for name, media_type in STATIC_FILES.items():
        response = client.get(f"/admin/static/{name}")

        assert response.status_code == 200, name
        assert response.headers["content-type"] == media_type
        assert response.content, f"{name} отдан пустым"


def test_pages_ask_for_the_files_the_panel_serves(logged_in):
    """Страница ссылается ровно на те файлы, которые панель умеет отдать.

    Разъехавшиеся имена - молчаливая поломка: сервер отвечает 200, а браузер
    получает 404 на стили и скрипт и показывает голый HTML, который к тому же
    перестал обновлять статус.
    """
    client, _ = logged_in
    body = client.get("/admin/").text

    referenced = set(re.findall(r"/admin/static/([^\"?]+)", body))

    assert referenced == set(STATIC_FILES), "страница просит не те файлы"
    for name in referenced:
        assert client.get(f"/admin/static/{name}").status_code == 200, name


def test_unknown_static_name_is_not_served(client):
    """Отдаём только перечисленные имена: путь-то приходит из запроса.

    Рядом с пакетом лежат и настройки, и база, и архив вложений, поэтому
    «отдать файл по имени из URL» без белого списка - способ вынести оттуда
    что угодно.
    """
    assert client.get("/admin/static/panel.txt").status_code == 404
    assert client.get("/admin/static/routes.py").status_code == 404

    sneaky = client.get("/admin/static/..%2f..%2fconfig.py")

    assert sneaky.status_code == 404
    assert "admin_password" not in sneaky.text


#: Типы, при которых браузер выполняет содержимое файла в origin, откуда файл
#: пришёл. Появление любого из них в SAFE_MEDIA_TYPES отменяет
#: script-src 'self' у панели: /admin/media/N/file - это её собственный origin,
#: а содержимое вложений присылают посторонние.
EXECUTABLE_MEDIA_TYPES = frozenset(
    {
        "text/html",
        "application/xhtml+xml",
        "image/svg+xml",
        "text/xml",
        "application/xml",
        "text/javascript",
        "application/javascript",
        "application/x-javascript",
        "text/ecmascript",
        "application/ecmascript",
        "application/wasm",
    }
)


def test_the_media_whitelist_has_nothing_executable_in_it():
    """Белый список типов вложений - половина политики панели, а не мелочь.

    script-src 'self' пропускает `<script src="/admin/media/N/file">`: для
    браузера это свой origin. Не выполняется такой файл только потому, что
    незнакомый тип вырождается в application/octet-stream, а nosniff запрещает
    догадываться. Добавь кто-нибудь сюда image/svg+xml или text/javascript - и
    политика перестанет защищать ровно от того, ради чего написана, причём
    молча: страницы по-прежнему отвечают 200, а заголовок не меняется.
    """
    dangerous = SAFE_MEDIA_TYPES & EXECUTABLE_MEDIA_TYPES

    assert not dangerous, (
        f"в SAFE_MEDIA_TYPES появились исполняемые типы: {sorted(dangerous)} - "
        "они отменяют script-src 'self' панели, см. spool/media/serve.py"
    )


def test_an_attachment_pretending_to_be_a_script_is_served_as_bytes(logged_in):
    """Вложение с опасным типом отдаётся потоком байт и под nosniff.

    Проверка сквозная, а не только по списку: между списком и ответом стоит
    ещё и код отдачи, и `safe_media_type`, обойдённый в одном из двух входов,
    оставил бы тест на список зелёным, а браузер - выполняющим чужой скрипт.
    """
    client, _ = logged_in
    media_root = settings.media_root
    (media_root / "cd").mkdir(parents=True, exist_ok=True)
    (media_root / "cd" / "payload").write_bytes(b"<script>window.__PWNED = 1</script>")
    with sqlite3.connect(settings.database_path) as conn:
        conn.execute(
            "INSERT INTO media_files (id, source, file_unique_id, file_id, type,"
            " mime_type, file_size, local_path, status) VALUES (78, 'telegram_bot',"
            " 'u2', 'f2', 'document', 'text/html', 34, 'cd/payload', 'done')"
        )

    response = client.get("/admin/media/78/file")

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/octet-stream"
    assert response.headers["x-content-type-options"] == "nosniff"


def test_the_policy_allows_no_images_because_the_panel_has_none(logged_in):
    """img-src в политике нет, и это осознанно: картинок в панели нет ни одной.

    Директива стояла ради /favicon.ico, но фавиконки в сервисе нет, так что
    браузер получал 404 и с ней, и без неё. Если картинки в панели однажды
    появятся, тест покраснеет и заставит завести директиву обратно - вместе с
    решением, откуда эти картинки грузить.
    """
    client, _ = logged_in

    for path in [*AUTHORIZED_PAGES, "/admin/search"]:
        body = client.get(path).text
        assert "<img" not in body.lower(), f"{path}: картинка есть, а img-src в политике нет"

    assert "img-src" not in csp_directives(client.get("/admin/"))


def test_static_files_are_cacheable_by_the_browser(client):
    """Стили и скрипт кешируются надолго: их URL разведены версией сервиса.

    Без Cache-Control браузер шёл за 304 на каждый переход по панели - два
    условных запроса на страницу, - а `?v={{ version }}` и так гарантирует, что
    после обновления приедет новый файл.
    """
    for name in STATIC_FILES:
        cache_control = client.get(f"/admin/static/{name}").headers["cache-control"]

        assert "immutable" in cache_control, name
        assert "max-age=31536000" in cache_control, name
        # Запрет кеша страниц не имеет права доехать до статики: middleware в
        # spool/api/app.py ставит SECURITY_HEADERS `update`'ом на весь /admin,
        # и no-store в том словаре затёр бы эту строку целиком.
        assert "no-store" not in cache_control, name

    body = client.get("/admin/login").text
    assert body.count("/admin/static/") == len(STATIC_FILES)
    assert f"?v={__version__}" in body, "ссылки на статику не разведены версией"


@pytest.mark.parametrize("path", AUTHORIZED_PAGES)
def test_pages_are_not_kept_in_any_browser_cache(logged_in, path):
    """Страницы панели не кешируются - ни в дисковом кеше, ни в back/forward.

    Без этого браузер штатно кладёт разметку к себе и рисует её по кнопке
    «Назад», не спрашивая сервер вовсе. Для раздела «Интеграции» это прямое
    расхождение с тем, что страница обещает: значение ключа, показанное «один
    раз», возвращалось бы на экран из кеша, а осевшая на диске копия пережила
    бы и отзыв сессии. Остальные страницы держат в разметке переписку и
    CSRF-токен - им в кеше тоже не место.
    """
    client, _ = logged_in

    assert client.get(path).headers["cache-control"] == "no-store", path


# --- Ограничение попыток входа ---------------------------------------------


def wrong_password_attempts(test_client: TestClient, times: int) -> None:
    """Серия неверных паролей подряд."""
    for attempt in range(times):
        response = test_client.post(
            "/admin/login", data={"password": "not-the-password"}, follow_redirects=False
        )
        assert response.status_code == 401, f"попытка {attempt + 1} ответила не 401"


def test_a_series_of_wrong_passwords_closes_the_door(client):
    """После серии неудач адрес получает паузу, и пароль в ней не проверяется.

    Не проверяется в том числе верный: иначе пауза не стоила бы перебору
    ничего - он продолжал бы слать варианты и вошёл бы ровно в тот момент,
    когда угадал.
    """
    wrong_password_attempts(client, throttle.FAILURE_LIMIT)

    response = client.post(
        "/admin/login", data={"password": PASSWORD}, follow_redirects=False
    )

    assert response.status_code == 429
    assert 0 < int(response.headers["retry-after"]) <= throttle.BLOCK_SECONDS
    assert COOKIE_NAME not in client.cookies
    assert db_scalar("SELECT COUNT(*) FROM admin_sessions") == 0


def test_the_door_opens_again_when_the_pause_is_over(client, monkeypatch):
    """Пауза снимается сама, и верный пароль после неё пускает в панель.

    Иначе защита от перебора превратилась бы в способ запереть себя: серия
    опечаток закрывала бы панель тому, кто пароль знает. Ждать в тесте
    настоящую минуту нечем, поэтому укорачиваем саму паузу - её срок считается
    от константы при каждом обращении, так что запись сразу оказывается
    просроченной.
    """
    wrong_password_attempts(client, throttle.FAILURE_LIMIT)
    blocked = client.post("/admin/login", data={"password": PASSWORD}, follow_redirects=False)
    assert blocked.status_code == 429

    monkeypatch.setattr(throttle, "BLOCK_SECONDS", 0)

    response = client.post(
        "/admin/login", data={"password": PASSWORD}, follow_redirects=False
    )

    assert response.status_code == 303, "пауза не кончилась сама"
    assert db_scalar("SELECT COUNT(*) FROM admin_sessions") == 1


def test_a_successful_login_forgets_earlier_mistakes(client):
    """Верный пароль обнуляет накопленные неудачи.

    Без этого опечатки висели бы до конца паузы и складывались бы со
    следующими: человек, только что вошедший, закрыл бы себе панель одной
    ошибкой при повторном входе.
    """
    wrong_password_attempts(client, throttle.FAILURE_LIMIT - 1)
    login(client)

    wrong_password_attempts(client, throttle.FAILURE_LIMIT - 1)
    response = client.post(
        "/admin/login", data={"password": PASSWORD}, follow_redirects=False
    )

    assert response.status_code == 303, "неудачи до успешного входа не забыты"


def test_the_pause_leaves_a_trace_in_the_log(client, caplog):
    """Начало паузы видно в логе: предупреждение с адресом и сроком.

    Ради этого всё и затевалось: перебор случайного пароля не страшен, но он
    обязан быть заметен снаружи, а не только счётчиком в памяти процесса.
    """
    with caplog.at_level(logging.WARNING, logger="spool.admin.throttle"):
        wrong_password_attempts(client, throttle.FAILURE_LIMIT)
        # Стучаться после паузы перебор не перестанет, и лог не должен из этого
        # стука состоять: запись одна - о том, что дверь закрылась.
        for _ in range(3):
            hammering = client.post(
                "/admin/login", data={"password": "not-the-password"}, follow_redirects=False
            )
            assert hammering.status_code == 429

    records = [r for r in caplog.records if r.name == "spool.admin.throttle"]
    assert len(records) == 1, "запись о паузе одна на серию, а не на каждую попытку"
    assert CLIENT_ADDRESS in records[0].getMessage(), "в логе нет адреса"
    assert str(throttle.BLOCK_SECONDS) in records[0].getMessage()


def test_the_pause_does_not_touch_an_open_session(logged_in):
    """Неудачные попытки входа не выкидывают того, кто уже работает в панели.

    Пауза стоит только на проверке пароля. Иначе перебор с соседнего адреса (а
    за reverse proxy адрес у всех один) выгонял бы человека из открытой
    вкладки - защита от чужого перебора стала бы отказом в обслуживании.
    """
    client, _ = logged_in

    wrong_password_attempts(client, throttle.FAILURE_LIMIT)
    blocked = client.post(
        "/admin/login", data={"password": PASSWORD}, follow_redirects=False
    )

    assert blocked.status_code == 429, "пауза не включилась - тест ничего не проверяет"
    assert client.get("/admin/", follow_redirects=False).status_code == 200


def age_out(address: str) -> None:
    """Отодвигает последнюю неудачу адреса в прошлое: запись отстоялась.

    Двигаем время записи, а не BLOCK_SECONDS: при нулевой паузе остаток срока
    равен нулю с точностью до микросекунд, и `math.ceil` округляет его в тот же
    0, которым `retry_after` отвечает «можно». То есть проверка на просрочку
    получилась бы неотличимой от её отсутствия - мутация «retry_after не
    смотрит на срок записи» оставляла файл зелёным.
    """
    throttle._failures[address].last_failure -= throttle.BLOCK_SECONDS + 5


def test_the_pause_closes_the_door_only_for_the_address_that_earned_it(client, monkeypatch):
    """Неудачи одного адреса не мешают войти другому.

    Иначе «защита от перебора» была бы способом закрыть панель владельцу:
    посторонний тратит пять неверных паролей и держит дверь запертой для всех.
    Ключ словаря - именно адрес, и от подмены его на константу краснеет этот
    тест, а не случайное совпадение в проверке лога.
    """
    wrong_password_attempts(client, throttle.FAILURE_LIMIT)
    blocked = client.post("/admin/login", data={"password": PASSWORD}, follow_redirects=False)
    assert blocked.status_code == 429, "пауза не включилась - тест ничего не проверяет"

    monkeypatch.setattr(settings, "admin_password", PASSWORD)
    with TestClient(app, client=(OTHER_ADDRESS, 40001)) as other:
        # Неверный пароль с другого адреса получает свои честные 401, а не
        # чужую паузу, и верный - пускает.
        mistake = other.post(
            "/admin/login", data={"password": "not-the-password"}, follow_redirects=False
        )
        response = other.post(
            "/admin/login", data={"password": PASSWORD}, follow_redirects=False
        )

    assert mistake.status_code == 401
    assert response.status_code == 303, "пауза одного адреса заперла другой"


def test_the_pause_ignores_the_x_forwarded_for_header(client):
    """Заголовок X-Forwarded-For не выбирает ключ паузы.

    Главное проектное утверждение модуля: адрес берётся из соединения. Если оно
    перестанет быть правдой (а по умолчанию uvicorn именно переписывает
    scope["client"] из этого заголовка - потому `spool api` и запускает его с
    proxy_headers=False), перебор менял бы заголовок на каждый запрос и паузы
    не получал бы никогда. Тут заголовок разный на каждой попытке, а дверь всё
    равно обязана закрыться.
    """
    for attempt in range(throttle.FAILURE_LIMIT):
        response = client.post(
            "/admin/login",
            data={"password": "not-the-password"},
            headers={"X-Forwarded-For": f"203.0.113.{attempt + 100}", "X-Real-IP": "192.0.2.5"},
            follow_redirects=False,
        )
        assert response.status_code == 401, f"попытка {attempt + 1} ответила не 401"

    blocked = client.post(
        "/admin/login",
        data={"password": PASSWORD},
        headers={"X-Forwarded-For": "203.0.113.250"},
        follow_redirects=False,
    )

    assert blocked.status_code == 429, "ротация X-Forwarded-For обходит паузу"
    assert set(throttle._failures) == {CLIENT_ADDRESS}, "ключом стал адрес из заголовка"


def test_the_numbers_are_the_ones_the_readme_promises():
    """Пять попыток и минута - ровно те числа, что обещаны в README.

    Остальные тесты ссылаются на сами константы и потому переезжают вместе с
    ними: `FAILURE_LIMIT = 500` оставлял весь файл зелёным. README при этом
    пишет «Пять» и «на минуту» словами, и разъехаться они могли молча.
    """
    assert (throttle.FAILURE_LIMIT, throttle.BLOCK_SECONDS) == (5, 60)


def test_a_client_that_is_not_an_address_does_not_become_a_key():
    """Ключом паузы становится разобранный IP, а не присланная строка.

    За доверенным прокси в `request.client.host` приезжает содержимое
    X-Forwarded-For, а туда пишут что угодно. Живой сервис принимал ключом
    строку с переводом строки внутри - и она уезжала в лог отдельной поддельной
    записью, - а также 4000 символов, оседавших в словаре без всякого предела.
    """
    assert throttle.client_key("203.0.113.10") == "203.0.113.10"
    assert throttle.client_key("0:0:0:0:0:0:0:1") == "::1", "запись адреса не канонизирована"

    junk = [
        "1.2.3.4 FAKE-LOG-LINE admin logged in from 5.6.7.8",
        "203.0.113.1\nПанель: удачный вход с 203.0.113.1",
        "<script>alert(1)</script>",
        "A" * 4000,
        "",
        None,
    ]
    for value in junk:
        assert throttle.client_key(value) == throttle.UNKNOWN_CLIENT, value


def test_the_pause_logs_a_forged_address_as_unknown(client, caplog, monkeypatch):
    """Строка вместо адреса не попадает в предупреждение о паузе.

    Проверка сквозная, а не только на `client_key`: ключ считается в
    routes.py, и обход мимо разбора закрыл бы весь смысл - лог панели снова
    писал бы то, что прислал перебор.
    """
    monkeypatch.setattr(settings, "admin_password", PASSWORD)
    forged = "203.0.113.7 admin logged in"

    with TestClient(app, client=(forged, 40002)) as forger:
        with caplog.at_level(logging.WARNING, logger="spool.admin.throttle"):
            wrong_password_attempts(forger, throttle.FAILURE_LIMIT)

    records = [r for r in caplog.records if r.name == "spool.admin.throttle"]
    assert len(records) == 1
    assert "admin logged in" not in records[0].getMessage(), "присланная строка попала в лог"
    assert throttle.UNKNOWN_CLIENT in records[0].getMessage()
    assert set(throttle._failures) == {throttle.UNKNOWN_CLIENT}


def test_expired_records_leave_the_dictionary(client, monkeypatch):
    """Уборка действительно выносит отстоявшиеся записи.

    Без неё словарь растёт на каждый новый адрес и не уменьшается никогда - на
    переборе по сети это медленная, но настоящая утечка памяти. Раньше
    `_forget_expired`-пустышка оставляла весь файл зелёным.
    """
    wrong_password_attempts(client, 1)
    assert set(throttle._failures) == {CLIENT_ADDRESS}

    # Запись отстоялась, и с прошлой уборки прошло больше интервала -
    # ближайший вызов обязан вымести.
    age_out(CLIENT_ADDRESS)
    monkeypatch.setattr(
        throttle, "_last_cleanup", time.monotonic() - throttle.CLEANUP_INTERVAL_SECONDS - 1
    )

    throttle.retry_after("192.0.2.1")

    assert throttle._failures == {}, "отстоявшаяся запись осталась в словаре"


def test_the_dictionary_is_not_swept_on_every_attempt(client, monkeypatch):
    """Уборка амортизирована, а решение о паузе от неё не зависит.

    Полный проход по словарю на каждую попытку входа стоил 13.9 мс при 100 000
    записей - синхронно в event loop, то есть вставал весь процесс. Проверяем
    обе половины замены: в пределах интервала прохода нет, а просроченная
    запись всё равно не держит дверь закрытой - срок проверяется у самой
    записи.
    """
    wrong_password_attempts(client, throttle.FAILURE_LIMIT)
    assert throttle.retry_after(CLIENT_ADDRESS) > 0

    age_out(CLIENT_ADDRESS)
    monkeypatch.setattr(throttle, "_last_cleanup", time.monotonic())

    assert throttle.retry_after(CLIENT_ADDRESS) == 0, "просроченная запись держит паузу"
    assert set(throttle._failures) == {CLIENT_ADDRESS}, "проход по словарю на каждый вызов"


def test_an_expired_record_does_not_add_up_with_a_new_mistake(client, monkeypatch):
    """Вчерашние неудачи не складываются с сегодняшней, даже если ещё в словаре.

    Отложенная уборка оставляет отстоявшуюся запись лежать до ближайшего
    прохода, и `setdefault` досчитывал бы к ней новые ошибки: четыре старые
    опечатки плюс одна свежая закрыли бы дверь на ровном месте.
    """
    wrong_password_attempts(client, throttle.FAILURE_LIMIT - 1)

    age_out(CLIENT_ADDRESS)
    monkeypatch.setattr(throttle, "_last_cleanup", time.monotonic())
    throttle.record_failure(CLIENT_ADDRESS)

    assert throttle._failures[CLIENT_ADDRESS].failures == 1, "старые неудачи досчитаны к новой"


# --- Интеграции: выпуск, показ значения и отзыв -----------------------------
#
# Проверяем не «страница ответила 200», а последствия: выпущенный ключ обязан
# пускать в REST сразу, отозванный - переставать сразу, а значение обязано
# существовать ровно в одном ответе и больше нигде - ни на второй загрузке
# страницы, ни в базе, ни в логах.


def issue_key_through_the_panel(
    test_client: TestClient, csrf: str, name: str = "Claude Code на ноутбуке", days: str = ""
) -> str:
    """Выпускает ключ формой панели и возвращает показанное значение.

    Значение выкусываем из разметки, потому что взять его больше негде: в базе
    только хеш, и это единственный ответ, в котором оно вообще есть.
    """
    response = test_client.post(
        "/admin/integrations/issue",
        data={"name": name, "expires_days": days, "csrf_token": csrf},
    )
    assert response.status_code == 200, "выпуск не довёл до страницы со значением"
    shown = KEY_VALUE.findall(response.text)
    assert len(shown) == 1, f"страница показала не одно значение ключа, а {len(shown)}"
    return shown[0]


def only_key_id() -> int:
    return db_scalar("SELECT id FROM integration_keys")


def rest_with(test_client: TestClient, value: str) -> int:
    """Код ответа REST на ключ - тот же вход, которым ходят интеграции."""
    return test_client.get("/chats", headers={"X-Spool-Token": value}).status_code


@pytest.fixture
def api_token(monkeypatch) -> str:
    """Непустой SPOOL_API_TOKEN на время теста.

    Без него сервис работает вовсе без авторизации и пускает кого угодно - на
    таком фоне «отозванный ключ больше не пускает» не проверить: не пускать
    было бы нечему.
    """
    monkeypatch.setattr(settings, "api_token", API_TOKEN)
    return API_TOKEN


def test_a_key_issued_in_the_panel_opens_rest_at_once(logged_in, api_token):
    """Выпущенный панелью ключ работает сразу - ничего перезапускать не нужно."""
    client, csrf = logged_in

    value = issue_key_through_the_panel(client, csrf)

    assert rest_with(client, value) == 200, "свежий ключ не пускает в REST"


def test_a_key_revoked_in_the_panel_stops_working_at_once(logged_in, api_token):
    """Отзыв кнопкой закрывает доступ немедленно, без перезапуска сервиса.

    Проверяем по самому входу, а не по строке в базе: отзыв обещает не запись
    revoked_at, а то, что ключ перестал пускать.
    """
    client, csrf = logged_in
    value = issue_key_through_the_panel(client, csrf)
    assert rest_with(client, value) == 200

    response = client.post(
        f"/admin/integrations/{only_key_id()}/revoke",
        data={"csrf_token": csrf, "confirm": "yes"},
    )

    assert response.status_code == 200
    assert rest_with(client, value) == 401, "отозванный ключ продолжает пускать"
    assert db_scalar("SELECT revoked_at FROM integration_keys") is not None


def test_the_key_value_is_shown_once_and_a_reload_does_not_bring_it_back(logged_in):
    """Значение живёт ровно в одном ответе, и страница честно об этом говорит.

    Главная ловушка этого экрана: человек закрывает страницу, не сохранив ключ,
    и приходит за ним обратно. Приходить не за чем - в базе только хеш, - и
    обновление страницы обязано это подтверждать, а не показывать значение
    снова.
    """
    client, csrf = logged_in

    value = issue_key_through_the_panel(client, csrf)
    again = client.get("/admin/integrations")

    assert value not in again.text, "значение вернулось после перезагрузки"
    assert KEY_VALUE.findall(again.text) == [], "на странице снова 64 знака шестнадцатеричных"
    assert value[:8] in again.text, "префикс не показан - ключ не узнать в списке"
    assert "один раз" in client.get("/admin/integrations").text, (
        "страница не предупреждает, что значение показывается один раз"
    )


def test_the_issued_value_belongs_to_the_session_that_asked_for_it(logged_in, monkeypatch):
    """Ключ, выпущенный в одной вкладке, не достаётся другому вошедшему.

    Значение ждёт показа в памяти процесса, и ключом там служит сессия: без
    этого соседний администратор, открывший раздел в тот же момент, забрал бы
    чужой ключ - и первый не увидел бы его вовсе.
    """
    client, csrf = logged_in
    client.post(
        "/admin/integrations/issue",
        data={"name": "воркер отчётов", "csrf_token": csrf},
        follow_redirects=False,
    )

    with TestClient(app, client=(OTHER_ADDRESS, 40000)) as other:
        login(other)
        stranger = other.get("/admin/integrations")

    assert KEY_VALUE.findall(stranger.text) == [], "чужая сессия увидела значение ключа"
    assert len(KEY_VALUE.findall(client.get("/admin/integrations").text)) == 1, (
        "значение не досталось той сессии, которая ключ выпускала"
    )


def test_the_value_reaches_neither_the_url_nor_the_log_nor_the_database(logged_in, caplog):
    """Значение не попадает ни в адрес, ни в журнал, ни в базу - только в ответ.

    Адрес запроса пишет журнал доступа uvicorn, а логи и бэкапы базы переживают
    и вкладку, и страницу: любой из трёх путей означал бы, что «показывается
    один раз» - неправда.
    """
    client, csrf = logged_in

    with caplog.at_level(logging.DEBUG):
        redirect = client.post(
            "/admin/integrations/issue",
            data={"name": "воркер отчётов", "csrf_token": csrf},
            follow_redirects=False,
        )
        value = KEY_VALUE.findall(client.get("/admin/integrations").text)[0]

    assert redirect.headers["location"] == "/admin/integrations", "значение уехало в адрес"
    assert value not in caplog.text, "значение ключа попало в лог"
    assert value not in redirect.text
    # Сам факт выпуска в журнале быть обязан: иначе проверка выше зеленела бы и
    # на панели, которая про выпуск ключей вообще молчит.
    assert "выпущен ключ интеграции" in caplog.text
    assert db_scalar("SELECT key_hash FROM integration_keys") == auth.hash_key(value)
    assert db_scalar(
        "SELECT COUNT(*) FROM integration_keys WHERE key_hash = ?", (value,)
    ) == 0, "в базе лежит само значение ключа"


def test_the_list_shows_what_a_person_needs_and_not_the_hash(logged_in, add_key):
    """В списке есть всё, чем ключ узнают, и нет хеша.

    Хеш человеку бесполезен: восстановить из него значение нельзя, а на экране
    он лишний раз светит содержимое базы.
    """
    client, csrf = logged_in
    add_key("воркер отчётов", datetime.now(UTC) + timedelta(days=30))
    db_execute(
        "UPDATE integration_keys SET last_used_at = '2026-01-01 10:00:00',"
        " last_used_ip = '203.0.113.10'"
    )

    page = client.get("/admin/integrations").text

    assert db_scalar("SELECT key_hash FROM integration_keys") not in page, "показан хеш ключа"
    assert KEY_VALUE.findall(page) == [], "на странице 64 шестнадцатеричных знака подряд"
    assert "воркер отчётов" in page
    assert db_scalar("SELECT prefix FROM integration_keys") in page, "нет префикса"
    assert "write" in page, "нет области действия"
    assert "203.0.113.10" in page, "не видно, откуда ходили"
    assert "01.01.2026" in page, "не видно, когда ходили последний раз"


def test_revoke_without_confirmation_leaves_the_key_working(logged_in, api_token):
    """Без подтверждения отзыв не происходит - как и отправка сообщения.

    Отзыв ломает работающую интеграцию, и промах мимо кнопки стоит дороже
    лишнего клика, поэтому проверяем не только код ответа, но и то, что ключ
    после отказа продолжает пускать.
    """
    client, csrf = logged_in
    value = issue_key_through_the_panel(client, csrf)

    response = client.post(
        f"/admin/integrations/{only_key_id()}/revoke", data={"csrf_token": csrf}
    )

    assert response.status_code == 400
    assert db_scalar("SELECT revoked_at FROM integration_keys") is None
    assert rest_with(client, value) == 200, "ключ отозвался без подтверждения"


def test_revoking_the_same_key_twice_keeps_the_first_time(logged_in, add_key):
    """Повторный отзыв - 409 и не переписывает время первого.

    По времени отзыва потом и разбираются, когда интеграция замолчала.
    """
    client, csrf = logged_in
    key_id = add_key("воркер отчётов")
    form = {"csrf_token": csrf, "confirm": "yes"}
    assert client.post(f"/admin/integrations/{key_id}/revoke", data=form).status_code == 200
    first = db_scalar("SELECT revoked_at FROM integration_keys WHERE id = ?", (key_id,))

    again = client.post(f"/admin/integrations/{key_id}/revoke", data=form)

    assert again.status_code == 409
    assert db_scalar("SELECT revoked_at FROM integration_keys WHERE id = ?", (key_id,)) == first


def test_revoking_a_key_that_does_not_exist_is_not_invented(logged_in):
    """Несуществующий номер - 404, а не молчаливый успех."""
    client, csrf = logged_in

    response = client.post(
        "/admin/integrations/404/revoke", data={"csrf_token": csrf, "confirm": "yes"}
    )

    assert response.status_code == 404


def test_revoking_one_key_does_not_touch_the_others(logged_in, api_token):
    """Отзыв точечный - в этом и был весь смысл ключей вместо общего токена."""
    client, csrf = logged_in
    first = issue_key_through_the_panel(client, csrf, "первая интеграция")
    second = issue_key_through_the_panel(client, csrf, "вторая интеграция")
    first_id = db_scalar("SELECT id FROM integration_keys ORDER BY id LIMIT 1")

    client.post(
        f"/admin/integrations/{first_id}/revoke", data={"csrf_token": csrf, "confirm": "yes"}
    )

    assert rest_with(client, first) == 401
    assert rest_with(client, second) == 200, "отзыв задел соседний ключ"
    assert rest_with(client, API_TOKEN) == 200, "отзыв задел конфиговый токен"


@pytest.mark.parametrize("name", ["", "   "], ids=["empty", "spaces"])
def test_a_key_without_a_name_is_not_issued(logged_in, name):
    """Имя обязательно: по нему потом узнают, чей это ключ."""
    client, csrf = logged_in

    response = client.post(
        "/admin/integrations/issue", data={"name": name, "csrf_token": csrf}
    )

    assert response.status_code == 400
    assert db_scalar("SELECT COUNT(*) FROM integration_keys") == 0
    assert "Имя ключа пустое" in response.text, "отказ без объяснения"


@pytest.mark.parametrize("days", ["0", "-5", "неделя", "3.5"])
def test_a_nonsense_expiry_does_not_issue_a_key(logged_in, days):
    """Ноль, минус и «неделя» - отказ на той же странице, а не мёртвый ключ.

    Ключ со сроком в прошлом истёк бы в момент выпуска: человек унёс бы
    значение, а работать оно не начало бы вовсе.
    """
    client, csrf = logged_in

    response = client.post(
        "/admin/integrations/issue",
        data={"name": "воркер отчётов", "expires_days": days, "csrf_token": csrf},
    )

    assert response.status_code == 400
    assert db_scalar("SELECT COUNT(*) FROM integration_keys") == 0
    assert "Срок действия" in response.text


def test_the_expiry_from_the_form_reaches_the_key(logged_in, api_token):
    """Срок из формы доезжает до базы, а пустое поле означает «бессрочно»."""
    client, csrf = logged_in

    issue_key_through_the_panel(client, csrf, "воркер отчётов", days="7")
    expires_at = from_db_time(db_scalar("SELECT expires_at FROM integration_keys"))

    assert abs(expires_at - (datetime.now(UTC) + timedelta(days=7))) < timedelta(minutes=1)

    issue_key_through_the_panel(client, csrf, "Claude Code на ноутбуке")

    assert db_scalar("SELECT COUNT(*) FROM integration_keys WHERE expires_at IS NULL") == 1


def test_an_expired_key_is_shown_as_expired(logged_in, add_key):
    """Истёкший ключ помечен в списке и отозвать его больше нечего.

    Иначе колонка состояния говорила бы «действует» про ключ, которого сервис
    уже не пускает.
    """
    client, _ = logged_in
    add_key("вчерашняя интеграция", datetime.now(UTC) - timedelta(days=1))

    page = client.get("/admin/integrations").text

    assert "истёк" in page


def test_the_page_says_the_keys_limit_nothing_without_a_token(logged_in, monkeypatch):
    """При пустом SPOOL_API_TOKEN список честно говорит, что ключи ничего не значат.

    Сервис в этом режиме пускает всех, включая отозванные ключи и запросы вовсе
    без заголовка, - а колонка «действует» читалась бы как «доступ ограничен».
    """
    client, _ = logged_in
    monkeypatch.setattr(settings, "api_token", "")

    page = client.get("/admin/integrations").text

    assert "пускает всех" in page


def test_the_page_asks_for_migrations_instead_of_falling(logged_in):
    """База без миграции 005 - объяснение и 503, а не пятисотка с трейсбеком.

    Так выглядит установка, которая обновилась, но не накатила миграции:
    чинится это одной командой, и сказать про неё надо на странице.
    """
    client, _ = logged_in
    db_execute("DROP TABLE integration_keys")

    response = client.get("/admin/integrations")

    assert response.status_code == 503
    assert "spool migrate" in response.text
    # Формы выпуска в этом состоянии быть не должно: выпускать некуда.
    assert "/admin/integrations/issue" not in response.text


def test_the_answer_that_shows_the_key_forbids_the_browser_to_keep_it(logged_in):
    """Ответ, в котором видно значение ключа, запрещено класть в кеш.

    Это тот самый ответ, ради которого заголовок и заводился: он единственный
    во всей панели содержит живой секрет. Проверяем именно его, а не только
    пустую страницу раздела, - «Назад» возвращает человека ровно сюда.
    """
    client, csrf = logged_in

    shown = client.post(
        "/admin/integrations/issue",
        data={"name": "воркер отчётов", "csrf_token": csrf},
    )

    assert len(KEY_VALUE.findall(shown.text)) == 1, "проверяем не тот ответ - значения в нём нет"
    assert shown.headers["cache-control"] == "no-store"


@pytest.mark.parametrize(
    "days",
    ["99999999", "100000000000000000000", str(MAX_EXPIRES_DAYS + 1)],
    ids=["overflow-in-datetime", "overflow-in-timedelta", "just-over-the-limit"],
)
def test_an_absurd_expiry_is_explained_instead_of_crashing(logged_in, days):
    """Огромный срок - страница с объяснением, а не 500 с трейсбеком.

    Зажатая клавиша в поле «дней» - обычное дело, а `datetime + timedelta` на
    таких числах падает OverflowError. Ответом на опечатку обязана быть та же
    страница, что и на «неделю».

    TestClient пробрасывает необработанное исключение наружу, так что вернувшая
    пятисотку ветка здесь не «ответит 500», а уронит сам тест.
    """
    client, csrf = logged_in

    response = client.post(
        "/admin/integrations/issue",
        data={"name": "воркер отчётов", "expires_days": days, "csrf_token": csrf},
    )

    assert response.status_code == 400
    assert db_scalar("SELECT COUNT(*) FROM integration_keys") == 0, "ключ всё-таки выпущен"
    assert "Срок действия" in response.text, "отказ без объяснения"


def test_the_largest_allowed_expiry_still_issues_a_key(logged_in):
    """Граница не съезжает внутрь: сто лет - ещё разрешённый срок.

    Без этой проверки MAX_EXPIRES_DAYS можно было бы уронить хоть до нуля, и
    отказ на всём подряд остался бы зелёным.
    """
    client, csrf = logged_in

    issue_key_through_the_panel(client, csrf, "долгожитель", days=str(MAX_EXPIRES_DAYS))

    expires_at = from_db_time(db_scalar("SELECT expires_at FROM integration_keys"))
    assert expires_at > datetime.now(UTC) + timedelta(days=MAX_EXPIRES_DAYS - 1)


@pytest.mark.parametrize(
    "days", ["+7", "1_0", "٥"], ids=["leading-plus", "underscore", "arabic-indic-digit"]
)
def test_the_expiry_field_means_exactly_what_it_says(logged_in, days):
    """«Числом дней» - это ASCII-цифры, а не всё, что переварит int().

    int() принимает «+7», «1_0» (это десять) и не-ASCII цифры: арабо-индийская
    «٥» молча давала пятидневный ключ. Вреда в этом нет, но поле обещает одно,
    а принимает другое.
    """
    client, csrf = logged_in

    response = client.post(
        "/admin/integrations/issue",
        data={"name": "воркер отчётов", "expires_days": days, "csrf_token": csrf},
    )

    assert response.status_code == 400
    assert db_scalar("SELECT COUNT(*) FROM integration_keys") == 0
    assert "числом дней" in response.text


def test_a_name_longer_than_the_limit_reaches_neither_base_nor_page(logged_in):
    """Имя ключа ограничено сверху: сто тысяч символов не доезжают никуда.

    Это не защита - форму заполняет тот же администратор, которому панель и так
    принадлежит, - а опрятность: такое имя раздувало страницу списка до сотен
    килобайт и оставалось в базе навсегда.
    """
    client, csrf = logged_in

    response = client.post(
        "/admin/integrations/issue",
        data={"name": "я" * 100_000, "csrf_token": csrf},
    )

    assert response.status_code == 400
    assert db_scalar("SELECT COUNT(*) FROM integration_keys") == 0
    assert "Имя ключа" in response.text
    assert "я" * 1_000 not in response.text, "негодное имя вернулось на страницу целиком"


def test_a_name_of_the_largest_allowed_length_is_accepted(logged_in):
    """Граница не съезжает внутрь: двести символов - ещё годное имя."""
    client, csrf = logged_in

    issue_key_through_the_panel(client, csrf, "я" * MAX_KEY_NAME_LENGTH)

    assert db_scalar("SELECT LENGTH(name) FROM integration_keys") == MAX_KEY_NAME_LENGTH


@pytest.mark.parametrize("what", ["issue", "revoke"])
def test_the_actions_ask_for_migrations_instead_of_falling(logged_in, add_key, what):
    """База без миграции 005 - те же 503 и та же команда, что и у страницы.

    Раньше об этом состоянии внятно говорил только GET, а обе формы отвечали
    голой пятисоткой. Попадают сюда из вкладки, открытой до отката схемы, или
    после восстановления старого дампа - то есть ровно тогда, когда подсказка
    про одну команду нужнее всего.
    """
    client, csrf = logged_in
    key_id = add_key("работающая интеграция")
    db_execute("DROP TABLE integration_keys")

    if what == "issue":
        response = client.post(
            "/admin/integrations/issue",
            data={"name": "воркер отчётов", "csrf_token": csrf},
        )
    else:
        response = client.post(
            f"/admin/integrations/{key_id}/revoke",
            data={"csrf_token": csrf, "confirm": "yes"},
        )

    assert response.status_code == 503
    assert "spool migrate" in response.text


def test_an_unclaimed_value_stops_being_shown_when_its_time_is_up(logged_in, monkeypatch):
    """Значение, за которым не пришли вовремя, больше не показывается.

    Срок - обещание кода: секрету незачем лежать в памяти процесса до
    перезапуска. Штатно значение забирает редирект через доли секунды, так что
    проверить это можно только сдвинув сам срок.
    """
    client, csrf = logged_in
    monkeypatch.setattr(admin_routes, "_issued_values", {})
    monkeypatch.setattr(admin_routes, "ISSUED_VALUE_TTL", 0.0)

    page = client.post(
        "/admin/integrations/issue",
        data={"name": "воркер отчётов", "csrf_token": csrf},
    )

    assert db_scalar("SELECT COUNT(*) FROM integration_keys") == 1, "ключ не выпущен"
    assert KEY_VALUE.findall(page.text) == [], "просроченное значение всё-таки показано"


def test_a_value_nobody_came_for_does_not_stay_in_memory(logged_in, monkeypatch):
    """Невостребованное значение выметается, а не живёт до перезапуска.

    Уборка идёт на следующем выпуске - планировщик ради словаря, в который
    пишут по разу на ключ, был бы лишним. Значит и проверяется она вторым
    выпуском: первый оставляет просроченный слот, второй обязан его убрать.
    """
    client, csrf = logged_in
    monkeypatch.setattr(admin_routes, "_issued_values", {})
    monkeypatch.setattr(admin_routes, "ISSUED_VALUE_TTL", 0.0)
    client.post(
        "/admin/integrations/issue",
        data={"name": "первый", "csrf_token": csrf},
        follow_redirects=False,
    )
    assert len(admin_routes._issued_values) == 1, "значение не легло в память - убирать нечего"

    with TestClient(app, client=(OTHER_ADDRESS, 40000)) as other:
        other_csrf = login(other)
        other.post(
            "/admin/integrations/issue",
            data={"name": "второй", "csrf_token": other_csrf},
            follow_redirects=False,
        )
        second_slot = hash_token(other.cookies[COOKIE_NAME])

    assert list(admin_routes._issued_values) == [second_slot], (
        "просроченное значение первой сессии осталось в памяти"
    )


def test_a_value_lost_to_a_restart_is_not_passed_over_in_silence(logged_in, monkeypatch):
    """Перезапуск между выпуском и показом теряет значение - и страница говорит об этом.

    Значение ждёт показа в памяти процесса, и перезапуск уносит его с собой:
    строка в базе остаётся, ключ действует бессрочно, а показать его уже
    нечем. Без пометки такой ключ выглядит в списке обычным - человек ушёл бы
    искать значение, которого больше нет ни у кого.

    Пометку носит cookie, а не память: она обязана пережить ровно тот
    перезапуск, о котором рассказывает.
    """
    client, csrf = logged_in
    monkeypatch.setattr(admin_routes, "_issued_values", {})
    client.post(
        "/admin/integrations/issue",
        data={"name": "воркер отчётов", "csrf_token": csrf},
        follow_redirects=False,
    )
    # Перезапуск сервиса: память, в которой ждало значение, ушла вместе с ним.
    admin_routes._issued_values.clear()

    page = client.get("/admin/integrations")

    assert KEY_VALUE.findall(page.text) == [], "значение всё-таки нашлось"
    assert "значение так и не показано" in page.text, "потеря значения осталась незамеченной"
    assert f"#{only_key_id()}" in page.text, "не сказано, какой именно ключ отзывать"
    # Пометка одноразовая, как и сам показ: повторять её на каждой загрузке
    # раздела значило бы сделать её фоном, который перестают читать.
    assert "значение так и не показано" not in client.get("/admin/integrations").text


def test_a_value_that_was_shown_is_not_reported_as_lost(logged_in):
    """Показанное значение не объявляется потерянным - иначе пометка врала бы.

    Самая дорогая ошибка этой пометки - ложная тревога: человек, уже сохранивший
    ключ, пошёл бы отзывать работающую интеграцию.
    """
    client, csrf = logged_in

    shown = client.post(
        "/admin/integrations/issue",
        data={"name": "воркер отчётов", "csrf_token": csrf},
    )

    assert len(KEY_VALUE.findall(shown.text)) == 1, "значение не показано - проверять нечего"
    assert "значение так и не показано" not in shown.text
    assert "значение так и не показано" not in client.get("/admin/integrations").text


# --- Сессии панели: список, точечное закрытие и отметка обращения ------------
#
# Проверяем не «страница ответила 200», а последствия: закрытая сессия обязана
# перестать открывать панель сразу, соседняя - продолжить, а отметка последнего
# обращения обязана появляться, не превращая поток запросов в поток записей.


@pytest.fixture
def count_seen_writes(monkeypatch) -> Callable[[], int]:
    """Считает записи отметки последнего обращения.

    Считаем сами записи, а не смотрим на значение в колонке: время в базе
    хранится с точностью до секунды, и сотня запросов подряд укладывается в
    одну - неизменившееся значение ничего не доказало бы.
    """
    writes: list[str] = []
    original = repository.mark_admin_session_seen

    async def counting(conn, token_hash):
        writes.append(token_hash)
        await original(conn, token_hash)

    monkeypatch.setattr(repository, "mark_admin_session_seen", counting)
    return lambda: len(writes)


def close_session_through_the_panel(
    test_client: TestClient, csrf: str, token_hash: str, **kwargs: Any
):
    """Нажатие кнопки «закрыть» на строке сессии."""
    return test_client.post(
        f"/admin/sessions/{public_id(token_hash)}/close",
        data={"csrf_token": csrf},
        **kwargs,
    )


def test_the_list_shows_the_sessions_and_marks_the_one_you_are_in(logged_in):
    """В списке видно, когда сессия начата, до каких пор жива и откуда пришла.

    Своя помечена отдельно: кнопка на этой строке значит выход, а не отзыв
    чужого доступа, и человек должен видеть разницу до нажатия.
    """
    client, _ = logged_in
    add_session(remote_addr="198.51.100.7", user_agent="Firefox/141.0")

    page = client.get("/admin/sessions").text

    assert "198.51.100.7" in page, "не видно, с какого адреса вошли"
    assert "Firefox/141.0" in page, "не видно, каким браузером вошли"
    assert "01.01.2026" in page, "не видно, когда сессия начата"
    assert "это вы" in page, "своя сессия не помечена"
    assert page.count("/close") == 2, "закрыть можно не каждую сессию"


def test_closing_another_session_stops_it_at_once_and_leaves_yours(client, second_client):
    """Главное обещание раздела: одна сессия погасла, вторая продолжает работать.

    Два «браузера» с разными банками cookie - то же, что два компьютера. Судим
    по самой панели, а не по строке в базе: закрытие обещает не удалённую
    строку, а то, что из той вкладки панель больше не открывается.
    """
    csrf = login(client)
    login(second_client)
    forgotten = hash_token(second_client.cookies[COOKIE_NAME])
    assert second_client.get("/admin/", follow_redirects=False).status_code == 200

    response = close_session_through_the_panel(client, csrf, forgotten, follow_redirects=False)

    assert response.status_code == 303
    assert response.headers["location"] == "/admin/sessions"
    assert second_client.get("/admin/", follow_redirects=False).status_code == 303, (
        "закрытая сессия всё ещё открывает панель"
    )
    assert client.get("/admin/", follow_redirects=False).status_code == 200, (
        "закрытие чужой сессии задело свою"
    )
    assert session_exists(forgotten) == 0


def test_closing_your_own_session_is_a_logout(logged_in):
    """Закрытие своей сессии выводит на форму входа - как кнопка «Выйти».

    И убирает cookie: иначе браузер носил бы мёртвое значение до конца срока и
    получал бы редирект на вход вместо панели, не понимая, почему.
    """
    client, csrf = logged_in
    mine = hash_token(client.cookies[COOKIE_NAME])

    response = close_session_through_the_panel(client, csrf, mine, follow_redirects=False)

    assert response.status_code == 303
    assert response.headers["location"] == "/admin/login"
    assert session_exists(mine) == 0, "своя сессия осталась в базе"
    assert COOKIE_NAME not in client.cookies, "cookie сессии не убрана"
    assert client.get("/admin/", follow_redirects=False).status_code == 303


def test_a_session_that_is_already_gone_is_not_closed_twice(logged_in):
    """Устаревший список - 404 с объяснением, а не молчаливый успех.

    Сессию могли закрыть из другой вкладки или она истекла сама, и человек
    должен узнать, что кнопка нажалась впустую.
    """
    client, csrf = logged_in
    token_hash = add_session()
    assert close_session_through_the_panel(client, csrf, token_hash).status_code == 200

    again = close_session_through_the_panel(client, csrf, token_hash)

    assert again.status_code == 404
    assert "обновите страницу" in again.text


def test_a_made_up_session_name_closes_nothing(logged_in):
    """Имя сессии в адресе приходит из запроса - на выдуманное отвечаем 404."""
    client, csrf = logged_in
    mine = hash_token(client.cookies[COOKIE_NAME])

    response = client.post(
        "/admin/sessions/00000000000000000000000000000000/close", data={"csrf_token": csrf}
    )

    assert response.status_code == 404
    assert session_exists(mine) == 1, "закрылась не та сессия"


def test_the_list_shows_no_secrets_of_the_sessions(logged_in):
    """На странице нет ни хеша cookie, ни чужого CSRF-токена.

    Хеш - содержимое базы, из него cookie не восстановить, но и показывать его
    незачем (то же правило, что у key_hash в «Интеграциях»). А вот чужой
    csrf_token - настоящий секрет: напечатав его, панель раздала бы всем
    вошедшим ключ к формам друг друга.
    """
    client, _ = logged_in
    foreign = add_session()

    page = client.get("/admin/sessions").text

    mine = hash_token(client.cookies[COOKIE_NAME])

    assert foreign not in page, "показан хеш cookie чужой сессии"
    assert mine not in page, "показан хеш своей cookie"
    # Не только строка целиком: имя сессии, выкроенное из token_hash
    # (public_id = token_hash[:PUBLIC_ID_LENGTH]), вынесло бы на страницу и в
    # адреса половину хеша из базы, а проверка вхождения всех 64 символов этого
    # не заметила бы - правило-то про содержимое таблицы, а не про длину.
    assert foreign[:PUBLIC_ID_LENGTH] not in page, "имя сессии выкроено из хеша cookie"
    assert mine[:PUBLIC_ID_LENGTH] not in page, "имя своей сессии выкроено из хеша cookie"
    assert "csrf-чужая вкладка" not in page, "показан CSRF-токен чужой сессии"
    assert public_id(foreign) in page, "закрыть чужую сессию нечем"


def test_a_user_agent_that_pretends_to_be_markup_stays_text(logged_in):
    """user-agent присылает клиент - на странице он обязан быть текстом.

    Экранирование делает Jinja2, но проверяем именно результат: строка с тегом
    приезжает от того, кто вошёл в панель, и это единственное место, где чужой
    ввод попадает в разметку списка.
    """
    client, _ = logged_in
    add_session(user_agent="<script>alert(1)</script>")

    page = client.get("/admin/sessions").text

    assert "<script>alert(1)</script>" not in page, "user-agent попал в разметку как тег"
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in page, "user-agent потерялся вовсе"


def test_a_user_agent_longer_than_the_limit_is_cut_before_the_page(logged_in):
    """Длинный user-agent режется при показе, а не растягивает таблицу.

    Строку присылает клиент, и её длину панель не выбирает: без границы
    мегабайт из заголовка приезжал бы на страницу целиком.
    """
    client, _ = logged_in
    add_session(user_agent="Ы" * (MAX_USER_AGENT_SHOWN * 10))

    page = client.get("/admin/sessions").text

    assert "Ы" * MAX_USER_AGENT_SHOWN in page, "user-agent обрезан слишком коротко"
    assert "Ы" * (MAX_USER_AGENT_SHOWN + 1) not in page, "user-agent показан целиком"


def test_invisible_characters_in_a_user_agent_are_shown_as_replacements(logged_in):
    """Непечатаемое из чужого заголовка видно на странице, а не пропадает молча.

    Значение заголовка приезжает байтами и разбирается как latin-1, поэтому в
    ячейке могут оказаться управляющие C1 (0x80-0x9F): на экране они не рисуются
    ничем, и строка выглядит короче и не такой, какая она в базе, - разглядеть
    подделку в справочной колонке нельзя. А вот мозаика от UTF-8 остаётся как
    есть: угадывать кодировку панель не берётся, см. routes._printable.
    """
    client, _ = logged_in
    add_session(user_agent="Mozilla\x85\x9f/5.0 Ð¯Ð½Ð´ÐµÐºÑ")

    page = client.get("/admin/sessions").text

    assert "Mozilla\ufffd\ufffd/5.0" in page, "непечатаемое не заменено видимым знаком"
    assert "\x85" not in page and "\x9f" not in page, "управляющий символ уехал на страницу"
    assert "Ð¯Ð½Ð´ÐµÐºÑ" in page, "печатаемую мозаику панель зачем-то переделала"


def test_dead_sessions_are_not_offered_for_closing(logged_in):
    """В списке только то, что действительно пускает в панель.

    Протухшая сессия и сессия от прежнего пароля уже никого не пускают, а
    строка с кнопкой «закрыть» обещала бы обратное - и человек считал бы, что
    закрыл вход, которого и так не было.
    """
    client, _ = logged_in
    expired = add_session(marker="протухшая", expires_at="2000-01-01 00:00:00")
    old_password = add_session(marker="от прежнего пароля", password_hash="другой отпечаток")

    page = client.get("/admin/sessions").text

    assert public_id(expired) not in page, "протухшая сессия предлагается к закрытию"
    assert public_id(old_password) not in page, "сессия прежнего пароля показана живой"


def test_the_last_seen_mark_appears_but_not_on_every_request(client, count_seen_writes):
    """Отметка последнего обращения пишется, но не на каждый запрос страницы.

    Ровно из-за этого её когда-то и убрали из схемы: запись идёт под
    BEGIN IMMEDIATE, то есть берёт глобальную блокировку записи SQLite, которой
    ждут коллектор и воркеры, - а сессия проверяется на каждой странице панели
    и на каждом обновлении блока статуса. Сотня запросов обязана дать одну
    запись, а не сотню.
    """
    login(client)

    for _ in range(100):
        assert client.get("/admin/").status_code == 200

    assert count_seen_writes() == 1, (
        f"сотня запросов дала {count_seen_writes()} записей вместо одной"
    )
    assert db_scalar("SELECT last_seen_at FROM admin_sessions") is not None, (
        "отметка не появилась вовсе - колонка снова мёртвая"
    )


def test_the_mark_comes_back_when_the_interval_is_over(client, count_seen_writes, monkeypatch):
    """Через минуту отметка обновляется снова - иначе она врала бы про сессию.

    Ждать в тесте настоящую минуту нечем, поэтому укорачиваем сам интервал: он
    сверяется с константой при каждом обращении, так что прошлая отметка сразу
    оказывается просроченной.
    """
    login(client)
    client.get("/admin/")
    assert count_seen_writes() == 1
    db_execute("UPDATE admin_sessions SET last_seen_at = '2020-01-01 00:00:00'")

    monkeypatch.setattr(admin_session, "SEEN_MARK_INTERVAL", 0)
    client.get("/admin/")

    assert count_seen_writes() == 2, "отметка не вернулась после интервала"
    assert db_scalar("SELECT last_seen_at FROM admin_sessions") != "2020-01-01 00:00:00"


def test_stale_marks_leave_the_dictionary_and_fresh_ones_stay(client, monkeypatch):
    """Словарь отметок выметает отстоявшееся - и только его.

    Он живёт в памяти процесса до перезапуска, а ключ у него свой на каждую
    сессию: без уборки это медленная, но настоящая утечка - по строке на
    каждый вход за всё время работы сервиса. Проверяются обе половины сразу,
    потому что интервал 0 их не различает: при нём отстоявшейся оказывается и
    только что поставленная отметка, и «выметаем всё подряд» выглядит так же
    зелено, как настоящая уборка по возрасту.
    """
    login(client)
    client.get("/admin/")
    monkeypatch.setattr(admin_session, "SEEN_MARK_INTERVAL", 5.0)
    now = time.monotonic()
    admin_session._seen_marked_at["отметка давно закрытой сессии"] = now - 100
    admin_session._seen_marked_at["отметка соседней вкладки"] = now
    # Свою отметку состариваем тоже: уборка идёт по дороге к записи, а свежая
    # отметка развернула бы обращение раньше, чем словарь вообще осмотрят.
    admin_session._seen_marked_at[hash_token(client.cookies[COOKIE_NAME])] = now - 100

    client.get("/admin/")

    assert "отметка давно закрытой сессии" not in admin_session._seen_marked_at, (
        "отстоявшаяся отметка осталась в словаре"
    )
    assert "отметка соседней вкладки" in admin_session._seen_marked_at, (
        "выметено не отстоявшееся, а всё подряд"
    )


def test_closing_a_session_forgets_its_mark(logged_in):
    """Закрытая сессия не оставляет за собой отметку в памяти.

    Строки в базе уже нет, а словарь живёт до перезапуска процесса: без этой
    уборки закрытие копило бы в нём мусор до ближайшего прохода по возрасту, а
    до него - целый интервал.
    """
    client, csrf = logged_in
    foreign = add_session()
    admin_session._seen_marked_at[foreign] = time.monotonic()

    assert close_session_through_the_panel(client, csrf, foreign).status_code == 200

    assert foreign not in admin_session._seen_marked_at, (
        "отметка закрытой сессии осталась в словаре"
    )


def test_a_busy_database_does_not_break_or_hold_up_the_page(
    logged_in, database_file, monkeypatch, caplog
):
    """Занятая база не роняет панель и не заставляет её ждать освобождения.

    Базу держит настоящее соседнее соединение с BEGIN IMMEDIATE - ровно так её
    держат коллектор и воркеры, - а не подменённая функция репозитория. Разница
    существенная: при живой блокировке исключение прилетает из самого
    BEGIN IMMEDIATE, то есть до тела транзакции, и подменой функции эта ветка
    не проверяется вовсе.

    Проверяется здесь и цена решения: отметка справочная, ждать ради неё
    блокировку не положено, поэтому на время записи busy_timeout снимается в
    ноль. Без этой строки страница открывалась бы через общий таймаут - на
    измерении соседним процессом 6.07 с против 0.008 с, а при писателе подольше
    отдавала бы ещё и 500.
    """
    client, _ = logged_in
    admin_session._seen_marked_at.clear()

    # Общий таймаут - заведомо больше порога ниже, но меньше боевых десяти
    # секунд: тест обязан отличать «не ждали вовсе» от «дождались», и делать
    # это быстро, когда снятый таймаут вернут обратно.
    monkeypatch.setattr(
        db_module,
        "PRAGMAS",
        tuple(
            "PRAGMA busy_timeout = 5000" if "busy_timeout" in pragma else pragma
            for pragma in db_module.PRAGMAS
        ),
    )
    holder = sqlite3.connect(database_file)
    holder.execute("BEGIN IMMEDIATE")
    try:
        with caplog.at_level(logging.WARNING, logger="spool.admin.session"):
            started = time.monotonic()
            response = client.get("/admin/")
            elapsed = time.monotonic() - started
    finally:
        holder.rollback()
        holder.close()

    assert response.status_code == 200, "занятая база закрыла панель"
    assert elapsed < 2, f"страница ждала освобождения базы: {elapsed:.1f} с"
    assert "Не удалось отметить обращение" in caplog.text, "про потерянную отметку промолчали"
    assert db_scalar("SELECT last_seen_at FROM admin_sessions") is None, (
        "отметка всё-таки записалась - база была свободна, и тест ничего не проверил"
    )


def test_a_failed_mark_does_not_break_the_page(logged_in, monkeypatch, caplog):
    """Любая ошибка записи отметки - не повод отдать 500 вместо страницы.

    Отдельно от занятой базы: там живая блокировка и снятый таймаут, здесь -
    что решение о доступе уже принято и от исхода справочной записи страница не
    зависит вовсе, какой бы ошибкой та ни кончилась.
    """
    client, _ = logged_in

    async def failing(conn, token_hash):
        raise sqlite3.OperationalError("attempt to write a readonly database")

    monkeypatch.setattr(repository, "mark_admin_session_seen", failing)
    admin_session._seen_marked_at.clear()

    with caplog.at_level(logging.WARNING):
        response = client.get("/admin/")

    assert response.status_code == 200, "неудачная отметка закрыла панель"
    assert "Не удалось отметить обращение" in caplog.text, "про потерянную отметку промолчали"


def test_the_last_seen_mark_survives_the_page_that_shows_it(logged_in):
    """Отметка доезжает до страницы: колонка не просто пишется, но и читается.

    Смысл возвращённой в схему колонки - именно этот столбец в списке; без
    проверки «записали и показали» она снова стала бы мёртвой.
    """
    client, _ = logged_in
    add_session(last_seen_at="2026-02-03 07:08:00")

    page = client.get("/admin/sessions").text

    assert "03.02.2026" in page, "отметка последнего обращения не показана"


async def test_the_migration_keeps_a_populated_database(database_file, tmp_path, monkeypatch):
    """006 накатывается на заполненную базу и ничего не теряет.

    Боевой сценарий тот же, что у 003 и 005: архив наполняется давно, в панели
    открыты сессии, выпущены ключи, - и обновление сервиса не имеет права ни
    потерять сообщения, ни выкинуть человека из панели.
    """
    from spool import migrate as migrate_module

    all_migrations = migrate_module.MIGRATIONS_DIR
    before = tmp_path / "migrations_before_006"
    before.mkdir()
    for path in all_migrations.glob("*.sql"):
        if path.name.startswith("006_"):
            continue
        shutil.copy(path, before)
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", before)

    await migrate_module.migrate()
    async with connect() as conn:
        seeded = await seed_chat(conn)
        await repository.enqueue_outbox(conn, seeded.chat_id, "ещё не ушло", "key-006")
        await conn.execute(
            "INSERT INTO admin_sessions"
            " (token_hash, csrf_token, password_hash, created_at, expires_at, user_agent)"
            " VALUES ('hash-1', 'csrf-1', 'fp-1', '2026-01-01 09:00:00',"
            "         '2099-01-01 00:00:00', 'Firefox/141.0')"
        )
        await conn.execute(
            "INSERT INTO integration_keys (name, key_hash, prefix)"
            " VALUES ('воркер отчётов', 'hash-key-1', 'hash-key')"
        )
        async with conn.execute("PRAGMA table_info(admin_sessions)") as cursor:
            columns = {row["name"] for row in await cursor.fetchall()}
        assert "last_seen_at" not in columns, "колонка уже есть - тест проверяет не то"

    # Именно setattr, а не monkeypatch.undo(): undo откатил бы заодно подмену
    # пути к базе из фикстуры database_file - тест уехал бы на боевой файл.
    monkeypatch.setattr(migrate_module, "MIGRATIONS_DIR", all_migrations)
    await migrate_module.migrate()

    async with connect() as conn:
        async with conn.execute("PRAGMA table_info(admin_sessions)") as cursor:
            columns = {row["name"] for row in await cursor.fetchall()}
        assert "last_seen_at" in columns, "006 не применилась"
        assert await scalar(conn, "SELECT COUNT(*) FROM admin_sessions") == 1, (
            "накат выкинул человека из панели"
        )
        assert await scalar(conn, "SELECT user_agent FROM admin_sessions") == "Firefox/141.0"
        assert await scalar(conn, "SELECT last_seen_at FROM admin_sessions") is None, (
            "старой сессии приписалось придуманное время обращения"
        )
        assert await scalar(conn, "SELECT text FROM outbox") == "ещё не ушло"
        assert await scalar(conn, "SELECT name FROM integration_keys") == "воркер отчётов"
        # Схема после наката рабочая: отметка и пишется, и читается.
        async with transaction(conn):
            await repository.mark_admin_session_seen(conn, "hash-1")
        assert await scalar(conn, "SELECT last_seen_at FROM admin_sessions") is not None


# --- Границы ввода у `spool keys add` ---------------------------------------
#
# Живут в этом файле, а не рядом с остальными тестами CLI: границы срока и
# имени - одно правило на два входа, форму панели и команду, и разъезжаться им
# нельзя. Проверка команды стоит здесь же, чтобы правку границы было видно
# сразу с обеих сторон.


def run_keys_add(*args: str) -> Any:
    """`spool keys add` с аргументами. Импорт внутри - как в остальных тестах CLI."""
    from typer.testing import CliRunner

    from spool import cli as cli_module

    return CliRunner().invoke(cli_module.app, ["keys", "add", *args])


@pytest.mark.parametrize(
    "days",
    ["99999999", "100000000000000000000", str(MAX_EXPIRES_DAYS + 1)],
    ids=["overflow-in-datetime", "overflow-in-timedelta", "just-over-the-limit"],
)
def test_cli_explains_an_absurd_expiry_instead_of_printing_a_traceback(migrated, days):
    """Тот же огромный срок в команде - строка с объяснением, а не трейсбек."""
    result = run_keys_add("воркер отчётов", "--expires-days", days)

    assert result.exit_code == 1
    assert "Traceback" not in result.output, "команда упала, а не объяснилась"
    assert "сто лет" in result.output
    assert db_scalar("SELECT COUNT(*) FROM integration_keys") == 0


def test_cli_still_issues_a_key_for_the_largest_allowed_expiry(migrated):
    """Граница у команды та же, что у формы, и внутрь не съезжает."""
    result = run_keys_add("долгожитель", "--expires-days", str(MAX_EXPIRES_DAYS))

    assert result.exit_code == 0, result.output
    assert db_scalar("SELECT COUNT(*) FROM integration_keys") == 1


def test_cli_refuses_a_name_longer_than_the_limit(migrated):
    """Длинное имя не доезжает до базы и через команду - иначе двери разъедутся."""
    result = run_keys_add("я" * 100_000)

    assert result.exit_code == 1
    assert "Имя ключа" in result.output
    assert db_scalar("SELECT COUNT(*) FROM integration_keys") == 0


def test_the_limits_are_the_ones_the_readme_promises():
    """Двести символов и сто лет - ровно те числа, что обещаны в README.

    Тесты границ ссылаются на сами константы и потому переезжают вместе с ними:
    `MAX_KEY_NAME_LENGTH = 10` оставлял и «двести символов принимаются», и «сто
    тысяч не принимаются» зелёными - проверка ползла следом за дефектом.
    README при этом пишет числа прямо, и разъехаться они могли молча.

    Заодно это единственное место, где обе копии сверяются друг с другом: у
    формы панели и у `spool keys add` границы свои (импорт стянул бы в CLI
    fastapi, а в веб-процесс - typer), и разъехаться им нельзя.
    """
    from spool import cli as cli_module

    assert (MAX_KEY_NAME_LENGTH, MAX_EXPIRES_DAYS) == (200, 36525)
    assert (cli_module.MAX_KEY_NAME_LENGTH, cli_module.MAX_EXPIRES_DAYS) == (
        MAX_KEY_NAME_LENGTH,
        MAX_EXPIRES_DAYS,
    ), "границы панели и команды разъехались"


def test_panel_issues_a_read_only_key(logged_in):
    """Ключ, выпущенный в панели с областью read, действительно ограничен.

    До этого форма предлагала только write, а страница честно писала, что
    разделение не работает. Теперь работает - и панель обязана уметь им
    пользоваться, иначе выбор из двух зол: врать на странице или выпускать
    ключи с лишними правами.
    """
    client, csrf = logged_in

    response = client.post(
        "/admin/integrations/issue",
        data={"name": "только чтение", "scope": "read", "csrf_token": csrf},
        follow_redirects=False,
    )

    assert response.status_code == 303
    assert db_scalar("SELECT scope FROM integration_keys WHERE name = 'только чтение'") == "read"


def test_panel_defaults_to_full_rights(logged_in):
    """Без выбора области ключ получает write - как и все выпущенные раньше.

    Иначе обновление сервиса молча отняло бы права у тех, кто просто нажимает
    «Выпустить», не читая подписей.
    """
    client, csrf = logged_in

    client.post(
        "/admin/integrations/issue",
        data={"name": "по умолчанию", "csrf_token": csrf},
        follow_redirects=False,
    )

    assert db_scalar("SELECT scope FROM integration_keys WHERE name = 'по умолчанию'") == "write"


def test_panel_refuses_an_unknown_scope(logged_in):
    """Подобранная область не доезжает до базы.

    Значение из формы - чужой ввод: список в <select> подделывается за секунду,
    а неизвестная область упёрлась бы в CHECK схемы уже после того, как человек
    решил, что ключ выпущен.
    """
    client, csrf = logged_in

    response = client.post(
        "/admin/integrations/issue",
        data={"name": "подделка", "scope": "root", "csrf_token": csrf},
        follow_redirects=False,
    )

    assert response.status_code == 400
    assert db_scalar("SELECT COUNT(*) FROM integration_keys WHERE name = 'подделка'") == 0
