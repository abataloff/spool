"""Вход в панель: пароль -> серверная сессия -> cookie.

Почему не X-Spool-Token, которым живут REST и MCP: браузер не умеет добавлять
свой заголовок к обычной навигации, а хранить программный токен в cookie -
значит уравнять компрометацию вкладки с компрометацией всех интеграций сразу.
Поэтому у панели свой секрет (SPOOL_ADMIN_PASSWORD) и свои сессии: их можно
отозвать, не трогая ботов и потребителей API.
"""

import hashlib
import logging
import secrets
from datetime import timedelta

from spool import repository
from spool.auth import constant_time_equals
from spool.config import settings
from spool.db import connect, transaction

log = logging.getLogger(__name__)

#: Имя cookie с идентификатором сессии.
COOKIE_NAME = "spool_session"

#: Поле формы с CSRF-токеном.
CSRF_FIELD = "csrf_token"


def hash_token(token: str) -> str:
    """Хеш значения cookie. В базе лежит только он.

    Соль не нужна: токен - 32 случайных байта, перебирать его нечем, а
    словарной атаки, от которой спасает соль, к случайной строке не бывает.
    """
    return hashlib.sha256(token.encode()).hexdigest()


def password_fingerprint() -> str:
    """Отпечаток текущего SPOOL_ADMIN_PASSWORD, которым метятся сессии.

    Хеш, а не сам пароль: в базе секрету не место, а для сверки «тот же пароль
    или уже другой» достаточно отпечатка.
    """
    return hashlib.sha256(
        settings.admin_password.encode("utf-8", "surrogatepass")
    ).hexdigest()


def password_matches(provided: str) -> bool:
    expected = settings.admin_password
    if not expected:
        return False
    return constant_time_equals(provided, expected)


def session_ttl() -> timedelta:
    return timedelta(hours=settings.admin_session_hours)


async def create_session(user_agent: str | None, remote_addr: str | None) -> tuple[str, str]:
    """Заводит сессию и возвращает (значение cookie, csrf-токен)."""
    token = secrets.token_urlsafe(32)
    csrf_token = secrets.token_urlsafe(32)
    fingerprint = password_fingerprint()
    async with connect() as conn:
        async with transaction(conn):
            # Заодно подчищаем протухшее: отдельного планировщика ради этого
            # заводить незачем, входов в панель немного. Сессии от прежнего
            # пароля тоже убираем - они уже не действуют, и держать их в базе
            # значит только копить мусор.
            removed = await repository.purge_expired_admin_sessions(conn)
            removed += await repository.delete_admin_sessions_of_other_passwords(
                conn, fingerprint
            )
            await repository.create_admin_session(
                conn,
                hash_token(token),
                csrf_token,
                fingerprint,
                session_ttl(),
                user_agent,
                remote_addr,
            )
    if removed:
        log.debug("Убрано протухших сессий панели: %s", removed)
    return token, csrf_token


async def load_session(token: str | None) -> dict | None:
    """Живая сессия по значению cookie или None."""
    if not token:
        return None
    token_hash = hash_token(token)
    async with connect() as conn:
        session = await repository.get_admin_session(conn, token_hash, password_fingerprint())
    # Отметку последнего обращения не пишем: она нигде не читается, а запись
    # шла бы на каждый запрос страницы - под BEGIN IMMEDIATE, то есть с
    # глобальной блокировкой записи в SQLite, которую ждут коллектор и воркеры.
    # Появится экран активных сессий - вернём вместе с ним.
    return session


async def drop_session(token: str | None) -> None:
    if not token:
        return
    async with connect() as conn:
        async with transaction(conn):
            await repository.delete_admin_session(conn, hash_token(token))


def csrf_ok(session: dict, provided: str | None) -> bool:
    """Сверка CSRF-токена формы с токеном сессии.

    Нужна, потому что cookie браузер отправляет сам: без этой проверки чужая
    страница смогла бы вслепую отправить форму от имени вошедшего - например,
    написать человеку от имени бота.
    """
    if not provided:
        return False
    return constant_time_equals(provided, session["csrf_token"])
