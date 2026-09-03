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
import time
from datetime import timedelta

import aiosqlite

from spool import repository
from spool.auth import constant_time_equals
from spool.config import settings
from spool.db import BUSY_TIMEOUT_MS, connect, transaction

log = logging.getLogger(__name__)

#: Имя cookie с идентификатором сессии.
COOKIE_NAME = "spool_session"

#: Поле формы с CSRF-токеном.
CSRF_FIELD = "csrf_token"

#: Не чаще раза в столько секунд отмечается обращение одной сессии.
#: Минута - тот же компромисс, что у ключей интеграций (auth.USE_MARK_INTERVAL):
#: с такой точностью отметка отвечает на вопрос «этой вкладкой ещё пользуются
#: или её забыли», а поток запросов при этом не превращается в поток записей.
SEEN_MARK_INTERVAL = 60.0

#: Когда в этом процессе последний раз отмечалось обращение сессии:
#: хеш cookie -> time.monotonic(). Держим в памяти, а не проверяем условие в
#: SQL, потому что даже UPDATE, не изменивший ни одной строки, берёт в SQLite
#: глобальную блокировку записи (BEGIN IMMEDIATE), которой ждут коллектор и
#: воркеры, - а сессия проверяется на каждой странице панели, и блок статуса
#: сам ходит за обновлением раз в десять секунд.
#:
#: Ровно из-за этой цены колонку last_seen_at когда-то убрали из схемы: она
#: писалась на каждый запрос страницы. Отметка вернулась вместе с разделом
#: «Сессии», который её читает, но уже с этим ограничителем.
#:
#: Счёт по monotonic: перевод системных часов назад не должен открывать окно
#: для лишних записей. Словарь не растёт бесконечно - отстоявшиеся записи
#: выметаются в _should_mark_seen, см. там же.
_seen_marked_at: dict[str, float] = {}

#: Сколько символов берётся от отпечатка сессии на её имя в разметке.
#: Половина sha256 - это 128 бит: столкнуть на них две сессии одной базы
#: нельзя, а строка в адресе остаётся обозримой.
PUBLIC_ID_LENGTH = 32


def hash_token(token: str) -> str:
    """Хеш значения cookie. В базе лежит только он.

    Соль не нужна: токен - 32 случайных байта, перебирать его нечем, а
    словарной атаки, от которой спасает соль, к случайной строке не бывает.
    """
    return hashlib.sha256(token.encode()).hexdigest()


def public_id(token_hash: str) -> str:
    """Имя сессии для разметки и адресов: не секрет и не строка из базы.

    Кнопке «закрыть» нужно чем-то назвать сессию, а все очевидные кандидаты
    плохи каждый по-своему:

    - значение cookie - это и есть секрет сессии, в разметке ему не место;
    - token_hash - строка из базы. Восстановить из неё cookie нельзя, но
      светить содержимое таблицы на экране незачем - то же правило, по
      которому в «Интеграциях» не показывается key_hash;
    - rowid в SQLite не закреплён за строкой навсегда: у таблицы без INTEGER
      PRIMARY KEY (а admin_sessions - именно такая, ключ у неё текстовый) он
      переиспользуется. Удалили строку с наибольшим номером - и ближайший
      INSERT занимает освободившийся:

          [(1, 'сессия 0'), (2, 'сессия 1'), (3, 'сессия 2')]
          закрыли сессию 2, кто-то вошёл ->
          [(1, 'сессия 0'), (2, 'сессия 1'), (3, 'новая чужая сессия')]

      Это не редкость и не следствие ручной уборки базы: строки удаляет и
      кнопка «закрыть», и purge_expired_admin_sessions на каждом входе. Кнопка,
      нарисованная до такого удаления, закрыла бы чужую сессию - молча и не ту.

    Поэтому - ещё один sha256 поверх хеша: он однозначен, не выводится обратно
    ни в cookie, ни в строку базы, и не зависит от того, в каком порядке
    заводились и удалялись соседние строки. Постоянного времени сверка не
    требует: это не секрет, а имя, которое панель сама же и напечатала на
    странице.
    """
    return hashlib.sha256(f"admin-session:{token_hash}".encode()).hexdigest()[:PUBLIC_ID_LENGTH]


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


def _should_mark_seen(token_hash: str) -> bool:
    """Пора ли отмечать обращение этой сессии. Подробности - у _seen_marked_at."""
    now = time.monotonic()
    marked_at = _seen_marked_at.get(token_hash)
    if marked_at is not None and now - marked_at < SEEN_MARK_INTERVAL:
        return False
    # Заодно выметаем отстоявшееся. Запись старше интервала уже ничего не
    # запрещает, а держать её значило бы копить по строке на каждый вход до
    # перезапуска процесса. Проход по словарю стоит недорого именно здесь: сюда
    # доходят не чаще раза в минуту на сессию, а не на каждый запрос.
    for stale in [
        stored for stored, at in _seen_marked_at.items() if now - at >= SEEN_MARK_INTERVAL
    ]:
        del _seen_marked_at[stale]
    _seen_marked_at[token_hash] = now
    return True


async def _mark_seen(conn: aiosqlite.Connection, token_hash: str) -> None:
    """Отмечает обращение - best effort, ошибка записи проглатывается.

    Решение о доступе к этому моменту уже принято, а отметка справочная:
    ронять ею страницу панели нельзя. Запись идёт под BEGIN IMMEDIATE, и если
    базу в этот момент держит писатель (коллектор, воркер outbox,
    media-backfill), она ждёт busy_timeout и падает `database is locked` - то
    есть панель отдавала бы 500 там, где ей всего-то не удалось поправить
    строку, которую человек читает глазами.

    Ждать освобождения базы этой записи тоже не положено, поэтому на время
    отметки busy_timeout снимается в ноль: общие десять секунд означали бы
    страницу, которая при работающем коллекторе открывается через десять
    секунд вместо мгновения. Ноль значит «не вышло сейчас - и не надо»:
    повтора всё равно не будет ещё минуту, потому что _should_mark_seen ставит
    отметку в памяти до записи, а не после.

    Всё это - копия решения из spool/auth.py (_mark_use) для второй половины
    той же задачи; общей функции не выходит, потому что она сидела бы в
    auth.py, а панель к проверке доступа отношения не имеет.
    """
    await conn.execute("PRAGMA busy_timeout = 0")
    try:
        async with transaction(conn):
            await repository.mark_admin_session_seen(conn, token_hash)
    except aiosqlite.Error:
        # Предупреждением, а не debug: молчать про недоступную для записи базу
        # не стоит, а чаще раза в минуту на сессию эта строка не появится.
        log.warning("Не удалось отметить обращение сессии панели", exc_info=True)
    finally:
        # Соединение сейчас закроется, но эта функция про его жизненный цикл
        # ничего не знает: оставлять после себя соединение без таймаута нельзя.
        await conn.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")


async def load_session(token: str | None) -> dict | None:
    """Живая сессия по значению cookie или None.

    Заодно отмечает обращение - не чаще раза в минуту на сессию, см.
    _seen_marked_at. Возвращается при этом строка, прочитанная до отметки:
    свежее время нужно разделу «Сессии», а он читает базу сам.
    """
    if not token:
        return None
    token_hash = hash_token(token)
    async with connect() as conn:
        session = await repository.get_admin_session(conn, token_hash, password_fingerprint())
        if session and _should_mark_seen(token_hash):
            await _mark_seen(conn, token_hash)
    return session


async def list_sessions() -> list[dict]:
    """Живые сессии текущего пароля - то, что показывает раздел «Сессии»."""
    async with connect() as conn:
        return await repository.list_admin_sessions(conn, password_fingerprint())


async def close_session(token_hash: str) -> bool:
    """Гасит сессию по хешу её cookie. False - такой сессии уже нет."""
    async with connect() as conn:
        async with transaction(conn):
            closed = await repository.delete_admin_session(conn, token_hash)
    # Отметку в памяти убираем следом: сессии больше нет, и держать про неё
    # запись до ближайшей уборки словаря незачем. Стоит это одну строку.
    _seen_marked_at.pop(token_hash, None)
    return closed


async def drop_session(token: str | None) -> None:
    if not token:
        return
    await close_session(hash_token(token))


def csrf_ok(session: dict, provided: str | None) -> bool:
    """Сверка CSRF-токена формы с токеном сессии.

    Нужна, потому что cookie браузер отправляет сам: без этой проверки чужая
    страница смогла бы вслепую отправить форму от имени вошедшего - например,
    написать человеку от имени бота.
    """
    if not provided:
        return False
    return constant_time_equals(provided, session["csrf_token"])
