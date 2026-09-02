"""Страницы веб-панели.

Живёт внутри того же FastAPI, что отдаёт REST: база одна, отдельный процесс
ничего не добавил бы. Разделение простое - `/admin/*` отвечает HTML и живёт на
cookie-сессии, остальное остаётся программным API на X-Spool-Token.
"""

import logging
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Form, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse, Response
from fastapi.templating import Jinja2Templates

from spool import __version__, repository
from spool.admin import session as admin_session
from spool.config import settings
from spool.db import connect, transaction
from spool.media.serve import (
    MediaUnavailableError,
    resolve_media_file,
)

log = logging.getLogger(__name__)

router = APIRouter(prefix="/admin", include_in_schema=False)

templates = Jinja2Templates(directory=str(Path(__file__).parent / "templates"))

#: Через сколько секунд без отметки источник считается замолчавшим. Три
#: периода биения: один пропуск бывает от паузы на записи, три подряд означают,
#: что процесс не работает. Полагаться на запись при остановке нельзя - процесс
#: в контейнере умирает по SIGTERM мгновенно и попрощаться не успевает.
STALE_AFTER_SECONDS = 3 * 30


#: Потребитель, под именем которого панель ведёт своё непрочитанное. Отдельный
#: от `claude`: прочитанное человеком в браузере не должно скрывать сообщения
#: от ассистента, и наоборот.
CONSUMER = "admin"


def _login_redirect() -> RedirectResponse:
    # 303, а не 302: после POST браузер обязан перейти на GET, иначе обновление
    # страницы повторит отправку формы.
    return RedirectResponse("/admin/login", status_code=303)


async def _current_session(request: Request) -> dict | None:
    """Сессия текущего запроса или None.

    Пустой SPOOL_ADMIN_PASSWORD гасит панель целиком, а не только форму входа:
    иначе перезапуск со снятым паролем оставил бы уже выданные сессии
    работающими до конца их срока - панель считалась бы выключенной, а на деле
    открывалась бы по старой cookie.
    """
    if not settings.admin_password:
        return None
    return await admin_session.load_session(request.cookies.get(admin_session.COOKIE_NAME))


#: Заголовки, которые панель ставит на каждый свой ответ.
#: nosniff - чтобы отданное вложение не «угадывалось» браузером как HTML в
#: origin панели, где лежит cookie сессии. DENY - панель нечего показывать в
#: чужом фрейме, а формы в ней меняют состояние. no-referrer - в путях панели
#: встречаются идентификаторы чатов, и уносить их на внешние сайты незачем.
SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
}


def _page(request: Request, name: str, session: dict, **context: Any) -> HTMLResponse:
    return templates.TemplateResponse(
        request,
        name,
        {
            "csrf_token": session["csrf_token"],
            "version": __version__,
            "media_enabled": settings.media_enabled,
            **context,
        },
    )


@router.get("/login")
async def login_form(request: Request) -> Response:
    if not settings.admin_password:
        # Панель без пароля не работает вовсе - см. комментарий в настройках.
        return templates.TemplateResponse(
            request, "disabled.html", {"version": __version__}, status_code=503
        )
    if await _current_session(request):
        return RedirectResponse("/admin/", status_code=303)
    # Текст ошибки не берётся из запроса: панель его никогда не передаёт, а
    # отражённый параметр на странице ввода пароля - готовая подстава для
    # фишинга («ваша сессия истекла, введите пароль ещё раз»).
    return templates.TemplateResponse(
        request, "login.html", {"error": None, "version": __version__}
    )


@router.post("/login")
async def login(request: Request, password: str = Form("")) -> Response:
    if not settings.admin_password:
        return templates.TemplateResponse(
            request, "disabled.html", {"version": __version__}, status_code=503
        )
    if not admin_session.password_matches(password):
        client = request.client.host if request.client else "?"
        log.warning("Панель: неудачный вход с %s", client)
        return templates.TemplateResponse(
            request,
            "login.html",
            {"error": "Неверный пароль", "version": __version__},
            status_code=401,
        )

    token, _ = await admin_session.create_session(
        request.headers.get("user-agent"),
        request.client.host if request.client else None,
    )
    response = RedirectResponse("/admin/", status_code=303)
    response.set_cookie(
        admin_session.COOKIE_NAME,
        token,
        httponly=True,          # недоступна скриптам: XSS не утащит сессию
        samesite="strict",      # не уходит по переходам с чужих страниц
        max_age=int(admin_session.session_ttl().total_seconds()),
        # secure не ставим жёстко: панель работает и по http в доверенной сети,
        # а с флагом cookie туда просто не доедет. За TLS отвечает reverse proxy.
    )
    return response


@router.post("/logout")
async def logout(request: Request, csrf_token: str = Form("")) -> Response:
    # CSRF проверяем и здесь: правило «каждый POST с токеном» без исключений
    # проще держать в голове, чем список безопасных исключений. Ущерб от
    # чужого разлогинивания мал, но и цена проверки - одна строка.
    session = await _current_session(request)
    if session and not admin_session.csrf_ok(session, csrf_token):
        return HTMLResponse("CSRF-токен не совпал, обновите страницу", status_code=403)
    await admin_session.drop_session(request.cookies.get(admin_session.COOKIE_NAME))
    response = _login_redirect()
    response.delete_cookie(admin_session.COOKIE_NAME)
    return response


async def _status_context() -> dict[str, Any]:
    """Данные страницы статуса. Общие у полной страницы и у обновляемого блока."""
    async with connect() as conn:
        accounts = await repository.account_states(conn)
        for account in accounts:
            account["stale"] = _is_stale(account["last_poll_at"])
        return {
            "accounts": accounts,
            "queues": await repository.queue_summary(conn),
            "archive": await repository.archive_summary(conn),
        }


def _is_stale(last_poll_at: str | None) -> bool:
    """Замолчал ли источник: отметки нет или она слишком старая.

    Судим по свежести отметки, а не по факту записи об остановке: контейнер
    получает SIGTERM и умирает мгновенно, попрощаться процесс не успевает, и
    остановленный коллектор иначе значился бы работающим вечно.
    """
    if not last_poll_at:
        return True
    seen = datetime.strptime(last_poll_at, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
    return (datetime.now(UTC) - seen).total_seconds() > STALE_AFTER_SECONDS


@router.get("/")
async def status_page(request: Request) -> Response:
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    return _page(request, "status.html", session, **await _status_context())


@router.get("/status-cards")
async def status_cards(request: Request) -> Response:
    """Только карточки состояния - их HTMX обновляет по таймеру."""
    session = await _current_session(request)
    if not session:
        return HTMLResponse("", status_code=401)
    return _page(request, "_status_cards.html", session, **await _status_context())


@router.get("/chats")
async def chats_page(request: Request, unread: bool = False) -> Response:
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    async with connect() as conn:
        chats = await repository.list_chats(conn, CONSUMER, unread, limit=200)
    return _page(request, "chats.html", session, chats=chats, unread=unread)


@router.get("/search")
async def search_page(request: Request, q: str = Query(default="")) -> Response:
    """Поиск по архиву. Пустой запрос - просто форма, без обращения к базе."""
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    results = []
    if q.strip():
        async with connect() as conn:
            # Экранирование ввода под синтаксис FTS5 живёт в repository:
            # кавычки, звёздочки и слова вроде OR там операторы, и сырой ввод
            # дал бы синтаксическую ошибку вместо результата поиска.
            results = await repository.search_messages(conn, q, limit=100)
    return _page(request, "search.html", session, query=q, results=results)


@router.get("/chats/{chat_id}")
async def chat_page(request: Request, chat_id: int, sent: bool = False) -> Response:
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    async with connect() as conn:
        messages = await repository.get_messages(conn, chat_id, limit=100)
        chats = await repository.list_chats(conn, CONSUMER, False, limit=500)
    chat = next((c for c in chats if c["id"] == chat_id), None)
    if chat is None:
        # Иначе страница рисовала бы пустую переписку и форму отправки в
        # никуда - отправка потом всё равно упрётся в отсутствующий чат.
        return HTMLResponse(f"Нет чата с id {chat_id}", status_code=404)
    return _page(
        request,
        "chat.html",
        session,
        chat=chat,
        chat_id=chat_id,
        # Снизу вверх: в переписке привычнее читать сверху вниз по времени,
        # а repository отдаёт новые первыми.
        messages=list(reversed(messages)),
        sent=sent,
    )


@router.post("/chats/{chat_id}/send")
async def send_message(
    request: Request,
    chat_id: int,
    text: str = Form(...),
    csrf_token: str = Form(""),
    confirm: str = Form(""),
) -> Response:
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    if not admin_session.csrf_ok(session, csrf_token):
        return HTMLResponse("CSRF-токен не совпал, обновите страницу", status_code=403)
    if confirm != "yes":
        # Форма шлёт подтверждение скрытым полем, которое ставит галочка.
        # Отправка идёт живому человеку от имени бота - «промахнулся мимо
        # кнопки» тут стоит дороже, чем лишний клик.
        return HTMLResponse("Отправка не подтверждена", status_code=400)

    async with connect() as conn:
        # Проверяем чат до вставки: без этого несуществующий id упирался в
        # нарушение внешнего ключа и отдавал 500 - сбой сервиса вместо
        # внятного «нет такого чата».
        cursor = await conn.execute("SELECT 1 FROM chats WHERE id = ?", (chat_id,))
        if await cursor.fetchone() is None:
            return HTMLResponse(f"Нет чата с id {chat_id}", status_code=404)
        async with transaction(conn):
            try:
                await repository.enqueue_outbox(conn, chat_id, text, str(uuid.uuid4()))
            except repository.OutboxValidationError as exc:
                return HTMLResponse(f"Сообщение не принято: {exc}", status_code=400)
    return RedirectResponse(f"/admin/chats/{chat_id}?sent=1", status_code=303)


@router.get("/outbox")
async def outbox_page(request: Request, status: str | None = Query(default=None)) -> Response:
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    async with connect() as conn:
        rows = await repository.list_outbox(conn, status, limit=200)
        queues = await repository.queue_summary(conn)
    return _page(request, "outbox.html", session, rows=rows, status=status, queues=queues)


@router.post("/outbox/{outbox_id}/{action}")
async def outbox_action(
    request: Request, outbox_id: int, action: str, csrf_token: str = Form("")
) -> Response:
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    if not admin_session.csrf_ok(session, csrf_token):
        return HTMLResponse("CSRF-токен не совпал, обновите страницу", status_code=403)
    if action not in ("retry", "cancel"):
        return HTMLResponse("Неизвестное действие", status_code=404)

    async with connect() as conn:
        async with transaction(conn):
            if action == "retry":
                done = await repository.retry_outbox(conn, outbox_id)
            else:
                done = await repository.cancel_outbox(conn, outbox_id)
    if not done:
        # Единственная причина - запись уже не в том статусе, из которого
        # действие возможно: например, воркер успел её отправить.
        return HTMLResponse(
            "Запись изменилась, действие не применено - обновите страницу", status_code=409
        )
    return RedirectResponse("/admin/outbox", status_code=303)


@router.get("/media/{media_id}/file")
async def media_file(request: Request, media_id: int) -> Response:
    """Отдаёт вложение по сессии панели.

    Свой эндпоинт, а не ссылка на `/media/{id}` из REST: тот требует заголовок
    X-Spool-Token, которого браузер при обычном переходе не пошлёт, и человек
    получил бы 401 вместо файла. Проверки пути и типа общие - resolve_media_file.
    """
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    try:
        file_path, media_type = await resolve_media_file(media_id)
    except MediaUnavailableError as exc:
        return HTMLResponse(exc.detail, status_code=exc.status_code)
    # attachment, как и в REST: панель отдаёт файл для сохранения, а не для
    # исполнения в origin панели, где лежит cookie сессии.
    return FileResponse(
        file_path, media_type=media_type, headers={"Content-Disposition": "attachment"}
    )


@router.get("/media")
async def media_page(request: Request, status: str | None = Query(default=None)) -> Response:
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    async with connect() as conn:
        rows = await repository.list_media(conn, status, limit=200)
        queues = await repository.queue_summary(conn)
    return _page(request, "media.html", session, rows=rows, status=status, queues=queues)


@router.post("/media/{media_id}/retry")
async def media_retry(request: Request, media_id: int, csrf_token: str = Form("")) -> Response:
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    if not admin_session.csrf_ok(session, csrf_token):
        return HTMLResponse("CSRF-токен не совпал, обновите страницу", status_code=403)
    async with connect() as conn:
        async with transaction(conn):
            done = await repository.retry_media(conn, media_id)
    if not done:
        return HTMLResponse(
            "Запись изменилась, действие не применено - обновите страницу", status_code=409
        )
    return RedirectResponse("/admin/media", status_code=303)
