"""Страницы веб-панели.

Живёт внутри того же FastAPI, что отдаёт REST: база одна, отдельный процесс
ничего не добавил бы. Разделение простое - `/admin/*` отвечает HTML и живёт на
cookie-сессии, остальное остаётся программным API на X-Spool-Token.
"""

import logging
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import aiosqlite
from fastapi import APIRouter, Form, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse, Response
from fastapi.templating import Jinja2Templates

from spool import __version__, auth, repository
from spool.admin import session as admin_session
from spool.admin import throttle
from spool.config import settings
from spool.db import connect, from_db_time, transaction
from spool.media.serve import (
    MediaUnavailableError,
    resolve_media_file,
)

log = logging.getLogger(__name__)

router = APIRouter(prefix="/admin", include_in_schema=False)

templates = Jinja2Templates(directory=str(Path(__file__).parent / "templates"))

#: Стили и скрипт панели. Отдаются файлами, а не инлайном в HTML, чтобы
#: Content-Security-Policy могла запретить инлайновые скрипты - см.
#: SECURITY_HEADERS ниже.
STATIC_DIR = Path(__file__).parent / "static"

#: Что панель готова отдать из static и с каким типом. Явный список, а не
#: отдача каталога: путь приходит из URL, и перечисление имён закрывает вопрос
#: обхода каталога («../../data/spool.db») целиком, не полагаясь на нормализацию
#: пути. Заодно видно, что файлов ровно два, - панель без бандлов и сборки.
STATIC_FILES = {
    "panel.css": "text/css; charset=utf-8",
    # charset обязателен: в файле русские комментарии, и без явной кодировки
    # браузер вправе разобрать их в своей - в лучшем случае получится мусор в
    # исходниках, в худшем скрипт не выполнится.
    "panel.js": "application/javascript; charset=utf-8",
}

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


#: Content-Security-Policy панели - второй рубеж после автоэкранирования
#: Jinja2. Экранирование работает, но это единственная защита: любая будущая
#: правка с `| safe` или своим Markup снимает её молча. С этой политикой такая
#: правка даёт на странице текст, а не выполненный чужой скрипт.
#:
#: Инлайнов на страницах нет намеренно: стили и скрипт вынесены в
#: /admin/static. Второй возможный путь - nonce на каждый ответ - отвергнут:
#: код в инлайнах один и тот же на всех страницах, так что nonce пришлось бы
#: генерировать на каждый ответ и протаскивать в каждый шаблон ради того же
#: результата, а забытый в одном шаблоне nonce ломал бы страницу молча.
#: 'unsafe-inline' в script-src не рассматривался вовсе: с ним политика
#: перестаёт защищать ровно от того, ради чего пишется.
ADMIN_CSP = "; ".join(
    [
        # По умолчанию не разрешено ничего: всё, что панели действительно
        # нужно, перечислено ниже поимённо, и новый источник придётся дописать
        # сюда осознанно, а не получить по умолчанию.
        "default-src 'none'",
        # 'self' - не «безопасный origin»: по /admin/media/N/file панель отдаёт
        # файлы, присланные посторонними, и для браузера это тот же origin.
        # Скрипт во вложении не выполняется не из-за этой строки, а из-за связки
        # SAFE_MEDIA_TYPES (spool/media/serve.py) с nosniff ниже: незнакомый тип
        # вырождается в application/octet-stream, а под nosniff браузер такой
        # файл скриптом не считает. Появление в том списке text/javascript или
        # image/svg+xml обнуляет эту директиву целиком - см. тест
        # test_the_media_whitelist_has_nothing_executable_in_it.
        "script-src 'self'",
        "style-src 'self'",
        # img-src не задан намеренно: картинок в панели нет ни одной, и
        # /favicon.ico - единственное, что браузер попросил бы сам. Прежнее
        # 'self' заводилось ради него, но фавиконки в сервисе нет, так что
        # ошибка в консоли была одна и та же (404 вместо нарушения политики), а
        # директива читалась как «картинки зачем-то разрешены». Пусть отработает
        # default-src 'none'.
        # Единственный запрос из скрипта - обновление блока статуса с
        # /admin/status-cards.
        "connect-src 'self'",
        # Формы панели отправляют сообщения от имени бота и правят очереди:
        # уводить их action на чужой адрес нельзя.
        "form-action 'self'",
        # Без <base> подставленный тег увёл бы все относительные ссылки
        # страницы на чужой хост.
        "base-uri 'none'",
        # То же, что X-Frame-Options ниже, но в современном виде: старый
        # заголовок оставлен для браузеров, которые ещё не знают frame-ancestors.
        "frame-ancestors 'none'",
    ]
)

#: Заголовки, которые панель ставит на каждый свой ответ.
#: nosniff - чтобы отданное вложение не «угадывалось» браузером как HTML в
#: origin панели, где лежит cookie сессии. DENY - панель нечего показывать в
#: чужом фрейме, а формы в ней меняют состояние. no-referrer - в путях панели
#: встречаются идентификаторы чатов, и уносить их на внешние сайты незачем.
SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Content-Security-Policy": ADMIN_CSP,
}

#: Заголовок страниц панели: ни в какой кеш их не класть.
#:
#: Нужен не «на всякий случай»: страница выпуска ключа обещает жирным шрифтом,
#: что значение показывается один раз, а без этого заголовка браузер честно
#: кладёт ответ с живым секретом и в back/forward-кеш, и в дисковый. Кнопка
#: «Назад» после этого рисует значение заново, не спрашивая сервер вовсе
#: (`transferSize: 0`), - и `_take_issued_value` про такой показ не знает.
#: Отзыв сессии на осевшую в кеше копию тоже не действует: секрет останется
#: рабочим и достанется тому, кто доберётся до браузера позже. В Chrome
#: no-store заодно выключает для страницы bfcache.
#:
#: Не в SECURITY_HEADERS намеренно: их middleware в spool/api/app.py ставит
#: `update`'ом на всё, что начинается с /admin, и затёр бы у /admin/static/*
#: `public, max-age=31536000, immutable` - стили и скрипт снова ходили бы за
#: 304 на каждый переход. Поэтому заголовок ставится на ответе `_page`, то есть
#: ровно на HTML страниц, - см. тест test_static_files_are_cacheable_by_the_browser.
#:
#: На все страницы, а не только на «Интеграции»: в разметке остальных лежат
#: переписка, номера чатов и CSRF-токен сессии, и оставлять их в кеше браузера
#: после выхода из панели незачем.
PAGE_HEADERS = {"Cache-Control": "no-store"}


def _page(
    request: Request, name: str, session: dict, status_code: int = 200, **context: Any
) -> HTMLResponse:
    """Страница панели с общим для всех шаблонов контекстом.

    status_code - для случаев, когда страница рисуется вместе с отказом: форма
    с негодным вводом должна вернуться к человеку целиком и с объяснением, а не
    заготовкой 422 на английском.
    """
    return templates.TemplateResponse(
        request,
        name,
        {
            "csrf_token": session["csrf_token"],
            "version": __version__,
            "media_enabled": settings.media_enabled,
            **context,
        },
        status_code=status_code,
        headers=PAGE_HEADERS,
    )


@router.get("/static/{name}")
async def static_file(name: str) -> Response:
    """Отдаёт стили и скрипт панели.

    Без проверки сессии - и это осознанно: файлы нужны в том числе форме входа,
    которую видит невошедший, а ничего из архива в них нет, только вёрстка и
    два десятка строк на обновление блока статуса.
    """
    media_type = STATIC_FILES.get(name)
    if media_type is None:
        return HTMLResponse("Нет такого файла", status_code=404)
    return FileResponse(
        STATIC_DIR / name,
        media_type=media_type,
        # Год и immutable, потому что ссылки в base.html разведены версией
        # сервиса (`?v=`): содержимое конкретного URL уже не меняется. Без этого
        # FileResponse ставит только etag и last-modified, и браузер шёл за 304
        # на каждый переход по панели - два условных запроса на страницу.
        headers={"Cache-Control": "public, max-age=31536000, immutable"},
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
    # Через client_key, а не сырым request.client.host: при доверенном прокси
    # там оказывается то, что стояло в X-Forwarded-For, и ключом словаря (и
    # строкой в логе) стала бы присланная строка любой длины и любого вида.
    client = throttle.client_key(request.client.host if request.client else None)
    if wait := throttle.retry_after(client):
        # Пароль во время паузы не проверяется вовсе - в том числе верный.
        # Иначе пауза не стоила бы перебору ничего: он продолжал бы слать
        # варианты и получил бы вход ровно в тот момент, когда угадал. Себя
        # этим не запереть: пауза короткая, отсчитывается от последней ошибки
        # и снимается сама, а верный пароль после неё обнуляет счётчик.
        log.debug("Панель: вход с %s отклонён, пауза ещё %s с", client, wait)
        return templates.TemplateResponse(
            request,
            "login.html",
            {
                "error": f"Слишком много неудачных попыток, подождите {wait} с",
                "version": __version__,
            },
            status_code=429,
            # Retry-After - чтобы «когда можно снова» было видно не только
            # человеку на странице, но и в самом ответе.
            headers={"Retry-After": str(wait)},
        )
    if not admin_session.password_matches(password):
        throttle.record_failure(client)
        log.warning("Панель: неудачный вход с %s", client)
        return templates.TemplateResponse(
            request,
            "login.html",
            {"error": "Неверный пароль", "version": __version__},
            status_code=401,
        )

    # Верный пароль снимает накопленные неудачи: иначе четыре опечатки подряд
    # висели бы до конца паузы и следующая ошибка - уже после входа - закрыла
    # бы панель тому, кто пароль знает.
    throttle.record_success(client)
    token, _ = await admin_session.create_session(
        request.headers.get("user-agent"),
        # Тот же разобранный адрес, что и у паузы: в строке сессии в базе не
        # место присланному тексту произвольной длины.
        None if client == throttle.UNKNOWN_CLIENT else client,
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


# --- Интеграции -------------------------------------------------------------
#
# Ключи живут в таблице integration_keys, выпуск и хеширование - в spool/auth.py,
# запросы - в spool/repository.py. Панель не заводит ничего своего: те же ключи
# выпускает и отзывает `spool keys`, и разъехаться две двери к одному замку не
# должны.

#: Значение только что выпущенного ключа, ожидающее показа: хеш cookie сессии
#: -> (id ключа, значение, когда протухнет, по monotonic).
#:
#: В памяти процесса, а не в базе: в базе лежит только хеш, и складывать туда
#: значение хотя бы на минуту значило бы отменить единственную гарантию, ради
#: которой хеш и хранится. И не в адресе редиректа: путь запроса попадает в
#: журнал доступа uvicorn, а значению ключа в логах не место.
#:
#: Ключ словаря - хеш cookie, то есть значение достаётся ровно той сессии,
#: которая ключ выпустила: вкладка другого вошедшего чужой ключ не подхватит.
#:
#: Панель живёт в одном процессе с REST (`spool api` поднимает uvicorn без
#: воркеров), поэтому POST и следующий за ним GET приходят в ту же память. Цена
#: решения честная: перезапуск сервиса ровно между выпуском и показом теряет
#: значение - такой ключ отзывают и выпускают заново, как любой потерянный.
_issued_values: dict[str, tuple[int, str, float]] = {}

#: Сколько значение ждёт своего показа. Штатно его забирает редирект через доли
#: секунды; срок нужен на случай, когда страница так и не открылась (закрыли
#: вкладку, оборвалась сеть) - секрету незачем лежать в памяти до перезапуска.
ISSUED_VALUE_TTL = 300.0

#: Cookie с номером ключа, значение которого ещё не показывали. Подробности -
#: у `_pending_key_id`.
PENDING_KEY_COOKIE = "spool_pending_key"

#: Сколько живёт эта пометка. Заведомо дольше ISSUED_VALUE_TTL: значение к тому
#: моменту уже выметено из памяти, а сказать «ключ #N выпущен, а значение вы так
#: и не увидели» надо как раз тому, кто вернулся в панель позже.
PENDING_KEY_COOKIE_TTL = 24 * 60 * 60

#: Верхняя граница срока действия ключа - сто лет.
#:
#: Без неё `datetime.now(UTC) + timedelta(days=...)` падает на пользовательском
#: вводе: 99999999 даёт OverflowError «date value out of range», 10**20 -
#: OverflowError уже внутри timedelta. Человек получал голую 500 с трейсбеком
#: ровно там, где страница обещает объяснить, что введено не так.
#:
#: Сто лет, а не «лишь бы не переполнилось» (datetime.max - это ~2.9 млн дней):
#: граница должна читаться как осмысленный предел, а не как разрядность типа.
#: Сто лет - это уже «бессрочно» на языке людей, и для такого ключа в форме
#: есть честный способ сказать это прямо - пустое поле.
MAX_EXPIRES_DAYS = 36525

#: Верхняя граница имени ключа. Имя - подпись «чей это ключ», а не описание:
#: «Claude Code на ноутбуке» укладывается с запасом. Без границы имя в 100 000
#: символов доезжало и до базы, и до разметки списка - страница после этого
#: весит сотни килобайт. Это не защита (форму заполняет тот же администратор,
#: которому панель и так принадлежит), а опрятность.
MAX_KEY_NAME_LENGTH = 200

#: Текст ошибки sqlite про отсутствующую таблицу ключей.
#:
#: Своя копия, а не импорт из spool/auth.py: там она жила ради фолбэка «нет
#: таблицы - работаем по SPOOL_API_TOKEN», и #32 убрал её вместе с фолбэком -
#: ни один вход теперь не стартует, пока не накачены все миграции пакета.
#: Панели она всё же нужна: схему можно откатить под уже работающим процессом
#: (восстановили старый дамп), и вкладка, открытая до этого, должна получить
#: команду `spool migrate`, а не трейсбек.
#:
#: Сверяем вместе с именем таблицы, а не по одной подстроке «no such table»: та
#: матчит любую отсутствующую таблицу, и поломка чужой части схемы молча
#: выдавалась бы за непринятую миграцию 005.
MISSING_KEYS_TABLE_ERROR = "no such table: integration_keys"


def _remember_issued_value(session: dict, key_id: int, value: str) -> None:
    """Кладёт значение до первого показа. Подробности - у _issued_values.

    Слот у сессии один, и второй выпуск подряд затирает непоказанное значение
    первого. В браузере такого не бывает: выпуск отвечает редиректом, и
    значение показывается до того, как форму можно отправить снова.
    """
    now = time.monotonic()
    # Заодно выметаем невостребованное: заводить планировщик ради словаря, в
    # который пишут по разу на выпущенный ключ, незачем.
    for stale in [
        token_hash for token_hash, (_, _, deadline) in _issued_values.items() if deadline <= now
    ]:
        del _issued_values[stale]
    _issued_values[session["token_hash"]] = (key_id, value, now + ISSUED_VALUE_TTL)


def _take_issued_value(session: dict) -> tuple[int, str] | None:
    """Забирает значение на показ - ровно один раз.

    pop, а не чтение: второй раз значение брать неоткуда, и обновление страницы
    обязано это подтверждать, а не делать вид, что ключ где-то лежит.
    """
    stored = _issued_values.pop(session["token_hash"], None)
    if stored is None:
        return None
    key_id, value, deadline = stored
    return None if deadline <= time.monotonic() else (key_id, value)


def _is_missing_keys_table(exc: aiosqlite.OperationalError) -> bool:
    """Та ли это ошибка базы, которая чинится `spool migrate`. См. MISSING_KEYS_TABLE_ERROR."""
    return MISSING_KEYS_TABLE_ERROR in str(exc)


def _pending_key_id(request: Request) -> int | None:
    """Номер ключа, значение которого выпустили, но так и не показали.

    Перезапуск процесса ровно между выпуском и показом теряет значение молча:
    строка в базе есть, ключ действует бессрочно, а показать его уже нечем - и
    отличить это от обычной загрузки списка было нельзя. Пометка закрывает
    ровно эту щель: POST кладёт номер ключа в cookie, а GET, не нашедший
    значения в памяти, по ней и говорит, что случилось.

    В cookie, а не в admin_sessions: пометка обязана пережить перезапуск, а
    единственное, что его переживает, - это база и браузер. Колонка в базе
    потребовала бы миграции ради одного флага; cookie живёт у того же браузера,
    что и сессия, и приезжает обратно тем же запросом. Секрета в ней нет -
    номер ключа и так стоит первой колонкой в списке и уходит в лог выпуска.

    Разбираем строго: значение приходит из запроса, и `int()` на нём - это
    ValueError на «abc» посреди отрисовки страницы.
    """
    raw = request.cookies.get(PENDING_KEY_COOKIE, "")
    return int(raw) if raw.isascii() and raw.isdigit() else None


def _local_time(value: str | None) -> str:
    """Время из базы для чтения глазами: в зоне машины и с её пометкой.

    В базе время хранится в UTC, и печатать его как есть нельзя: ключ,
    отозванный в 01:02 по местному времени, показывался бы вчерашним числом. По
    этой же строке человек решает, жив ли ключ, - поэтому и год, и имя зоны.

    Своя копия, а не импорт одноимённой функции из spool/cli.py: тянуть в
    веб-процесс модуль команд, а с ним typer и весь CLI, ради одной строки
    формата - плохой обмен.
    """
    moment = from_db_time(value)
    return f"{moment.astimezone():%d.%m.%Y %H:%M %Z}" if moment else "-"


def _key_view(row: dict[str, Any]) -> dict[str, Any]:
    """Строка списка ключей в том виде, в каком её видит страница.

    Поля перечислены поимённо, а не отдаётся строка базы целиком, потому что в
    строке лежит key_hash. Человеку он бесполезен, а на странице это лишний
    показ содержимого базы; явный список делает его отсутствие свойством кода,
    а не обещанием шаблона: чтобы хеш попал в разметку, его придётся дописать
    сюда руками.
    """
    expires_at = from_db_time(row["expires_at"])
    if row["revoked_at"]:
        state, tone = f"отозван {_local_time(row['revoked_at'])}", "bad"
    elif expires_at is not None and expires_at <= datetime.now(UTC):
        state, tone = "истёк", "bad"
    else:
        state, tone = "действует", "ok"
    return {
        "id": row["id"],
        "name": row["name"],
        "prefix": row["prefix"],
        "scope": row["scope"],
        "created_at": _local_time(row["created_at"]),
        # «Бессрочно», а не прочерк: пустая клетка читается как «не знаем», а
        # это как раз то, что стоит заметить - такой ключ сам не перестанет
        # работать никогда.
        "expires_at": _local_time(row["expires_at"]) if row["expires_at"] else "бессрочно",
        "last_used_at": (
            _local_time(row["last_used_at"]) if row["last_used_at"] else "не использовался"
        ),
        # Адрес справочный: это адрес соединения, каким его видит сервис, и на
        # решение о доступе он не влияет.
        "last_used_ip": row["last_used_ip"] or "",
        "state": state,
        "tone": tone,
        "revocable": not row["revoked_at"],
    }


async def _integrations_page(
    request: Request,
    session: dict,
    issued: tuple[int, str] | None = None,
    lost: int | None = None,
    error: str | None = None,
    status_code: int = 200,
) -> Response:
    """Страница «Интеграции»: список ключей, а к нему - показ значения и отказы."""
    context: dict[str, Any] = {
        "token_header": auth.TOKEN_HEADER,
        # Пустой SPOOL_API_TOKEN - режим без авторизации: колонка «действует»
        # говорит про сам ключ, а сервис при этом пускает вообще всех. Об этом
        # надо сказать вслух, иначе список читается как «доступ ограничен».
        "api_token_set": bool(settings.api_token),
    }
    try:
        async with connect() as conn:
            rows = await repository.list_integration_keys(conn)
    except aiosqlite.OperationalError as exc:
        if not _is_missing_keys_table(exc):
            raise
        # Сервис обновили, а миграцию 005 не накатили. Пятисотка была бы здесь
        # молчанием: из неё не следует, что чинится это одной командой. Форму
        # выпуска страница в таком состоянии не показывает - выпускать некуда.
        return _page(
            request,
            "integrations.html",
            session,
            status_code=503,
            keys=None,
            issued=None,
            lost=None,
            error=None,
            **context,
        )
    keys = [_key_view(row) for row in rows]
    shown = None
    if issued is not None:
        key_id, value = issued
        shown = {"value": value, "key": next((k for k in keys if k["id"] == key_id), None)}
    # Про потерю говорим только про ключ, который в базе есть и ещё не отозван:
    # на отозванный человек уже отреагировал, и повторять ему нечего.
    lost_key = None
    if shown is None and lost is not None:
        lost_key = next((k for k in keys if k["id"] == lost and k["revocable"]), None)
    return _page(
        request,
        "integrations.html",
        session,
        status_code=status_code,
        keys=keys,
        issued=shown,
        lost=lost_key,
        error=error,
        **context,
    )


@router.get("/integrations")
async def integrations_page(request: Request) -> Response:
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    issued = _take_issued_value(session)
    pending = _pending_key_id(request)
    response = await _integrations_page(request, session, issued=issued, lost=pending)
    if pending is not None:
        # Пометка одноразовая, как и сам показ: этот ответ либо показал
        # значение, либо объяснил, что показывать нечего, - и во второй раз
        # говорить про ключ #N уже нечего.
        response.delete_cookie(PENDING_KEY_COOKIE, path="/admin")
    return response


@router.post("/integrations/issue")
async def issue_integration_key(
    request: Request,
    name: str = Form(""),
    expires_days: str = Form(""),
    scope: str = Form(auth.DEFAULT_SCOPE),
    csrf_token: str = Form(""),
) -> Response:
    """Выпускает ключ и уводит на страницу, где значение показывается один раз."""
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    if not admin_session.csrf_ok(session, csrf_token):
        return HTMLResponse("CSRF-токен не совпал, обновите страницу", status_code=403)

    name = name.strip()
    if not name:
        return await _integrations_page(
            request,
            session,
            error="Имя ключа пустое: по нему потом узнают, чей это ключ.",
            status_code=400,
        )
    if len(name) > MAX_KEY_NAME_LENGTH:
        return await _integrations_page(
            request,
            session,
            error=(
                f"Имя ключа длиннее {MAX_KEY_NAME_LENGTH} символов. Это подпись "
                "«чей это ключ», а не описание интеграции."
            ),
            status_code=400,
        )
    # Срок разбираем сами, а не объявляем поле числом: на «сто дней» FastAPI
    # ответил бы заготовкой 422 с английским текстом про валидацию вместо
    # страницы, на которой видно, что именно введено не так.
    expires_at = None
    raw_days = expires_days.strip()
    if raw_days:
        # Разбираем строже, чем int(): тот щедрее подписи поля - принимает
        # «+7», «1_0» (это десять) и не-ASCII цифры, так что арабо-индийская
        # «٥» молча давала пятидневный ключ. Минус пропускаем сюда намеренно:
        # он доедет до проверки ниже и получит объяснение про положительное
        # число вместо общего «задаётся числом дней».
        digits = raw_days.removeprefix("-")
        if not (digits.isascii() and digits.isdigit()):
            return await _integrations_page(
                request,
                session,
                error="Срок действия задаётся числом дней - или оставьте поле пустым.",
                status_code=400,
            )
        days = int(raw_days)
        if days < 1:
            # Ноль и отрицательное дали бы ключ, истёкший в момент выпуска, -
            # это почти наверняка опечатка, а не желание выпустить мёртвый ключ.
            return await _integrations_page(
                request,
                session,
                error="Срок действия должен быть положительным числом дней.",
                status_code=400,
            )
        if days > MAX_EXPIRES_DAYS:
            # Проверяем до timedelta: на 10**20 переполняется уже она сама, и
            # человек получал 500 с трейсбеком вместо страницы с объяснением.
            return await _integrations_page(
                request,
                session,
                error=(
                    f"Срок действия больше {MAX_EXPIRES_DAYS} дней (это сто лет). "
                    "Ключ на такой срок - это бессрочный ключ: оставьте поле пустым."
                ),
                status_code=400,
            )
        expires_at = datetime.now(UTC) + timedelta(days=days)

    # Значение из формы не доверяем: подобрать список из <select> ничего не
    # стоит, а неизвестная область уехала бы в базу мимо CHECK - и ключ стал
    # бы неработоспособным молча.
    if scope not in auth.SCOPES:
        return await _integrations_page(
            request,
            session,
            error=f"Неизвестная область действия: допустимы {', '.join(auth.SCOPES)}",
            status_code=400,
        )

    try:
        value, row = await auth.issue_key(name, expires_at, scope)
    except aiosqlite.OperationalError as exc:
        if not _is_missing_keys_table(exc):
            raise
        # Ровно то же, что видит GET в этом состоянии: 503 и команда, которой
        # чинится. Сюда попадают из вкладки, открытой до отката схемы, - и
        # трейсбек там объясняет меньше всего.
        return await _integrations_page(request, session)
    # В лог - номер и имя, но не значение: журнал переживает и вкладку, и
    # страницу, а значение ключа за пределами одного показа существовать не должно.
    log.info("Панель: выпущен ключ интеграции #%s «%s»", row["id"], row["name"])
    _remember_issued_value(session, row["id"], value)
    # 303 на GET, как и у остальных действий панели: обновление страницы после
    # показа не должно выпускать второй ключ.
    response = RedirectResponse("/admin/integrations", status_code=303)
    # Пометка «значение ключа #N ещё не показывали» - см. _pending_key_id.
    # Номер ключа, а не значение: значение в адресах и заголовках не появляется.
    response.set_cookie(
        PENDING_KEY_COOKIE,
        str(row["id"]),
        httponly=True,
        samesite="strict",
        max_age=PENDING_KEY_COOKIE_TTL,
        path="/admin",
    )
    return response


@router.post("/integrations/{key_id}/revoke")
async def revoke_integration_key(
    request: Request, key_id: int, csrf_token: str = Form(""), confirm: str = Form("")
) -> Response:
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    if not admin_session.csrf_ok(session, csrf_token):
        return HTMLResponse("CSRF-токен не совпал, обновите страницу", status_code=403)
    if confirm != "yes":
        # Подтверждение отдельной галочкой - как у отправки сообщения: отзыв
        # ломает работающую интеграцию сразу, а обратно ключ не выдаётся, и
        # промах мимо кнопки здесь дороже лишнего клика.
        return HTMLResponse("Отзыв не подтверждён", status_code=400)

    rows: list[dict[str, Any]] = []
    try:
        async with connect() as conn:
            async with transaction(conn):
                revoked = await repository.revoke_integration_key(conn, key_id)
            if not revoked:
                # «Нет такого» и «уже отозван» чинятся по-разному, поэтому и
                # отвечаем по-разному, а не общим «не вышло».
                rows = await repository.list_integration_keys(conn)
    except aiosqlite.OperationalError as exc:
        if not _is_missing_keys_table(exc):
            raise
        # То же, что и у выпуска выше: 503 с командой, а не голая пятисотка.
        return await _integrations_page(request, session)
    if not revoked:
        row = next((row for row in rows if row["id"] == key_id), None)
        if row is None:
            return HTMLResponse(f"Нет ключа с id {key_id}", status_code=404)
        return HTMLResponse(
            f"Ключ #{key_id} уже отозван {_local_time(row['revoked_at'])} - "
            "обновите страницу",
            status_code=409,
        )
    log.info("Панель: отозван ключ интеграции #%s", key_id)
    return RedirectResponse("/admin/integrations", status_code=303)


# --- Сессии панели ----------------------------------------------------------
#
# До сих пор сессия гасилась только двумя способами: выход убивал свою, смена
# SPOOL_ADMIN_PASSWORD - все разом. Забытая на чужом компьютере вкладка не
# закрывалась ничем, кроме смены пароля, то есть ценой отключения и собственных
# входов; посмотреть, сколько сессий вообще живо, можно было только запросом к
# базе. Раздел закрывает обе дыры.

#: Сколько символов user-agent показывается в списке. Строку присылает клиент,
#: то есть это чужой ввод: от разметки его защищает автоэкранирование Jinja2 (и
#: CSP панели вторым рубежом), а от распухшей на весь экран ячейки - вот эта
#: граница. Двухсот символов хватает любому настоящему user-agent с запасом:
#: самые многословные браузеры укладываются в полторы сотни.
MAX_USER_AGENT_SHOWN = 200


def _printable(value: str) -> str:
    """Заменяет непечатаемое в чужой строке на видимый знак замены U+FFFD.

    Значение HTTP-заголовка - это байты, и кодировки в нём не объявлено: h11
    разбирает его как latin-1, поэтому браузер, приславший UTF-8, кладёт в базу
    мозаику вида "Ð¯Ð½Ð´ÐµÐºÑ". Угадывать кодировку обратно панель не берётся:
    на честном latin-1 user-agent такая догадка испортила бы настоящее
    значение, а настоящие браузеры шлют в этом заголовке только ASCII - мозаика
    тут признак не браузера, и показать её как есть честнее, чем гадать.

    Чинить надо не мозаику, а невидимое. Байты 0x80-0x9F (управляющие C1)
    доезжают до базы как есть, но на странице не рисуются ничем: строка
    выглядит короче и не такой, какая она на самом деле, и разглядеть подделку
    в справочной колонке нельзя. Замена ничего не угадывает - она показывает,
    что в этом месте значения не текст.
    """
    return "".join(ch if ch.isprintable() else "\ufffd" for ch in value)


def _session_view(row: dict[str, Any], current_token_hash: str) -> dict[str, Any]:
    """Строка списка сессий в том виде, в каком её видит страница.

    Поля перечислены поимённо, а не отдаётся строка базы целиком, потому что в
    ней лежат token_hash и csrf_token: первый - содержимое базы, которому на
    экране не место, второй - настоящий секрет этой сессии, и напечатать его в
    чужой строке значило бы раздать всем вошедшим ключ к формам друг друга.
    Явный список делает их отсутствие свойством кода, а не обещанием шаблона.
    """
    user_agent = (row["user_agent"] or "").strip()
    shown_agent = _printable(user_agent[:MAX_USER_AGENT_SHOWN])
    if len(user_agent) > MAX_USER_AGENT_SHOWN:
        shown_agent += "..."
    return {
        "public_id": admin_session.public_id(row["token_hash"]),
        "created_at": _local_time(row["created_at"]),
        "expires_at": _local_time(row["expires_at"]),
        # «Не отмечалось», а не прочерк: пустая клетка читается как «мы не
        # знаем», тогда как это точный факт - с наката миграции сессия ни разу
        # не открывала панель.
        "last_seen_at": (
            _local_time(row["last_seen_at"]) if row["last_seen_at"] else "не отмечалось"
        ),
        # Адрес соединения, каким его видел вход, - тот же разобранный IP, что
        # уходит в счётчик паузы (throttle.client_key). Присланного текста тут
        # не бывает: X-Forwarded-For сервис не читает, пока не задан
        # SPOOL_TRUSTED_PROXIES, а неразобранный адрес не пишется вовсе.
        "remote_addr": row["remote_addr"] or "неизвестен",
        "user_agent": shown_agent or "не указан",
        # Своя сессия помечена, потому что кнопка на этой строке значит другое:
        # это выход, а не отзыв чужого доступа.
        "current": row["token_hash"] == current_token_hash,
    }


@router.get("/sessions")
async def sessions_page(request: Request) -> Response:
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    rows = await admin_session.list_sessions()
    return _page(
        request,
        "sessions.html",
        session,
        sessions=[_session_view(row, session["token_hash"]) for row in rows],
        session_hours=settings.admin_session_hours,
    )


@router.post("/sessions/{public_id}/close")
async def close_admin_session(
    request: Request, public_id: str, csrf_token: str = Form("")
) -> Response:
    """Гасит одну сессию. Свою - это и есть выход.

    Подтверждения галочкой здесь нет, в отличие от отзыва ключа и отправки
    сообщения. Промах мимо кнопки чинится входом по паролю: закрытая сессия не
    ломает работающую интеграцию и не пишет живому человеку, - а лишний клик на
    каждое закрытие стоил бы дороже этой ошибки.
    """
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    if not admin_session.csrf_ok(session, csrf_token):
        return HTMLResponse("CSRF-токен не совпал, обновите страницу", status_code=403)

    # Ищем по списку живых, а не запросом по имени: public_id - это хеш от
    # token_hash, и обратно он не считается. Список короткий (это входы в
    # панель, а не трафик), так что перебор здесь дешевле колонки в базе.
    rows = await admin_session.list_sessions()
    target = next(
        (row for row in rows if admin_session.public_id(row["token_hash"]) == public_id), None
    )
    if target is None or not await admin_session.close_session(target["token_hash"]):
        # Единственная причина - список на экране устарел: сессию уже закрыли
        # из другой вкладки или она истекла сама.
        return HTMLResponse(
            "Такой сессии больше нет - она уже закрыта или истекла, обновите страницу",
            status_code=404,
        )

    if target["token_hash"] == session["token_hash"]:
        # Закрыли свою - значит, вышли. Дальше всё как в /admin/logout: cookie
        # убираем, чтобы браузер не носил мёртвое значение до конца его срока,
        # и уводим на форму входа.
        log.info("Панель: закрыта своя сессия - это выход")
        response = _login_redirect()
        response.delete_cookie(admin_session.COOKIE_NAME)
        return response
    # В лог - когда сессия начиналась и с какого адреса, но не user_agent: его
    # присылает клиент, и подделанная строка разошлась бы в журнале на
    # несколько поддельных записей (та же причина, что у throttle.client_key).
    log.info(
        "Панель: закрыта сессия, начатая %s с адреса %s",
        target["created_at"], target["remote_addr"] or "?",
    )
    return RedirectResponse("/admin/sessions", status_code=303)
