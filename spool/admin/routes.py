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
        if auth.MISSING_KEYS_TABLE_ERROR not in str(exc):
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
            error=None,
            **context,
        )
    keys = [_key_view(row) for row in rows]
    shown = None
    if issued is not None:
        key_id, value = issued
        shown = {"value": value, "key": next((k for k in keys if k["id"] == key_id), None)}
    return _page(
        request,
        "integrations.html",
        session,
        status_code=status_code,
        keys=keys,
        issued=shown,
        error=error,
        **context,
    )


@router.get("/integrations")
async def integrations_page(request: Request) -> Response:
    session = await _current_session(request)
    if not session:
        return _login_redirect()
    return await _integrations_page(request, session, issued=_take_issued_value(session))


@router.post("/integrations/issue")
async def issue_integration_key(
    request: Request,
    name: str = Form(""),
    expires_days: str = Form(""),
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
    # Срок разбираем сами, а не объявляем поле числом: на «сто дней» FastAPI
    # ответил бы заготовкой 422 с английским текстом про валидацию вместо
    # страницы, на которой видно, что именно введено не так.
    expires_at = None
    if expires_days.strip():
        try:
            days = int(expires_days)
        except ValueError:
            return await _integrations_page(
                request,
                session,
                error="Срок действия задаётся числом дней - или оставьте поле пустым.",
                status_code=400,
            )
        if days < 1:
            # Ноль и отрицательное дали бы ключ, истёкший в момент выпуска, -
            # это почти наверняка опечатка, а не желание выпустить мёртвый ключ.
            return await _integrations_page(
                request,
                session,
                error="Срок действия должен быть положительным числом дней.",
                status_code=400,
            )
        expires_at = datetime.now(UTC) + timedelta(days=days)

    value, row = await auth.issue_key(name, expires_at)
    # В лог - номер и имя, но не значение: журнал переживает и вкладку, и
    # страницу, а значение ключа за пределами одного показа существовать не должно.
    log.info("Панель: выпущен ключ интеграции #%s «%s»", row["id"], row["name"])
    _remember_issued_value(session, row["id"], value)
    # 303 на GET, как и у остальных действий панели: обновление страницы после
    # показа не должно выпускать второй ключ.
    return RedirectResponse("/admin/integrations", status_code=303)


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
    async with connect() as conn:
        async with transaction(conn):
            revoked = await repository.revoke_integration_key(conn, key_id)
        if not revoked:
            # «Нет такого» и «уже отозван» чинятся по-разному, поэтому и
            # отвечаем по-разному, а не общим «не вышло».
            rows = await repository.list_integration_keys(conn)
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
