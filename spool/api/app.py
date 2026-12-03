"""REST API поверх архива - для воркеров и всего, что не умеет MCP."""

import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

from spool import __version__, repository
from spool.admin.routes import SECURITY_HEADERS
from spool.admin.routes import router as admin_router
from spool.auth import (
    check_network_exposure,
    check_token_is_transferable,
    required_scope_for_route,
    resolve_scope,
    scope_allows,
    warn_if_keys_are_ignored,
)
from spool.config import settings
from spool.db import connect
from spool.media.serve import MediaUnavailableError, resolve_media_file
from spool.migrate import ensure_schema, schema_state

logger = logging.getLogger(__name__)

async def require_token(
    request: Request, x_spool_token: str | None = Header(default=None)
) -> None:
    """Секрет и его область - одной зависимостью на весь защищённый роутер.

    Область проверяется здесь, а не в эндпоинтах, ровно затем, чтобы её нельзя
    было забыть: перечень операций лежит в spool.auth рядом с определением
    области, и незнакомому маршруту там требуется write. Новый пишущий
    эндпоинт, добавленный в этот роутер мимо перечня, оказывается закрыт для
    read-ключей сам.
    """
    # Сама проверка живёт в spool.auth: то же правило применяет MCP по сети,
    # и разъехаться они не должны.
    #
    # Адрес клиента передаём туда же: по ключу интеграции он записывается в
    # last_used_ip, и в списке ключей видно не только «ходят», но и откуда.
    # request.client бывает None (например, при вызове через ASGI без
    # транспорта), поэтому берём его аккуратно.
    remote_addr = request.client.host if request.client else None
    granted = await resolve_scope(x_spool_token, remote_addr)
    if granted is None:
        raise HTTPException(status_code=401, detail="Неверный или отсутствующий X-Spool-Token")

    # Шаблон маршрута, а не request.url.path: в перечне областей у пути
    # параметры стоят в фигурных скобках, и сверять с ним готовый /chats/17/...
    # бессмысленно. К зависимостям маршрут уже подобран, так что route в scope
    # есть; фолбэк на сам путь оставлен на случай, если однажды не окажется, -
    # он тоже промахнётся мимо перечня, то есть потребует write, а не откроет
    # эндпоинт всем.
    route = request.scope.get("route")
    path = getattr(route, "path", request.url.path)
    required = required_scope_for_route(request.method, path)
    if not scope_allows(granted, required):
        # 403, а не 401: секрет верный и повторная авторизация ничего не
        # изменит - у ключа просто нет таких прав. 401 отправил бы клиента
        # искать проблему в самом ключе, а чинится это выпуском ключа с
        # областью write.
        # Операцию называем в тексте, а не описываем «отправку и очереди»:
        # сюда попадает любая операция, которой не хватило прав, включая
        # читающую, забытую в перечне (умолчание там - write). Фиксированный
        # текст про отправку отправлял бы человека искать отправку там, где её
        # нет, и разбирать это как поломку сервиса. В MCP так уже сделано -
        # там в тексте стоит имя инструмента.
        #
        # method и path - свои, не чужой ввод: метод сверен маршрутизацией, а
        # path это шаблон маршрута из кода (фолбэк на request.url.path тоже
        # безопасен - он уже прошёл разбор URL и в detail уезжает JSON-строкой).
        raise HTTPException(
            status_code=403,
            detail=(
                "Ключ выпущен с областью read - это доступ только на чтение. "
                f"{request.method} {path} требует ключа с областью write."
            ),
        )


@asynccontextmanager
async def lifespan(app: FastAPI):
    # API отдаёт весь архив личной переписки и умеет отправлять сообщения от
    # имени бота, поэтому небезопасную комбинацию «без токена и не на loopback»
    # запрещаем прямо на старте, а не ждём, пока открытый порт кто-то найдёт.
    check_network_exposure(settings.api_host, "API", "SPOOL_API_HOST")
    check_token_is_transferable()
    # Пула больше нет, прогревать нечего. Вместо этого проверяем на старте, что
    # база доступна и миграции накачены все - иначе первое же обращение упало бы
    # с невнятной ошибкой про отсутствующую таблицу. Проверка общая с
    # коллектором и воркерами: своя копия «есть ли таблица messages» ловила
    # только пустую базу и пропускала недокаченные миграции (#32).
    async with connect() as conn:
        await ensure_schema(conn)
    # Отдельно от check_network_exposure, потому что ответ лежит в базе:
    # при пустом токене выпущенные ключи границей доступа не служат, и
    # сказать об этом надо на старте.
    await warn_if_keys_are_ignored()
    yield


app = FastAPI(title="spool", version=__version__, lifespan=lifespan)

# Веб-панель живёт в том же приложении: база одна, отдельный процесс ничего не
# дал бы. Роутер подключается всегда, но без SPOOL_ADMIN_PASSWORD панель
# выключена: форма входа отвечает 503, а уже выданные сессии перестают
# действовать - см. spool/admin/routes.py.
app.include_router(admin_router)


@app.middleware("http")
async def admin_security_headers(request, call_next):
    """Защитные заголовки на ответы панели.

    Только на /admin: программному API они не нужны, а панель открывают в
    браузере, где cookie сессии лежит рядом с чужим текстом и чужими файлами.
    """
    response = await call_next(request)
    if request.url.path.startswith("/admin"):
        response.headers.update(SECURITY_HEADERS)
    return response

# Токен требуют все эндпоинты, кроме /health: он нужен healthcheck'ам и
# мониторингу, которых неудобно учить секретам. Поэтому зависимость висит не на
# приложении, а на этом роутере - новые эндпоинты добавлять сюда, а не в app.
protected = APIRouter(dependencies=[Depends(require_token)])


class SendRequest(BaseModel):
    chat_id: int
    text: str
    reply_to_external_id: int | None = None
    idempotency_key: str | None = None
    # Режим разметки Bot API: MarkdownV2 | HTML | Markdown. Пусто - без
    # форматирования. Значение и длину текста проверяет repository, чтобы
    # правило было одно на REST, MCP и CLI.
    parse_mode: str | None = None


class MarkReadRequest(BaseModel):
    consumer: str
    chat_id: int
    up_to_message_id: int | None = None


# response_model=None: ответ бывает и словарём, и JSONResponse с кодом 503,
# а по объединению типов FastAPI схему вывести не может.
@app.get("/health", response_model=None)
async def health() -> dict[str, str] | JSONResponse:
    """Единственный эндпоинт без токена - статус, версия и состояние схемы;
    ничего чувствительного сюда добавлять нельзя."""
    async with connect() as conn:
        # Заодно и проверка живости базы: состояние схемы читается запросами к
        # ней, так что прежний отдельный SELECT 1 ничего бы не добавил.
        #
        # Состояние схемы здесь потому, что расхождение версии образа с версией
        # базы иначе живёт в одной строке лога, напечатанной при старте: откат
        # образа на версию младше базы сервис переживает с предупреждением - и
        # мониторинг, который дёргает /health, остаётся зелёным сколь угодно
        # долго при заведомо несогласованной схеме.
        state = await schema_state(conn)

    # Версию отдаём наружу, чтобы по живому сервису было видно, какой образ
    # крутится. Подробностей о схеме здесь нет намеренно: эндпоинт без токена.
    body = {"status": "ok", "version": __version__, "schema": state}

    # Ответ остаётся 200 при "ahead": на такой схеме сервис чаще всего работает,
    # а откат образа - уже аварийная мера; красный healthcheck принялся бы
    # перезапускать единственный поднявшийся контейнер. Расхождение отдаём
    # полем - его читают мониторинг и человек, а не рестарт-политика Docker.
    #
    # А вот "behind" - другое дело: код ждёт таблиц, которых в базе нет, и
    # запросы к ним будут падать. Стартовать на такой базе сервис отказывается,
    # значит и признавать себя здоровым, доехав до неё на ходу (подменили файл,
    # восстановили старый бэкап), он не должен. Отвечаем 503: пусть авария
    # будет видна сразу, а не всплывёт на первом же запросе к новой таблице.
    if state == "behind":
        body["status"] = "error"
        return JSONResponse(body, status_code=503)
    return body


@protected.get("/chats")
async def chats(
    consumer: str | None = None,
    unread_only: bool = False,
    limit: int = Query(50, le=500),
) -> list[dict]:
    async with connect() as conn:
        return await repository.list_chats(conn, consumer, unread_only, limit)


@protected.get("/chats/{chat_id}/messages")
async def messages(
    chat_id: int,
    after_id: int | None = None,
    before_id: int | None = None,
    limit: int = Query(50, le=500),
) -> list[dict]:
    async with connect() as conn:
        return await repository.get_messages(conn, chat_id, after_id, before_id, limit)


@protected.get("/search")
async def search(
    q: str,
    chat_id: int | None = None,
    since: datetime | None = None,
    limit: int = Query(50, le=500),
) -> list[dict]:
    async with connect() as conn:
        return await repository.search_messages(conn, q, chat_id, since, limit)


@protected.get("/reactions/{external_chat_id}/{external_message_id}")
async def reactions(external_chat_id: str, external_message_id: int) -> dict:
    """Раскладка реакций по посту: какие эмодзи и сколько их сейчас.

    Адресация внешняя - id чата и message_id Telegram, то есть ровно то, чем
    пост знает внешний потребитель. Внутренний chat_id тут не годится: реакция
    приходит и на сообщение, которого в архиве нет, а значит нет и чата.

    Пост без реакций - это пустая раскладка и 200, а не 404: «реакций пока
    нет» для рейтинга такой же ответ, как и любой другой, и отличать его от
    опечатки в id сервису всё равно нечем.
    """
    async with connect() as conn:
        return await repository.get_reactions(conn, external_chat_id, external_message_id)


@protected.post("/messages")
async def send(request: SendRequest) -> dict:
    """Кладёт сообщение в outbox. Фактическую отправку делает outbox-воркер."""
    async with connect() as conn:
        try:
            return await repository.enqueue_outbox(
                conn,
                request.chat_id,
                request.text,
                request.idempotency_key or str(uuid.uuid4()),
                request.reply_to_external_id,
                request.parse_mode,
            )
        except repository.OutboxValidationError as exc:
            # Негодный ввод - 400 с текстом проверки: без этого FastAPI отдал бы
            # 500, как будто сломался сервис, а не запрос.
            raise HTTPException(status_code=400, detail=str(exc)) from exc


@protected.post("/cursors")
async def cursors(request: MarkReadRequest) -> dict:
    async with connect() as conn:
        last_seen = await repository.mark_read(
            conn, request.consumer, request.chat_id, request.up_to_message_id
        )
    return {
        "consumer": request.consumer,
        "chat_id": request.chat_id,
        "last_seen_message_id": last_seen,
    }


@protected.get("/media/{media_id}")
async def media(media_id: int) -> FileResponse:
    """Отдаёт скачанный файл вложения по id записи media_files.

    id и статус приходят в сообщениях (`media_status`, `media_local_path`);
    файл отдаётся только у записей со статусом done. Проверки пути и типа
    живут в spool.media.serve - тем же кодом пользуется веб-панель.
    """
    try:
        file_path, media_type = await resolve_media_file(media_id)
    except MediaUnavailableError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc
    # attachment на всё: архив отдаёт файлы для сохранения, а не для просмотра
    # в браузере, и на открытой странице чужое вложение уже ничего не значит.
    # Имя файла не подставляем сознательно: настоящего имени в media_files нет
    # (в БД лежит только служебное <file_unique_id>.<ext>), так что подставить
    # можно лишь бессмысленную для человека строку - а цена ошибки в её
    # экранировании (кавычки, перевод строки, не-ASCII с filename*) выше, чем
    # польза. Появится настоящее имя в записи - можно вернуться к вопросу.
    return FileResponse(
        file_path,
        media_type=media_type,
        headers={"Content-Disposition": "attachment"},
    )


app.include_router(protected)
