"""REST API поверх архива - для воркеров и всего, что не умеет MCP."""

import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import FileResponse
from pydantic import BaseModel

from spool import __version__, repository
from spool.config import settings
from spool.db import connect

logger = logging.getLogger(__name__)

# Адреса, на которых допустим запуск без токена: снаружи машины не достучаться.
# Кроме IPv4 и имени хоста сюда входит IPv6-loopback в обеих привычных формах:
# голой (`::1`, её ждёт uvicorn) и в квадратных скобках (`[::1]`, так пишут в
# URL и иногда переносят в конфиги). Обе однозначно означают loopback, поэтому
# принять лишнюю форму безопасно, а отвергнуть - ложное срабатывание.
LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1", "[::1]"}


async def require_token(x_spool_token: str | None = Header(default=None)) -> None:
    if settings.api_token and x_spool_token != settings.api_token:
        raise HTTPException(status_code=401, detail="Неверный или отсутствующий X-Spool-Token")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # API отдаёт весь архив личной переписки и умеет отправлять сообщения от
    # имени бота, поэтому небезопасную комбинацию «без токена и не на loopback»
    # запрещаем прямо на старте, а не ждём, пока открытый порт кто-то найдёт.
    if not settings.api_token:
        if settings.api_host not in LOOPBACK_HOSTS:
            raise RuntimeError(
                f"SPOOL_API_TOKEN пуст, а API слушает {settings.api_host} - вся личная "
                "переписка и отправка сообщений окажутся доступны без авторизации. "
                "Задайте SPOOL_API_TOKEN или слушайте только loopback "
                "(SPOOL_API_HOST=127.0.0.1)."
            )
        logger.warning(
            "SPOOL_API_TOKEN пуст: API работает без авторизации. Это допустимо "
            "только потому, что он слушает loopback (%s).",
            settings.api_host,
        )
    # Пула больше нет, прогревать нечего. Вместо этого проверяем на старте, что
    # база доступна и миграции накачены - иначе первое же обращение упало бы с
    # невнятной ошибкой про отсутствующую таблицу.
    async with connect() as conn:
        cursor = await conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'messages'"
        )
        if await cursor.fetchone() is None:
            raise RuntimeError(
                "В базе нет таблицы messages: выполните `spool migrate` перед запуском API"
            )
    yield


app = FastAPI(title="spool", version=__version__, lifespan=lifespan)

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


@app.get("/health")
async def health() -> dict[str, str]:
    """Единственный эндпоинт без токена - только статус и версия, ничего
    чувствительного сюда добавлять нельзя."""
    async with connect() as conn:
        await conn.execute("SELECT 1")
    # Версию отдаём наружу, чтобы по живому сервису было видно, какой образ крутится.
    return {"status": "ok", "version": __version__}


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


@protected.get("/media/{media_id}")
async def media(media_id: int) -> FileResponse:
    """Отдаёт скачанный файл вложения по id записи media_files.

    id и статус приходят в сообщениях (`media_status`, `media_local_path`);
    файл отдаётся только у записей со статусом done.
    """
    async with connect() as conn:
        cursor = await conn.execute(
            "SELECT status, local_path, mime_type FROM media_files WHERE id = ?",
            (media_id,),
        )
        row = await cursor.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail=f"Нет записи медиа с id {media_id}")
    status, local_path, mime_type = row["status"], row["local_path"], row["mime_type"]
    if status != "done" or not local_path:
        # 409, а не 404: запись существует, но её состояние не позволяет отдать
        # файл. 404 заставил бы клиента думать, что id неверный, хотя pending
        # или failed - временные состояния, а skipped - осознанное решение.
        raise HTTPException(
            status_code=409,
            detail=f"Файл не скачан: статус записи {media_id} - {status!r}, "
            "отдать можно только done",
        )
    # Путь в БД относительный; склеиваем с каталогом медиа и проверяем уже
    # разрешённый результат, а не строку: даже если в БД когда-нибудь попадёт
    # `../../etc/passwd` или симлинк наружу, эндпоинт не должен превращаться в
    # произвольное чтение файлов машины.
    media_root = settings.media_root
    file_path = (media_root / local_path).resolve()
    if not file_path.is_relative_to(media_root):
        logger.error(
            "Путь записи media_files id=%s выходит за каталог медиа: %r", media_id, local_path
        )
        raise HTTPException(
            status_code=404, detail=f"Файл записи {media_id} недоступен: некорректный путь"
        )
    if not file_path.is_file():
        # Запись есть, а файла нет - удалили руками или каталог не тот. Отдаём
        # внятную ошибку вместо трейсбека от FileResponse.
        raise HTTPException(
            status_code=404,
            detail=f"Файл записи {media_id} отсутствует на диске "
            "(скачан, но удалён или каталог медиа не тот)",
        )
    return FileResponse(file_path, media_type=mime_type or "application/octet-stream")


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


app.include_router(protected)
