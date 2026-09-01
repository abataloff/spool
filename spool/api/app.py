"""REST API поверх архива - для воркеров и всего, что не умеет MCP."""

import uuid
from contextlib import asynccontextmanager
from datetime import datetime

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel

from spool import __version__, repository
from spool.config import settings
from spool.db import connect


async def require_token(x_spool_token: str | None = Header(default=None)) -> None:
    if settings.api_token and x_spool_token != settings.api_token:
        raise HTTPException(status_code=401, detail="Неверный или отсутствующий X-Spool-Token")


@asynccontextmanager
async def lifespan(app: FastAPI):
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


app = FastAPI(
    title="spool",
    version=__version__,
    lifespan=lifespan,
    dependencies=[Depends(require_token)],
)


class SendRequest(BaseModel):
    chat_id: int
    text: str
    reply_to_external_id: int | None = None
    idempotency_key: str | None = None


class MarkReadRequest(BaseModel):
    consumer: str
    chat_id: int
    up_to_message_id: int | None = None


@app.get("/health")
async def health() -> dict[str, str]:
    async with connect() as conn:
        await conn.execute("SELECT 1")
    # Версию отдаём наружу, чтобы по живому сервису было видно, какой образ крутится.
    return {"status": "ok", "version": __version__}


@app.get("/chats")
async def chats(
    consumer: str | None = None,
    unread_only: bool = False,
    limit: int = Query(50, le=500),
) -> list[dict]:
    async with connect() as conn:
        return await repository.list_chats(conn, consumer, unread_only, limit)


@app.get("/chats/{chat_id}/messages")
async def messages(
    chat_id: int,
    after_id: int | None = None,
    before_id: int | None = None,
    limit: int = Query(50, le=500),
) -> list[dict]:
    async with connect() as conn:
        return await repository.get_messages(conn, chat_id, after_id, before_id, limit)


@app.get("/search")
async def search(
    q: str,
    chat_id: int | None = None,
    since: datetime | None = None,
    limit: int = Query(50, le=500),
) -> list[dict]:
    async with connect() as conn:
        return await repository.search_messages(conn, q, chat_id, since, limit)


@app.post("/messages")
async def send(request: SendRequest) -> dict:
    """Кладёт сообщение в outbox. Фактическую отправку делает outbox-воркер."""
    async with connect() as conn:
        return await repository.enqueue_outbox(
            conn,
            request.chat_id,
            request.text,
            request.idempotency_key or str(uuid.uuid4()),
            request.reply_to_external_id,
        )


@app.post("/cursors")
async def cursors(request: MarkReadRequest) -> dict:
    async with connect() as conn:
        last_seen = await repository.mark_read(
            conn, request.consumer, request.chat_id, request.up_to_message_id
        )
    return {"consumer": request.consumer, "chat_id": request.chat_id, "last_seen_message_id": last_seen}
