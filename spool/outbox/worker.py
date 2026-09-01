"""Отправка исходящих.

Всё исходящее идёт через очередь, а не напрямую из потребителей: так на всех
один рейт-лимит, ретраи переживают падение, а отправленное попадает в ту же
историю сообщений, что и входящее - иначе диалог в архиве односторонний.

В SQLite нет SELECT ... FOR UPDATE SKIP LOCKED, поэтому запись «арендуется»:
атомарный UPDATE переводит её из pending в sending, и с этого момента другой
воркер её не увидит. Отправка идёт уже вне транзакции - HTTP-запрос к Telegram
внутри открытой транзакции заблокировал бы запись во всю базу на секунды.
"""

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from typing import Any

import aiosqlite

from spool import repository
from spool.collector import build_sources
from spool.config import settings
from spool.db import connect, now_db_time, to_db_time, transaction
from spool.models import NormalizedMessage
from spool.sources.base import Source
from spool.sources.telegram.client import TelegramError

log = logging.getLogger(__name__)

# Bot API: не больше ~30 сообщений в секунду суммарно и 20 в минуту в одну группу.
# Держим заметный запас - штраф за превышение хуже, чем лишняя задержка.
GLOBAL_INTERVAL = 0.05

BATCH_SIZE = 10

# Сколько запись может числиться в sending, прежде чем считать аренду протухшей.
# Заметно больше самой долгой отправки (таймаут HTTP-клиента - десятки секунд).
SENDING_LEASE = timedelta(minutes=5)


async def requeue_stale(conn: aiosqlite.Connection) -> int:
    """Возвращает в pending записи, зависшие в sending.

    Воркер, убитый между арендой и фиксацией результата, оставляет запись в
    sending навсегда: снять её некому. У арендованной записи next_attempt_at -
    это момент аренды (его ставит _claim_batch), так что протухшие находятся
    тем же индексом, что и обычная очередь, без правок схемы.

    Запись могла быть уже доставлена в Telegram - тогда повтор даст дубль. Это
    осознанный размен: молча потерять исходящее хуже, чем отправить дважды.
    """
    deadline = to_db_time(datetime.now(UTC) - SENDING_LEASE)
    async with transaction(conn):
        async with conn.execute(
            """
            UPDATE outbox SET status = 'pending'
            WHERE status = 'sending' AND next_attempt_at <= ?
            """,
            (deadline,),
        ) as cursor:
            return cursor.rowcount


async def _claim_batch(conn: aiosqlite.Connection, limit: int = BATCH_SIZE) -> list[dict[str, Any]]:
    """Арендует батч: pending -> sending одним UPDATE, чтобы два воркера не слали дважды."""
    now = now_db_time()
    async with transaction(conn):
        async with conn.execute(
            """
            UPDATE outbox SET status = 'sending', next_attempt_at = ?
            WHERE id IN (
                SELECT id FROM outbox
                WHERE status = 'pending' AND next_attempt_at <= ?
                ORDER BY id
                LIMIT ?
            )
            RETURNING id, chat_id, text, reply_to_external_id, attempts
            """,
            (now, now, limit),
        ) as cursor:
            rows = [dict(row) for row in await cursor.fetchall()]
        if not rows:
            return []

        # RETURNING в SQLite отдаёт только колонки изменяемой таблицы, join в него
        # не вписать - адресата дочитываем отдельным запросом в той же транзакции.
        chat_ids = sorted({row["chat_id"] for row in rows})
        placeholders = ", ".join("?" * len(chat_ids))
        async with conn.execute(
            f"""
            SELECT c.id AS chat_id, c.external_chat_id, c.account_id, a.label AS account_label
            FROM chats c
            JOIN accounts a ON a.id = c.account_id
            WHERE c.id IN ({placeholders})
            """,
            chat_ids,
        ) as cursor:
            chats = {row["chat_id"]: dict(row) for row in await cursor.fetchall()}

    for row in rows:
        row.update(chats[row["chat_id"]])
    return rows


async def _record_sent(
    conn: aiosqlite.Connection, row: dict[str, Any], source: Source, message: NormalizedMessage
) -> None:
    """Фиксирует успех: отправленное ложится в общую историю сообщений."""
    async with transaction(conn):
        await repository.store_message(conn, row["account_id"], source.name, message)
        await conn.execute(
            """
            UPDATE outbox SET status = 'sent', external_message_id = ?, sent_at = ?
            WHERE id = ?
            """,
            (message.external_message_id, now_db_time(), row["id"]),
        )


async def _record_failure(
    conn: aiosqlite.Connection, row: dict[str, Any], error: str, retry: bool
) -> None:
    """Снимает аренду: обратно в pending с отложенной попыткой либо в failed насовсем."""
    attempts = row["attempts"] + 1
    async with transaction(conn):
        if retry and attempts < settings.outbox_max_attempts:
            # Экспоненциальная пауза: 2, 4, 8, ... секунды.
            next_attempt_at = to_db_time(datetime.now(UTC) + timedelta(seconds=2**attempts))
            await conn.execute(
                """
                UPDATE outbox
                SET status = 'pending', attempts = ?, last_error = ?, next_attempt_at = ?
                WHERE id = ?
                """,
                (attempts, error, next_attempt_at, row["id"]),
            )
        else:
            await conn.execute(
                "UPDATE outbox SET status = 'failed', attempts = ?, last_error = ? WHERE id = ?",
                (attempts, error, row["id"]),
            )


async def process_once(conn: aiosqlite.Connection, sources: dict[str, Source]) -> int:
    """Один проход: короткая транзакция «арендовать» -> сеть -> короткая «зафиксировать»."""
    sent = 0
    for row in await _claim_batch(conn):
        source = sources.get(row["account_label"])
        if source is None:
            await _record_failure(
                conn, row, f"Нет источника с меткой {row['account_label']}", retry=False
            )
            continue

        try:
            message = await source.send_message(
                row["external_chat_id"], row["text"], row["reply_to_external_id"]
            )
        except TelegramError as exc:
            # 4xx кроме 429 - постоянная ошибка: бот заблокирован, чата нет.
            retry = exc.code >= 500 or exc.code == 429
            log.warning("Не отправлено #%s: %s", row["id"], exc)
            await _record_failure(conn, row, str(exc), retry=retry)
            continue
        except Exception as exc:
            log.exception("Сбой отправки #%s", row["id"])
            await _record_failure(conn, row, str(exc), retry=True)
            continue

        await _record_sent(conn, row, source, message)
        sent += 1
        await asyncio.sleep(GLOBAL_INTERVAL)
    return sent


async def run() -> None:
    sources = {s.label: s for s in build_sources()}
    if not sources:
        raise SystemExit("Не настроен ни один источник: заполни SPOOL_TELEGRAM_BOT_TOKENS")

    log.info("Outbox-воркер запущен, источников: %s", len(sources))
    try:
        # Соединение одно на весь цикл: отправка идёт вне транзакций, так что
        # долгоживущее соединение ничего не блокирует.
        async with connect() as conn:
            stale = await requeue_stale(conn)
            if stale:
                log.warning("Возвращено в очередь после прошлого падения: %s", stale)

            while True:
                try:
                    if await process_once(conn, sources) == 0:
                        await asyncio.sleep(settings.outbox_poll_interval)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("Ошибка в цикле outbox, продолжаю")
                    await asyncio.sleep(settings.outbox_poll_interval)
    finally:
        for source in sources.values():
            await source.close()
