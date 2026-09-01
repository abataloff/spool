"""Раннер коллектора: связывает источник с хранилищем.

Контракт надёжности - at-least-once. Апдейт сначала коммитится в БД одной
транзакцией, и только потом двигается курсор. Падение между этими шагами
приведёт к повторной обработке апдейта, а не к его потере; дубль отсекается
уникальным индексом на raw_updates.
"""

import asyncio
import logging

from spool import repository
from spool.config import settings
from spool.db import connect, transaction
from spool.sources.base import Source
from spool.sources.telegram import TelegramBotSource

log = logging.getLogger(__name__)

RECONNECT_DELAY = 5


async def run_source(source: Source) -> None:
    identity = await source.identify()

    # Соединение живёт весь цикл поллинга, а транзакция берётся коротко на
    # каждый апдейт. Открывать соединение заново на апдейт незачем, но и
    # держать транзакцию между апдейтами нельзя: писатель в SQLite один на всю
    # базу, и открытая транзакция заблокировала бы её на всё ожидание long
    # polling - до poll_timeout секунд простоя для API, MCP и outbox-воркера.
    async with connect() as conn:
        async with transaction(conn):
            account = await repository.upsert_account(
                conn, source.name, source.label, identity.get("external_id"),
                identity.get("username"),
            )
            account_id = account["id"]
            cursor_state = await repository.get_cursor_state(conn, account_id)

        log.info(
            "[%s] Коллектор запущен, аккаунт #%s, курсор %s",
            source.label, account_id, cursor_state or "с нуля",
        )

        async for update in source.poll(cursor_state):
            async with transaction(conn):
                stored = await repository.store_update(conn, account_id, source.name, update)
                cursor_state = source.advance_cursor(cursor_state, update)
                await repository.set_cursor_state(conn, account_id, cursor_state)

            if stored:
                log.info(
                    "[%s] Апдейт %s сохранён, сообщений: %s",
                    source.label, update.external_update_id, len(update.messages),
                )
            else:
                log.debug(
                    "[%s] Апдейт %s уже был, пропуск", source.label, update.external_update_id
                )


async def run_source_forever(source: Source) -> None:
    """Перезапускает поллинг после любой ошибки: простой коллектора = потеря апдейтов."""
    while True:
        try:
            await run_source(source)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception(
                "[%s] Коллектор упал, перезапуск через %s с", source.label, RECONNECT_DELAY
            )
            await asyncio.sleep(RECONNECT_DELAY)


def build_sources() -> list[Source]:
    return [
        TelegramBotSource(bot.label, bot.token, poll_timeout=settings.poll_timeout)
        for bot in settings.bots
    ]


async def run_all() -> None:
    sources = build_sources()
    if not sources:
        raise SystemExit("Не настроен ни один источник: заполни SPOOL_TELEGRAM_BOT_TOKENS")

    try:
        await asyncio.gather(*(run_source_forever(s) for s in sources))
    finally:
        for source in sources:
            await source.close()
