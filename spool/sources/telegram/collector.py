"""Коллектор Bot API поверх long polling.

Ключевое ограничение Bot API: недоставленные апдейты хранятся у Telegram
не дольше суток, а getUpdates эксклюзивен - второй параллельный опрос того же
токена получает 409 и растаскивает поток. Поэтому процесс на токен ровно один,
и он никогда надолго не останавливается.
"""

import logging
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from spool.models import NormalizedMessage, NormalizedUpdate
from spool.sources.base import Source
from spool.sources.telegram.client import DEFAULT_MAX_FILE_SIZE, TelegramClient, TelegramError
from spool.sources.telegram.normalize import ALLOWED_UPDATES, normalize_message, normalize_update

log = logging.getLogger(__name__)


class TelegramBotSource(Source):
    name = "telegram_bot"

    def __init__(self, label: str, token: str, poll_timeout: int = 30):
        self.label = label
        self._client = TelegramClient(token, poll_timeout=poll_timeout)

    async def close(self) -> None:
        await self._client.close()

    async def identify(self) -> dict[str, Any]:
        me = await self._client.get_me()
        return {"external_id": str(me["id"]), "username": me.get("username")}

    async def poll(self, cursor_state: dict[str, Any]) -> AsyncIterator[NormalizedUpdate]:
        offset = cursor_state.get("offset")
        while True:
            try:
                updates = await self._client.get_updates(offset, ALLOWED_UPDATES)
            except TelegramError as exc:
                if exc.code == 409:
                    # Тот же токен опрашивает кто-то ещё, либо остался webhook.
                    log.error(
                        "[%s] 409 Conflict: токен опрашивается другим процессом или "
                        "у бота установлен webhook. Апдейты сейчас теряются. %s",
                        self.label,
                        exc.description,
                    )
                raise

            for update in updates:
                normalized = normalize_update(update)
                yield normalized
                # Дальше отдаём с offset за последним увиденным: даже если
                # вызывающий прервётся, повторный запрос вернёт неподтверждённое.
                offset = normalized.external_update_id + 1

    def advance_cursor(
        self, cursor_state: dict[str, Any], update: NormalizedUpdate
    ) -> dict[str, Any]:
        return {**cursor_state, "offset": update.external_update_id + 1}

    async def send_message(
        self,
        external_chat_id: str,
        text: str,
        reply_to_external_id: int | None = None,
        parse_mode: str | None = None,
    ) -> NormalizedMessage:
        result = await self._client.send_message(
            external_chat_id,
            text,
            reply_to_message_id=reply_to_external_id,
            parse_mode=parse_mode,
        )
        return normalize_message(result, direction="out")

    async def download_file(
        self,
        file_id: str,
        destination: Path,
        max_size: int | None = None,
    ) -> int:
        # None - «предел по умолчанию»: для Bot API это его же потолок в 20 МБ,
        # выше которого getFile файл всё равно не отдаст.
        return await self._client.download_file(
            file_id,
            destination,
            max_size if max_size is not None else DEFAULT_MAX_FILE_SIZE,
        )
