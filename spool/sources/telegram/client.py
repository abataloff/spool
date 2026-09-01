"""Тонкий клиент Bot API: ретраи, разбор ошибок, поддержка long polling."""

import asyncio
import logging
from typing import Any

import httpx

log = logging.getLogger(__name__)

API_BASE = "https://api.telegram.org"


class TelegramError(RuntimeError):
    def __init__(self, code: int, description: str, retry_after: int | None = None):
        super().__init__(f"Telegram API {code}: {description}")
        self.code = code
        self.description = description
        self.retry_after = retry_after


class TelegramClient:
    def __init__(self, token: str, poll_timeout: int = 30):
        self._token = token
        self._poll_timeout = poll_timeout
        # Таймаут HTTP заведомо больше таймаута long polling, иначе оборвём
        # собственный ожидающий запрос и получим лишний виток переподключений.
        self._client = httpx.AsyncClient(
            base_url=f"{API_BASE}/bot{token}",
            timeout=httpx.Timeout(poll_timeout + 15, connect=10),
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def call(self, method: str, **params: Any) -> Any:
        payload = {k: v for k, v in params.items() if v is not None}
        while True:
            try:
                response = await self._client.post(f"/{method}", json=payload)
            except httpx.TimeoutException:
                # Для getUpdates это штатное завершение long polling.
                if method == "getUpdates":
                    return []
                raise
            except httpx.TransportError as exc:
                log.warning("Сеть недоступна (%s), повтор через 5 с", exc)
                await asyncio.sleep(5)
                continue

            data = response.json()
            if data.get("ok"):
                return data["result"]

            code = data.get("error_code", response.status_code)
            description = data.get("description", "")
            retry_after = (data.get("parameters") or {}).get("retry_after")

            if code == 429 and retry_after:
                log.warning("Rate limit, ждём %s с", retry_after)
                await asyncio.sleep(retry_after)
                continue
            if code >= 500:
                log.warning("Ошибка Telegram %s: %s, повтор через 5 с", code, description)
                await asyncio.sleep(5)
                continue

            raise TelegramError(code, description, retry_after)

    async def get_me(self) -> dict[str, Any]:
        return await self.call("getMe")

    async def get_updates(self, offset: int | None, allowed_updates: list[str]) -> list[dict]:
        return await self.call(
            "getUpdates",
            offset=offset,
            timeout=self._poll_timeout,
            allowed_updates=allowed_updates,
        )

    async def send_message(
        self,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
        parse_mode: str | None = None,
    ) -> dict[str, Any]:
        # parse_mode=None до Telegram не доедет: call отбрасывает пустые
        # параметры, а отсутствующий parse_mode - это и есть «без разметки».
        return await self.call(
            "sendMessage",
            chat_id=chat_id,
            text=text,
            reply_to_message_id=reply_to_message_id,
            parse_mode=parse_mode,
        )
