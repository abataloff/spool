"""Тонкий клиент Bot API: ретраи, разбор ошибок, поддержка long polling."""

import asyncio
import logging
from pathlib import Path
from typing import Any

import httpx

log = logging.getLogger(__name__)

API_BASE = "https://api.telegram.org"

# Жёсткий предел Bot API на скачивание: файл крупнее getFile просто не отдаст.
DEFAULT_MAX_FILE_SIZE = 20 * 1024 * 1024

# Сколько раз повторяем оборвавшуюся закачку внутри одного вызова. Крутиться
# бесконечно, как call(), тут нельзя: у очереди медиа своя политика повторов
# (attempts/next_attempt_at), и занимать её слот часами незачем.
DOWNLOAD_ATTEMPTS = 3

#: Сколько раз повторять вызов метода API при временной ошибке (сеть, 5xx, 429).
#: Бесконечно повторять нельзя: у очередей исходящих и медиа своя политика
#: повторов, а зависший внутри вызова воркер до неё просто не доходит - запись
#: остаётся арендованной, и её приходится вызволять по таймауту аренды.
CALL_ATTEMPTS = 5

DOWNLOAD_CHUNK = 64 * 1024


class TelegramError(RuntimeError):
    def __init__(self, code: int, description: str, retry_after: int | None = None):
        super().__init__(f"Telegram API {code}: {description}")
        self.code = code
        self.description = description
        self.retry_after = retry_after


class FileTooLargeError(RuntimeError):
    """Файл не влез в отведённый лимит - закачка прервана.

    Отдельный класс, а не TelegramError: это не ответ Telegram, а наше
    собственное решение, и повторять такую загрузку бессмысленно.
    """

    def __init__(self, limit: int):
        super().__init__(f"Файл превышает предел {limit} байт")
        self.limit = limit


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
        # Файлы лежат под другим префиксом, чем методы API, поэтому base_url
        # клиента для них не подходит. Держим готовый абсолютный префикс:
        # httpx подставляет base_url только относительным адресам, абсолютный
        # уходит как есть - так один клиент обслуживает оба вида запросов.
        self._file_base = f"{API_BASE}/file/bot{token}"

    async def close(self) -> None:
        await self._client.aclose()

    async def call(
        self, method: str, max_attempts: int | None = CALL_ATTEMPTS, **params: Any
    ) -> Any:
        """Вызов метода Bot API с повторами при временных ошибках.

        max_attempts=None снимает ограничение - это нужно только long polling,
        где ждать следующего апдейта бесконечно и есть смысл работы.
        """
        payload = {k: v for k, v in params.items() if v is not None}
        attempt = 0
        while True:
            attempt += 1
            last_error: TelegramError | Exception | None = None
            try:
                response = await self._client.post(f"/{method}", json=payload)
            except httpx.TimeoutException:
                # Для getUpdates это штатное завершение long polling.
                if method == "getUpdates":
                    return []
                raise
            except httpx.TransportError as exc:
                if max_attempts is not None and attempt >= max_attempts:
                    raise
                log.warning("Сеть недоступна (%s), повтор через 5 с", exc)
                await asyncio.sleep(5)
                continue

            data = response.json()
            if data.get("ok"):
                return data["result"]

            code = data.get("error_code", response.status_code)
            description = data.get("description", "")
            retry_after = (data.get("parameters") or {}).get("retry_after")

            last_error = TelegramError(code, description, retry_after)
            retryable = (code == 429 and retry_after) or code >= 500
            if retryable and (max_attempts is None or attempt < max_attempts):
                delay = retry_after if code == 429 and retry_after else 5
                log.warning("Ошибка Telegram %s: %s, повтор через %s с", code, description, delay)
                await asyncio.sleep(delay)
                continue

            raise last_error

    async def get_me(self) -> dict[str, Any]:
        return await self.call("getMe")

    async def get_updates(self, offset: int | None, allowed_updates: list[str]) -> list[dict]:
        return await self.call(
            "getUpdates",
            max_attempts=None,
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

    async def get_file(self, file_id: str) -> dict[str, Any]:
        return await self.call("getFile", file_id=file_id)

    async def download_file(
        self,
        file_id: str,
        destination: Path,
        max_size: int = DEFAULT_MAX_FILE_SIZE,
    ) -> int:
        """Качает файл вложения в destination и возвращает число записанных байт.

        Bot API отдаёт файл в два шага: getFile возвращает file_path, и только
        по нему собирается адрес самого файла.
        """
        info = await self.get_file(file_id)
        file_path = info.get("file_path")
        if not file_path:
            # ok=true, но пути нет: скачать такой файл Bot API не даёт,
            # и повторять запрос смысла не имеет.
            raise TelegramError(400, f"getFile не вернул file_path для {file_id}")

        declared = info.get("file_size")
        if declared is not None and declared > max_size:
            raise FileTooLargeError(max_size)

        url = f"{self._file_base}/{file_path}"
        attempt = 1
        while True:
            try:
                return await self._stream_to_file(url, destination, max_size)
            except httpx.TransportError as exc:
                # Сетевой обрыв - единственное, что повторяем сами: остальное
                # (404, превышение лимита) от повтора не изменится.
                if attempt >= DOWNLOAD_ATTEMPTS:
                    raise
                log.warning("Закачка %s оборвалась (%s), попытка %s", file_id, exc, attempt + 1)
                attempt += 1
                await asyncio.sleep(5)

    async def _stream_to_file(self, url: str, destination: Path, max_size: int) -> int:
        """Потоковая запись ответа в файл с проверкой размера по ходу дела."""
        destination.parent.mkdir(parents=True, exist_ok=True)
        # Пишем в соседний .part и переименовываем только после успеха.
        # Иначе оборванная закачка оставит на месте назначения обрезанный файл,
        # и следующий проход примет его за целый - в архиве навсегда останется
        # обрезанная картинка. Переименование в пределах каталога атомарно.
        tmp = destination.with_name(destination.name + ".part")
        written = 0
        try:
            # stream(), а не call(): там разбор JSON, а здесь поток байт,
            # который незачем целиком держать в памяти.
            async with self._client.stream("GET", url) as response:
                if response.status_code != 200:
                    body = (await response.aread()).decode(errors="replace")[:200]
                    raise TelegramError(response.status_code, body.strip())
                # Content-Length необязателен и может врать, поэтому он лишь
                # позволяет не начинать заведомо лишнюю закачку.
                length = response.headers.get("content-length", "")
                if length.isdigit() and int(length) > max_size:
                    raise FileTooLargeError(max_size)
                with tmp.open("wb") as fh:
                    async for chunk in response.aiter_bytes(DOWNLOAD_CHUNK):
                        written += len(chunk)
                        # Настоящая защита диска - счётчик принятых байт:
                        # заявленному размеру доверять нельзя, его может не
                        # быть ни в апдейте, ни в заголовках.
                        if written > max_size:
                            raise FileTooLargeError(max_size)
                        fh.write(chunk)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
        tmp.replace(destination)
        return written
