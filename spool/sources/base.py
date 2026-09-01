"""Интерфейс источника.

Коллектор источника отвечает ровно за две вещи: отдавать поток нормализованных
апдейтов и уметь отправить исходящее сообщение. Всё остальное - хранение,
курсоры потребителей, поиск - общее и живёт вне источника.
"""

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from typing import Any

from spool.models import NormalizedMessage, NormalizedUpdate


class Source(ABC):
    #: Идентификатор источника, попадает в колонку source (telegram_bot, telegram_user, ...)
    name: str

    @abstractmethod
    async def identify(self) -> dict[str, Any]:
        """Возвращает {external_id, username} подключённого аккаунта."""

    @abstractmethod
    def poll(self, cursor_state: dict[str, Any]) -> AsyncIterator[NormalizedUpdate]:
        """Бесконечный поток апдейтов начиная с позиции в cursor_state.

        Реализация не двигает курсор сама: вызывающий сохраняет апдейт в БД и
        только после коммита обновляет состояние через `advance_cursor`.
        """

    @abstractmethod
    def advance_cursor(
        self, cursor_state: dict[str, Any], update: NormalizedUpdate
    ) -> dict[str, Any]:
        """Возвращает новое состояние курсора после обработанного апдейта."""

    @abstractmethod
    async def send_message(
        self,
        external_chat_id: str,
        text: str,
        reply_to_external_id: int | None = None,
        parse_mode: str | None = None,
    ) -> NormalizedMessage:
        """Отправляет сообщение и возвращает его в нормализованном виде.

        parse_mode - режим разметки текста в терминах источника; None означает
        отправку как есть. Источник, не умеющий разметку, вправе его не
        поддерживать, но обязан принять параметр: очередь исходящих общая.
        """

    async def close(self) -> None:
        return None
