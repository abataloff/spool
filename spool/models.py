"""Нормализованное представление сообщения, общее для всех источников.

Коллектор конкретного источника приводит свой формат к этим структурам,
дальше по системе ходят только они.
"""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass
class NormalizedPerson:
    external_user_id: str
    username: str | None = None
    first_name: str | None = None
    last_name: str | None = None
    is_bot: bool = False


@dataclass
class NormalizedChat:
    external_chat_id: str
    type: str
    title: str | None = None
    username: str | None = None


@dataclass
class NormalizedMessage:
    chat: NormalizedChat
    external_message_id: int
    direction: str  # in | out
    sent_at: datetime
    sender: NormalizedPerson | None = None
    text: str | None = None
    reply_to_external_id: int | None = None
    entities: list[dict[str, Any]] | None = None
    media: dict[str, Any] | None = None
    edited_at: datetime | None = None


@dataclass
class NormalizedUpdate:
    """Один апдейт источника: сырой payload плюс то, что из него удалось извлечь.

    Апдейт без сообщения (вступление в группу, смена прав) всё равно
    сохраняется в raw_updates - он двигает курсор и может пригодиться позже.
    """

    external_update_id: int
    payload: dict[str, Any]
    messages: list[NormalizedMessage] = field(default_factory=list)
