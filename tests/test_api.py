"""REST API: авторизация и трансляция ошибок валидации.

Тесты синхронные: TestClient сам крутит приложение вместе с lifespan, а тот
проверяет, что база доступна и миграции накачены.
"""

import asyncio

import pytest
from fastapi.testclient import TestClient

from spool.api.app import app
from spool.config import settings
from spool.db import connect
from tests.conftest import API_TOKEN, seed_chat

#: Всё, что обязано требовать токен. /health сюда сознательно не входит.
PROTECTED = [
    ("get", "/chats", None),
    ("get", "/chats/1/messages", None),
    ("get", "/search?q=привет", None),
    ("post", "/messages", {"chat_id": 1, "text": "привет"}),
    ("post", "/cursors", {"consumer": "claude", "chat_id": 1}),
]


@pytest.fixture
def chat_id(migrated) -> int:
    async def go() -> int:
        async with connect() as conn:
            return (await seed_chat(conn)).chat_id

    return asyncio.run(go())


@pytest.fixture
def client(chat_id, monkeypatch):
    monkeypatch.setattr(settings, "api_token", API_TOKEN)
    with TestClient(app) as test_client:
        yield test_client


def test_api_refuses_to_start_without_token_on_public_host(migrated, monkeypatch):
    """Главная гарантия из issue #4: пустой токен на не-loopback адресе - это
    открытый наружу архив личной переписки, сервис обязан упасть на старте."""
    monkeypatch.setattr(settings, "api_token", "")
    monkeypatch.setattr(settings, "api_host", "0.0.0.0")

    with pytest.raises(RuntimeError, match="SPOOL_API_TOKEN"), TestClient(app):
        pass


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost", "::1", "[::1]"])
def test_api_starts_without_token_on_loopback(migrated, monkeypatch, host):
    """Зеркальная проверка: на loopback (включая обе формы IPv6) пустой токен
    допустим - снаружи машины до сервиса не достучаться."""
    monkeypatch.setattr(settings, "api_token", "")
    monkeypatch.setattr(settings, "api_host", host)

    with TestClient(app) as test_client:
        assert test_client.get("/health").status_code == 200


def test_health_needs_no_token(client):
    """Мониторинг не научишь секретам, поэтому /health открыт."""
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "ok"


@pytest.mark.parametrize(("method", "path", "body"), PROTECTED, ids=lambda v: str(v))
def test_protected_endpoints_reject_request_without_token(client, method, path, body):
    response = client.request(method, path, json=body)
    assert response.status_code == 401, f"{path} отдал архив без токена"


@pytest.mark.parametrize(("method", "path", "body"), PROTECTED, ids=lambda v: str(v))
def test_protected_endpoints_reject_wrong_token(client, method, path, body):
    response = client.request(method, path, json=body, headers={"X-Spool-Token": "wrong"})
    assert response.status_code == 401, f"{path} принял чужой токен"


@pytest.mark.parametrize(("method", "path", "body"), PROTECTED, ids=lambda v: str(v))
def test_protected_endpoints_accept_valid_token(client, chat_id, method, path, body):
    if body is not None and "chat_id" in body:
        body = {**body, "chat_id": chat_id}
    path = path.replace("/chats/1/", f"/chats/{chat_id}/")

    response = client.request(method, path, json=body, headers={"X-Spool-Token": API_TOKEN})

    assert response.status_code == 200, f"{path} с верным токеном: {response.text}"


def test_send_returns_400_on_too_long_text(client, chat_id):
    """Негодный ввод - 400 с текстом проверки, а не 500 «сломался сервис»."""
    response = client.post(
        "/messages",
        json={"chat_id": chat_id, "text": "я" * 4097},
        headers={"X-Spool-Token": API_TOKEN},
    )

    assert response.status_code == 400
    assert "4096" in response.json()["detail"]


def test_send_returns_400_on_unknown_parse_mode(client, chat_id):
    response = client.post(
        "/messages",
        json={"chat_id": chat_id, "text": "привет", "parse_mode": "LaTeX"},
        headers={"X-Spool-Token": API_TOKEN},
    )

    assert response.status_code == 400


def test_send_is_idempotent_over_http(client, chat_id):
    """Повтор запроса с тем же ключом обязан вернуть ту же запись очереди."""
    body = {"chat_id": chat_id, "text": "привет", "idempotency_key": "http-1"}
    headers = {"X-Spool-Token": API_TOKEN}

    first = client.post("/messages", json=body, headers=headers).json()
    second = client.post("/messages", json=body, headers=headers).json()

    assert first["id"] == second["id"]
