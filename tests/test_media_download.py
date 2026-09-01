"""Скачивание файла клиентом Bot API. Сети нет: транспорт httpx подменён.

Проверяется главным образом то, что видно только на диске: оборванная или
слишком большая закачка не должна оставить обрезанный файл на месте
назначения. Такой файл ничем не отличается от целого, и следующий проход
примет его за скачанный - в архиве навсегда останется половина картинки.
"""

from pathlib import Path

import httpx
import pytest

from spool.sources.telegram import client as client_module
from spool.sources.telegram.client import FileTooLargeError, TelegramClient, TelegramError

TOKEN = "123:AAtoken"
FILE_PATH = "photos/file_1.jpg"


def make_client(handler) -> TelegramClient:
    """Клиент с подменённым транспортом: наружу не уходит ни одного байта."""
    client = TelegramClient(TOKEN)
    client._client = httpx.AsyncClient(
        base_url=client._client.base_url, transport=httpx.MockTransport(handler)
    )
    return client


async def _no_sleep(_seconds: float) -> None:
    """Повторы проверяем по числу вызовов, а не по реально потраченному времени."""


def routing_handler(
    *,
    content: bytes | None = None,
    file_size: int | None = None,
    file_path: str | None = FILE_PATH,
    status_code: int = 200,
    stream=None,
    headers: dict[str, str] | None = None,
    calls: list[str] | None = None,
):
    """Отвечает на getFile и на сам файл - двухшаговая схема Bot API."""

    def handler(request: httpx.Request) -> httpx.Response:
        if calls is not None:
            calls.append(request.url.path)
        if request.url.path.endswith("/getFile"):
            result = {"file_id": "f-1"}
            if file_path is not None:
                result["file_path"] = file_path
            if file_size is not None:
                result["file_size"] = file_size
            return httpx.Response(200, json={"ok": True, "result": result})
        if stream is not None:
            return httpx.Response(status_code, content=stream(), headers=headers or {})
        return httpx.Response(status_code, content=content or b"", headers=headers or {})

    return handler


def chunks_then_break(*parts: bytes):
    """Поток, который обрывается на середине - ровно как сеть в реальной жизни."""

    async def stream():
        for part in parts:
            yield part
        raise httpx.ReadError("соединение разорвано")

    return stream


def endless(chunk: bytes, times: int):
    """Поток без Content-Length: заявленному размеру верить нельзя, и его тут нет."""

    async def stream():
        for _ in range(times):
            yield chunk

    return stream


@pytest.fixture
def destination(tmp_path) -> Path:
    return tmp_path / "media" / "un" / "uniq-1.jpg"


def leftovers(destination: Path) -> list[str]:
    """Всё, что осталось в каталоге назначения, включая временный .part."""
    parent = destination.parent
    return sorted(p.name for p in parent.iterdir()) if parent.exists() else []


# --- Удачная закачка ------------------------------------------------------


async def test_download_writes_exact_content_and_returns_its_size(destination):
    content = "содержимое картинки".encode() * 100
    client = make_client(routing_handler(content=content))

    written = await client.download_file("f-1", destination)

    assert destination.read_bytes() == content
    assert written == len(content), "возвращён не тот размер, что записан на диск"
    assert leftovers(destination) == [destination.name], "рядом остался временный файл"
    await client.close()


async def test_download_follows_file_path_from_get_file(destination):
    """Адрес файла собирается из file_path, а не из file_id: иначе качать нечего."""
    calls: list[str] = []
    client = make_client(routing_handler(content=b"x", calls=calls))

    await client.download_file("f-1", destination)

    assert calls == [f"/bot{TOKEN}/getFile", f"/file/bot{TOKEN}/{FILE_PATH}"]
    await client.close()


# --- Оборванная закачка ---------------------------------------------------


async def test_aborted_download_leaves_nothing_at_the_destination(destination, monkeypatch):
    """Обрезанный файл на месте назначения хуже отсутствующего.

    Запись о нём ушла бы в done, и следующий проход счёл бы половину картинки
    целым файлом - молча и навсегда.
    """
    # Повторы внутри клиента ждут по пять секунд; тесту хватает одной попытки.
    monkeypatch.setattr(client_module, "DOWNLOAD_ATTEMPTS", 1)
    client = make_client(routing_handler(stream=chunks_then_break("первая половина".encode())))

    with pytest.raises(httpx.TransportError):
        await client.download_file("f-1", destination)

    assert not destination.exists(), "на месте назначения остался обрезанный файл"
    assert leftovers(destination) == [], f"остался мусор: {leftovers(destination)}"
    await client.close()


async def test_aborted_download_does_not_overwrite_a_previously_downloaded_file(
    destination, monkeypatch
):
    """Неудачный повтор не должен испортить уже лежащий целый файл."""
    monkeypatch.setattr(client_module, "DOWNLOAD_ATTEMPTS", 1)
    destination.parent.mkdir(parents=True)
    destination.write_bytes("целый файл".encode())
    client = make_client(routing_handler(stream=chunks_then_break("обрывок".encode())))

    with pytest.raises(httpx.TransportError):
        await client.download_file("f-1", destination)

    assert destination.read_bytes() == "целый файл".encode()
    await client.close()


async def test_http_error_on_the_file_itself_leaves_no_file(destination):
    """404 на файле - постоянная ошибка, но и она не должна оставлять пустышку."""
    client = make_client(routing_handler(status_code=404, content=b"Not Found"))

    with pytest.raises(TelegramError) as exc:
        await client.download_file("f-1", destination)

    assert exc.value.code == 404
    assert leftovers(destination) == []
    await client.close()


async def test_get_file_without_file_path_is_a_permanent_error(destination):
    """ok=true без file_path: скачать нечего, повторять незачем."""
    calls: list[str] = []
    client = make_client(routing_handler(file_path=None, calls=calls))

    with pytest.raises(TelegramError):
        await client.download_file("f-1", destination)

    assert calls == [f"/bot{TOKEN}/getFile"], "запрошен файл, адреса которого нет"
    await client.close()


# --- Превышение лимита ----------------------------------------------------


async def test_declared_size_over_the_limit_aborts_before_downloading(destination):
    """Размер известен из getFile - тянуть такой файл незачем вовсе."""
    calls: list[str] = []
    client = make_client(routing_handler(content=b"x" * 100, file_size=100, calls=calls))

    with pytest.raises(FileTooLargeError):
        await client.download_file("f-1", destination, max_size=50)

    assert calls == [f"/bot{TOKEN}/getFile"], "закачка началась, хотя размер уже известен"
    assert leftovers(destination) == []
    await client.close()


async def test_content_length_over_the_limit_aborts_the_download(destination):
    client = make_client(routing_handler(content=b"x" * 100))

    with pytest.raises(FileTooLargeError):
        await client.download_file("f-1", destination, max_size=50)

    assert leftovers(destination) == []
    await client.close()


async def test_stream_over_the_limit_is_cut_off_and_leaves_no_file(destination):
    """Настоящая защита диска - счётчик принятых байт.

    Ни в апдейте, ни в заголовках размера может не быть (и он может врать),
    поэтому закачка обязана прерваться по факту, а не по обещанию.
    """
    client = make_client(routing_handler(stream=endless(b"y" * 1024, times=100)))

    with pytest.raises(FileTooLargeError):
        await client.download_file("f-1", destination, max_size=4096)

    assert not destination.exists()
    assert leftovers(destination) == [], "остался обрезанный по лимиту файл"
    await client.close()


async def test_download_at_exactly_the_limit_succeeds(destination):
    """Предел включительный: файл ровно в лимит - нормальный файл."""
    content = b"z" * 4096
    client = make_client(routing_handler(stream=endless(content, times=1)))

    written = await client.download_file("f-1", destination, max_size=4096)

    assert written == 4096
    assert destination.read_bytes() == content
    await client.close()


async def test_call_gives_up_on_persistent_server_errors(monkeypatch):
    """Повторы вызова API конечны.

    Раньше 5xx повторялся бесконечно, и воркер зависал прямо внутри вызова:
    до собственной политики повторов очереди дело не доходило, а арендованная
    запись оставалась висеть до истечения аренды.
    """
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        # После заведомо избыточного числа отказов отвечаем успехом: без
        # ограничения повторов вызов до него доберётся, и тест упадёт на
        # «не было исключения», а не зависнет в бесконечном цикле.
        if calls > client_module.CALL_ATTEMPTS + 5:
            return httpx.Response(200, json={"ok": True, "result": {"file_path": FILE_PATH}})
        return httpx.Response(500, json={"ok": False, "error_code": 500, "description": "сбой"})

    monkeypatch.setattr(client_module.asyncio, "sleep", _no_sleep)
    client = make_client(handler)
    try:
        with pytest.raises(TelegramError) as exc:
            await client.call("getFile", file_id="f")
    finally:
        await client.close()

    assert exc.value.code == 500
    assert calls == client_module.CALL_ATTEMPTS, (
        f"вызов повторён {calls} раз при пределе {client_module.CALL_ATTEMPTS}"
    )


async def test_get_updates_retries_without_limit(monkeypatch):
    """У long polling ограничения быть не должно: ждать апдейтов вечно - его работа."""
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls <= client_module.CALL_ATTEMPTS + 3:
            return httpx.Response(500, json={"ok": False, "error_code": 500, "description": "с"})
        return httpx.Response(200, json={"ok": True, "result": []})

    monkeypatch.setattr(client_module.asyncio, "sleep", _no_sleep)
    client = make_client(handler)
    try:
        result = await client.get_updates(offset=None, allowed_updates=["message"])
    finally:
        await client.close()

    assert result == []
    assert calls > client_module.CALL_ATTEMPTS, "поллинг сдался там, где должен был продолжать"
