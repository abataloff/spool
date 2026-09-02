"""Проверка доступа для сетевых входов - одна на REST и MCP.

Оба входа отдают весь архив переписки и умеют отправлять сообщения от имени
бота, поэтому правило доступа у них обязано быть общим: разъехавшиеся проверки
- это дыра, которую замечают не сразу. Здесь же держится и запрет на небезопасную
комбинацию «слушаем не loopback, а токена нет».

Источник ключей пока один - SPOOL_API_TOKEN из конфига. Когда появятся ключи
интеграций в базе (имя, хеш, срок, отзыв, область действия), менять придётся
только эти функции, а вызывающая сторона останется прежней - ради этого
проверка объявлена асинхронной, хотя сравнение строки в этом не нуждается.
"""

import hashlib
import logging
import secrets

from spool.config import settings

log = logging.getLogger(__name__)

#: Заголовок с секретом. Один и тот же у REST и MCP: у потребителя тогда один
#: секрет на оба входа, а не два разных.
TOKEN_HEADER = "X-Spool-Token"

# Адреса, на которых допустим запуск без токена: снаружи машины не достучаться.
# Кроме IPv4 и имени хоста сюда входит IPv6-loopback в обеих привычных формах:
# голой (`::1`, её ждёт uvicorn) и в квадратных скобках (`[::1]`, так пишут в
# URL и иногда переносят в конфиги). Обе однозначно означают loopback, поэтому
# принять лишнюю форму безопасно, а отвергнуть - ложное срабатывание.
LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1", "[::1]"}


def token_required() -> bool:
    """Нужен ли секрет вообще. Пустой SPOOL_API_TOKEN - режим без авторизации."""
    return bool(settings.api_token)


def constant_time_equals(left: str, right: str) -> bool:
    """Сравнение секретов за постоянное время, безопасное для любых строк.

    compare_digest, а не ==: обычное сравнение строк выходит на первом
    несовпавшем символе, и по времени ответа секрет подбирается посимвольно.

    Сравниваем хеши байтов, а не сами строки: compare_digest для str требует
    ASCII и на не-ASCII бросает TypeError. Заголовок присылает кто угодно, так
    что этот TypeError превращал бы «неверный секрет» в 500 - вместо отказа
    посторонний получал бы сбой сервиса. Хуже того, не-ASCII символ в самом
    SPOOL_API_TOKEN закрывал бы доступ вообще всем: в 500 падала бы и проверка
    верного токена. Хеширование заодно уравнивает длину, так что по времени не
    утекает и она.
    """
    left_digest = hashlib.sha256(left.encode("utf-8", "surrogatepass")).digest()
    right_digest = hashlib.sha256(right.encode("utf-8", "surrogatepass")).digest()
    return secrets.compare_digest(left_digest, right_digest)


async def token_is_valid(provided: str | None) -> bool:
    """Проверяет секрет из заголовка. При пустом SPOOL_API_TOKEN пускает всех."""
    expected = settings.api_token
    if not expected:
        return True
    if not provided:
        return False
    return constant_time_equals(provided, expected)


def check_network_exposure(host: str, service: str, host_env: str) -> None:
    """Не даёт поднять сетевой вход без токена дальше loopback.

    Вызывается на старте, а не при первом запросе: открытый порт находят
    быстрее, чем замечают предупреждение в логе.
    """
    if token_required():
        return
    if host not in LOOPBACK_HOSTS:
        raise RuntimeError(
            f"SPOOL_API_TOKEN пуст, а {service} слушает {host} - вся личная "
            "переписка и отправка сообщений окажутся доступны без авторизации. "
            f"Задайте SPOOL_API_TOKEN или слушайте только loopback ({host_env}=127.0.0.1)."
        )
    log.warning(
        "SPOOL_API_TOKEN пуст: %s работает без авторизации. Это допустимо "
        "только потому, что он слушает loopback (%s).",
        service, host,
    )
