from dataclasses import dataclass
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


@dataclass(frozen=True)
class BotCredentials:
    """Один подключённый бот: метка из конфига + токен Bot API."""

    label: str
    token: str


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="SPOOL_", env_file=".env", extra="ignore")

    database_path: str = "./data/spool.db"
    telegram_bot_tokens: str = ""

    # Loopback по умолчанию: API отдаёт личную переписку, случайно выставить его
    # наружу нельзя. В Docker внутри контейнера нужен 0.0.0.0 - он задаётся
    # явно через SPOOL_API_HOST в docker-compose.yml.
    api_host: str = "127.0.0.1"
    api_port: int = 8080
    api_token: str = ""

    # Веб-панель. Пустой пароль выключает её целиком: панель отдаёт переписку и
    # умеет писать людям от имени бота, поэтому «включена, но без секрета» -
    # состояние, которого не должно существовать даже на loopback.
    admin_password: str = ""
    admin_session_hours: int = 24

    # Кому верить в X-Forwarded-For. Пусто - никому: адрес клиента берётся из
    # сокета, и подделать его нельзя. По этому адресу считается пауза после
    # серии неверных паролей (spool/admin/throttle.py), поэтому доверие тут -
    # не мелочь настройки, а вопрос, обходится пауза одной строкой заголовка
    # или нет. Значение - адреса самих прокси через запятую (`127.0.0.1`,
    # `172.17.0.1`), а не адреса клиентов; `*` доверяет кому угодно и годится
    # только там, где до сервиса физически не дойти мимо прокси.
    trusted_proxies: str = ""

    # MCP по сети. Дефолт stdio: локальный запуск ничего не слушает, и включить
    # сетевой вход можно только явно - флагом `--http` или SPOOL_MCP_HTTP=true.
    # Хост по той же причине, что у API, - loopback; в Docker задаётся 0.0.0.0.
    mcp_http: bool = False
    mcp_host: str = "127.0.0.1"
    mcp_port: int = 8081
    mcp_path: str = "/mcp"

    # Какие значения заголовка Host принимает сетевой MCP. Транспорт
    # streamable-http защищается от DNS-rebinding и по умолчанию верит только
    # петле (127.0.0.1, localhost, [::1]) - за обратным прокси, который
    # передаёт внешнее имя, запрос с принятым токеном отклоняется с «Invalid
    # Host header». Здесь перечисляются имена, под которыми сервис доступен
    # снаружи (`mcp.example:*` принимает это имя с любым портом). Пусто -
    # поведение без изменений: защита остаётся включённой, и ослабить её
    # молчанием нельзя. Петля разрешена всегда, а не вместо перечисленного.
    mcp_allowed_hosts: str = ""

    poll_timeout: int = 30

    # Выкачка вложений. file_id в архиве не вечен, поэтому файлы складываются
    # рядом с базой. 20 МБ - жёсткий предел Bot API на скачивание, больше он
    # просто не отдаёт; ставить выше бессмысленно.
    media_enabled: bool = True
    media_dir: str = "./data/media"
    media_max_size: int = 20 * 1024 * 1024
    media_skip_types: str = "sticker"
    media_poll_interval: float = 1.0
    # Своя ручка, а не общая с outbox: цена ошибки разная. Недоставленное
    # сообщение ждёт человек, недокачанный файл - только архив, так что здесь
    # лишние повторы дешевле, чем сдаться раньше времени.
    media_max_attempts: int = 5
    outbox_poll_interval: float = 1.0
    outbox_max_attempts: int = 5

    log_level: str = "INFO"

    @property
    def trusted_proxy_addresses(self) -> list[str]:
        """SPOOL_TRUSTED_PROXIES как список для uvicorn.

        Пустой список означает «не разбирать X-Forwarded-For вовсе»: uvicorn в
        этом случае запускается без ProxyHeadersMiddleware, и `request.client`
        остаётся адресом соединения.
        """
        return [item.strip() for item in self.trusted_proxies.split(",") if item.strip()]

    @property
    def mcp_allowed_host_names(self) -> list[str]:
        """SPOOL_MCP_ALLOWED_HOSTS как список имён.

        Пустой список означает «ничего не добавлять к умолчанию транспорта»:
        build_http_app в этом случае не передаёт transport_security вовсе.

        Имя приводится к тому виду, в каком приходит заголовок Host: нижний
        регистр, без схемы и пути. Транспорт сравнивает Host точно (см.
        _validate_host в mcp/server/transport_security.py), поэтому
        `MCP.Example` или скопированное из конфига прокси
        `https://mcp.example/` иначе не совпали бы ни с одним запросом, и
        настройка молча не работала бы.
        """
        names: list[str] = []
        for item in self.mcp_allowed_hosts.split(","):
            name = item.strip().lower()
            name = name.removeprefix("https://").removeprefix("http://").split("/", 1)[0]
            if name:
                names.append(name)
        return names

    @property
    def media_root(self) -> Path:
        """Каталог медиа, приведённый к абсолютному пути.

        Единая точка на всех потребителей: воркер пишет файлы, API их отдаёт,
        MCP собирает абсолютные пути. Раньше каждый разворачивал путь сам, и
        `~` в настройке разъезжался - воркер писал в домашний каталог, а API
        искал в подкаталоге `~` рядом с рабочим. В базе при этом `done`, файлы
        на диске есть, а достать их нельзя.
        """
        return Path(self.media_dir).expanduser().resolve()

    @property
    def skipped_media_types(self) -> set[str]:
        """Типы вложений, которые не выкачиваем.

        Стикеры по умолчанию пропускаются: они повторяются в переписке
        постоянно и ценности как архивный материал не несут.
        """
        return {t.strip() for t in self.media_skip_types.split(",") if t.strip()}

    @property
    def bots(self) -> list[BotCredentials]:
        """Разбирает SPOOL_TELEGRAM_BOT_TOKENS вида `метка:123:AAxx,метка2:456:BByy`.

        Токен сам содержит двоеточие, поэтому режем только по первому.
        """
        result = []
        for item in self.telegram_bot_tokens.split(","):
            item = item.strip()
            if not item:
                continue
            label, _, token = item.partition(":")
            if not token:
                raise ValueError(f"Не разобран токен бота: {item!r}. Ожидается `метка:токен`")
            result.append(BotCredentials(label=label.strip(), token=token.strip()))
        return result


settings = Settings()
