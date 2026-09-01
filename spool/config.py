from dataclasses import dataclass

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

    poll_timeout: int = 30
    outbox_poll_interval: float = 1.0
    outbox_max_attempts: int = 5

    log_level: str = "INFO"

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
