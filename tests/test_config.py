"""Шаблон .env.example - полный.

Сервис настраивают именно шаблоном: docker-compose.yml подаёт контейнерам
`env_file: .env`, а .env получается копией .env.example. Настройка, которой в
шаблоне нет, на новой установке просто не существует - лекарство уже в коде, а
симптом воспроизводится снова, пока админ не прочитает README целиком.
"""

from pathlib import Path

from spool.config import Settings

ENV_EXAMPLE = Path(__file__).resolve().parent.parent / ".env.example"


def test_every_setting_is_listed_in_env_example():
    template = ENV_EXAMPLE.read_text(encoding="utf-8")
    missing = [
        name for name in Settings.model_fields if f"SPOOL_{name.upper()}=" not in template
    ]
    assert not missing, f"нет в .env.example: {', '.join(missing)}"
