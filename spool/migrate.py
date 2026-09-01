"""Простейший накатчик миграций: нумерованные .sql из spool/migrations по порядку."""

import logging
from importlib import resources
from pathlib import Path

from spool.db import connect

log = logging.getLogger(__name__)

# Миграции лежат внутри пакета и адресуются через importlib.resources, а не
# относительно исходного дерева. Путь вида `parent.parent / "migrations"` верен
# только при editable-установке, где spool/ и migrations/ лежат рядом в репе;
# в собранном пакете (wheel, образ Docker) он указывал бы в site-packages, где
# каталога нет, - миграции молча не применялись бы.
MIGRATIONS_DIR = Path(str(resources.files("spool"))) / "migrations"


class MigrationsNotFoundError(RuntimeError):
    """Каталог миграций пуст или отсутствует - накатывать нечего."""


async def migrate() -> None:
    # Пустой каталог - это поломка сборки или упаковки, а не штатный ноль
    # миграций. Без этой проверки migrate() отрапортовала бы об успехе на
    # пустой базе, и причину пришлось бы искать по симптому «воркеры не
    # стартуют, хотя миграции прошли».
    pending_files = sorted(MIGRATIONS_DIR.glob("*.sql")) if MIGRATIONS_DIR.is_dir() else []
    if not pending_files:
        raise MigrationsNotFoundError(
            f"Каталог миграций пуст или не найден: {MIGRATIONS_DIR}. "
            "Похоже, пакет собран без файлов миграций."
        )

    applied_now = 0
    async with connect() as conn:
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " name TEXT PRIMARY KEY,"
            " applied_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')))"
        )
        cursor = await conn.execute("SELECT name FROM schema_migrations")
        applied = {row["name"] for row in await cursor.fetchall()}

        for path in pending_files:
            if path.name in applied:
                continue
            log.info("Применяю миграцию %s", path.name)
            # Файл миграции - несколько выражений, поэтому executescript.
            # Оборачивать его в transaction() нельзя: executescript коммитит
            # открытую транзакцию перед выполнением скрипта, так что BEGIN
            # ушёл бы впустую, а парный COMMIT упал бы без активной транзакции.
            # Поэтому скрипт выполняется как есть, а запись в schema_migrations
            # идёт следом отдельным автокоммитным выражением: упавшая на
            # середине миграция просто не будет отмечена применённой.
            await conn.executescript(path.read_text())
            await conn.execute(
                "INSERT INTO schema_migrations (name) VALUES (?)", (path.name,)
            )
            applied_now += 1

    # Числа в логе, а не голое «применены»: по ним сразу видно, что накат
    # действительно что-то сделал (или что база уже была актуальна).
    log.info(
        "Миграции применены: новых %s, всего в базе %s из %s",
        applied_now, len(applied) + applied_now, len(pending_files),
    )
