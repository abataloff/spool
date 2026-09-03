"""Простейший накатчик миграций: нумерованные .sql из spool/migrations по порядку.

Здесь же живёт стартовая проверка полноты схемы (ensure_schema): она сверяет
`schema_migrations` ровно с тем списком файлов, который накатывает migrate(), -
и держать обе стороны сравнения в одном модуле надёжнее, чем разносить их по
слоям и надеяться, что они не разъедутся. По той же причине рядом лежит и
schema_state: она отвечает на тот же вопрос одним словом для /health.
"""

import logging
from importlib import resources
from pathlib import Path

import aiosqlite

from spool.db import connect, db_path

log = logging.getLogger(__name__)

# Миграции лежат внутри пакета и адресуются через importlib.resources, а не
# относительно исходного дерева. Путь вида `parent.parent / "migrations"` верен
# только при editable-установке, где spool/ и migrations/ лежат рядом в репе;
# в собранном пакете (wheel, образ Docker) он указывал бы в site-packages, где
# каталога нет, - миграции молча не применялись бы.
MIGRATIONS_DIR = Path(str(resources.files("spool"))) / "migrations"


class MigrationsNotFoundError(RuntimeError):
    """Каталог миграций пуст или отсутствует - накатывать нечего."""


def migration_files() -> list[Path]:
    """Миграции установленного пакета, по порядку имён.

    Отдельной функцией, а не выражением по месту, потому что список нужен и
    накатчику, и стартовой проверке: разъехавшись, они дали бы худший из
    исходов - сервис, который проверяет не то, что накатывает.
    """
    return sorted(MIGRATIONS_DIR.glob("*.sql")) if MIGRATIONS_DIR.is_dir() else []


async def _applied_migrations(conn: aiosqlite.Connection) -> set[str]:
    """Имена миграций, отмеченных в базе. Нет таблицы - значит, применено ноль.

    Наличие schema_migrations спрашиваем у sqlite_master, а не ловим
    OperationalError с разбором текста: распознавание ошибок по подстроке уже
    один раз вышло боком (см. #32), а тут оно ещё и не нужно.
    """
    cursor = await conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations'"
    )
    if await cursor.fetchone() is None:
        return set()
    cursor = await conn.execute("SELECT name FROM schema_migrations")
    return {row["name"] for row in await cursor.fetchall()}


async def schema_state(conn: aiosqlite.Connection) -> str:
    """Состояние схемы одним словом: "ok", "ahead" или "behind".

    Написана для /health: тот отвечает без токена, поэтому наружу уходит только
    слово - имена миграций и счётчики выдавали бы содержимое базы и точную
    версию образа, а мониторингу для тревоги хватает и слова.

    Отдельно от ensure_schema, потому что задача другая: та отказывает на
    старте, эта обязана вернуть ответ на любой базе и ничего не уронить. Обе
    сравнивают один и тот же список файлов пакета с одной и той же таблицей
    schema_migrations и живут в одном модуле - ровно затем, чтобы «сервис
    проверяет не то, что накатывает» не случилось и здесь.

    "behind" (в базе накачены не все миграции пакета) проверяется первым:
    недостача опаснее излишка, и на базе, которая разом и отстала, и ушла
    вперёд, чинить надо именно её. Через /health это состояние видно редко, но
    не никогда: недокаченная база не даёт входу стартовать, зато файл базы
    могут подменить уже на ходу - например, восстановив её из старого бэкапа
    под работающим сервисом.

    Пустой каталог миграций сюда не доезжает: пакет, собранный без них, роняет
    ensure_schema ещё на старте, а список файлов у работающего процесса потом
    не меняется.
    """
    expected = {path.name for path in migration_files()}
    applied = await _applied_migrations(conn)
    if expected - applied:
        return "behind"
    if applied - expected:
        return "ahead"
    return "ok"


async def ensure_schema(conn: aiosqlite.Connection) -> None:
    """Не даёт стартовать на базе, где накачены не все миграции пакета.

    Раньше проверялось наличие одной таблицы messages, то есть ловилась только
    совсем пустая база. Установка с миграциями 001-003 такую проверку проходила,
    сервис рапортовал о готовности и падал позже - на первом запросе, который
    дотягивался до таблицы из 004 или 005 (#12, #32). Симптом при этом
    появлялся далеко от причины, поэтому сверяем весь список сразу на старте.

    Ожидаемое берётся из MIGRATIONS_DIR, то есть из самого установленного
    пакета через importlib.resources, а не из каталога запуска: путь,
    посчитанный относительно cwd, сошёлся бы только при запуске из репозитория,
    а в контейнере указывал бы в никуда - и проверка либо молчала бы всегда,
    либо всегда отказывала.
    """
    expected_files = migration_files()
    # Пустой каталог означает то же, что и для migrate(): пакет собран без
    # миграций. Отдельным сообщением, потому что чинится это пересборкой
    # образа, а не командой `spool migrate` - та упадёт с тем же текстом.
    if not expected_files:
        raise MigrationsNotFoundError(
            f"Каталог миграций пуст или не найден: {MIGRATIONS_DIR}. "
            "Похоже, пакет собран без файлов миграций."
        )

    expected = {path.name for path in expected_files}
    applied = await _applied_migrations(conn)

    if missing := sorted(expected - applied):
        raise RuntimeError(
            f"В базе {db_path()} накачены не все миграции: не хватает "
            f"{', '.join(missing)} (применено {len(applied)} из {len(expected)}). "
            "Выполните `spool migrate` перед запуском."
        )

    # Обратный случай: в базе есть миграции, которых нет в пакете, - образ
    # откатили на версию младше базы. Предупреждение, а не отказ: откат - это
    # обычно уже аварийная мера, и запретить его значило бы отобрать последний
    # способ вернуть сервис в строй. Работать в такой конфигурации чаще всего
    # можно (новые миграции добавляют таблицы и колонки, которых старый код
    # просто не касается), но полагаться на это молча нельзя - если новая
    # миграция что-то переименовала или удалила, отвалится оно уже на запросах,
    # и строка в логе будет единственной подсказкой, с чего начинать.
    if unknown := sorted(applied - expected):
        log.warning(
            "В базе %s есть миграции, которых нет в этом пакете: %s. Похоже, "
            "версия сервиса младше версии базы: схема могла уехать вперёд, и "
            "часть запросов способна отвалиться. Верните версию, которой "
            "накатывали базу, либо проверьте работу вручную.",
            db_path(), ", ".join(unknown),
        )


async def migrate() -> None:
    # Пустой каталог - это поломка сборки или упаковки, а не штатный ноль
    # миграций. Без этой проверки migrate() отрапортовала бы об успехе на
    # пустой базе, и причину пришлось бы искать по симптому «воркеры не
    # стартуют, хотя миграции прошли».
    pending_files = migration_files()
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
