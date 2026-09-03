import asyncio
import logging
import sys

import typer

from spool import __version__
from spool.config import settings

app = typer.Typer(help="spool - архив Telegram-переписки с доступом через MCP и REST")


def _version_callback(value: bool) -> None:
    # is_eager + Exit: версию нужно напечатать до разбора подкоманд, чтобы
    # `spool --version` работал сам по себе, без указания команды.
    if value:
        typer.echo(__version__)
        raise typer.Exit()


@app.callback()
def main(
    version: bool = typer.Option(
        False,
        "--version",
        help="Показать версию и выйти.",
        is_eager=True,
        callback=_version_callback,
    ),
) -> None:
    """spool - архив Telegram-переписки с доступом через MCP и REST."""
    # Журнал настраивается здесь, один раз на любую команду. Раньше это делали
    # шесть команд из одиннадцати, каждая у себя, и у остальных - `chats`,
    # `tail`, все `keys *` - корень оставался пустым: их записи уходили в
    # аварийный logging.lastResort, то есть WARNING и выше, без формата и мимо
    # SPOOL_LOG_LEVEL. Общая точка входа - единственное место, где такое
    # расхождение не заводится снова при добавлении команды.
    #
    # Именно в callback, а не в теле команд: сюда управление приходит до
    # импорта серверных модулей. `spool mcp` тянет MCP SDK, а тот в
    # конструкторе сервера зовёт свой basicConfig с RichHandler; basicConfig
    # при уже занятом корне молча не делает ничего, так что настроить журнал
    # должны успеть мы, а не библиотека.
    #
    # `--version` сюда не доходит: его eager-callback печатает версию и выходит
    # раньше, и настраивать журнал ради одной строки версии незачем.
    _setup_logging()


#: Чужие логгеры, которым нельзя отдавать журнал целиком, и порог громкости.
#: Порог - не вкусовщина, а граница секрета:
#:
#: - `aiosqlite` на DEBUG печатает каждый запрос вместе со значениями
#:   параметров, а через параметры проходят `token_hash` и `password_hash`
#:   сессий панели и `key_hash` ключей интеграций. В журнале происшествий,
#:   который потом кому-нибудь показывают, этому не место;
#: - `httpx` уже на INFO печатает адрес запроса целиком, а у Bot API токен
#:   лежит прямо в пути (`/bot<токен>/getUpdates`), - то есть на уровне по
#:   умолчанию коллектор выкладывал в лог собственный токен бота.
#:
#: Гасится ровно чужое: свой код на DEBUG остаётся на DEBUG, отладка не
#: страдает. Хочется увидеть SQL - остаётся `sqlite3` со стороны базы или
#: временная правка, но это осознанное действие, а не побочный эффект
#: SPOOL_LOG_LEVEL.
SECRET_LEAKING_LOGGERS = {"aiosqlite": logging.INFO, "httpx": logging.WARNING}


def _setup_logging() -> None:
    """Один обработчик на корне: уровень из SPOOL_LOG_LEVEL, вывод в stderr.

    force=True - не перестраховка, а правило «настройка журнала принадлежит
    программе, а не библиотеке, которую она импортировала». basicConfig при уже
    занятом корне молча не делает ничего, и SPOOL_LOG_LEVEL тогда не значит
    ничего тоже: так и было с `spool mcp`, где MCPServer в конструкторе зовёт
    свой configure_logging и вешает на корень RichHandler. Сейчас настройка
    происходит в callback, до этого импорта, и force снимает уже не его, а
    любого следующего желающего.

    Цена force - он не только снимает чужие обработчики, но и закрывает их.
    В бою это ничего не значит (закрывать нечего, stderr живёт столько же,
    сколько процесс), а вот под pytest закрытым оказывается его собственный
    перехват вывода; поэтому набор тестов возвращает состояние logging вокруг
    каждого теста - см. фикстуру logging_restored в tests/conftest.py.

    stream=sys.stderr задан явно, хотя это и умолчание basicConfig: у
    `spool mcp` в режиме stdio канал протокола - это stdout, и одна посторонняя
    строка там рвёт связь с клиентом. Такое умолчание должно быть видно в коде,
    а не подразумеваться.
    """
    logging.basicConfig(
        level=settings.log_level,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        stream=sys.stderr,
        force=True,
    )
    # Порог, а не жёсткий уровень: max с уровнем корня. Поставить чужому
    # логгеру INFO «просто так» нельзя - собственный уровень логгера сильнее
    # уровня корня, и при SPOOL_LOG_LEVEL=ERROR aiosqlite стал бы, наоборот,
    # разговорчивее остального сервиса.
    root_level = logging.getLogger().level
    for name, floor in SECRET_LEAKING_LOGGERS.items():
        logging.getLogger(name).setLevel(max(root_level, floor))


async def _check_schema(conn) -> None:
    """Короткое сообщение и код 1 вместо трейсбека `no such table`.

    Проверяются все миграции пакета, а не одна таблица: база, доехавшая до
    середины списка, обязана останавливать команду так же, как совсем пустая, -
    см. spool/migrate.py.
    """
    from spool.migrate import ensure_schema

    try:
        await ensure_schema(conn)
    except RuntimeError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from exc


def _check_schema_on_start() -> None:
    """Та же проверка для команд, которые сами не async: входы сервиса.

    Соединение открывает сама, потому что коллектор, воркеры и сетевые входы
    до старта своего цикла (или чужого сервера - uvicorn, MCP SDK) базы не
    касаются. Своя копия ensure_schema внутри них остаётся - она страхует
    вызовы мимо CLI, - но человеку в терминале и в логе контейнера отказ
    полагается видеть одной строкой, а не трейсбеком. У `spool mcp --stdio`
    это ещё и единственный шанс объясниться: stdout там занят протоколом.
    """
    from spool.db import connect

    async def _run() -> None:
        async with connect() as conn:
            await _check_schema(conn)

    asyncio.run(_run())


@app.command()
def migrate() -> None:
    """Накатить миграции БД."""
    from spool.migrate import MigrationsNotFoundError
    from spool.migrate import migrate as run_migrate

    try:
        asyncio.run(run_migrate())
    except MigrationsNotFoundError as exc:
        # Поломка упаковки, а не ошибка пользователя: трейсбек тут ничего не
        # добавляет, а внятный текст и код 1 останавливают запуск сервиса.
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from exc


@app.command()
def collect() -> None:
    """Запустить коллектор: слушает апдейты и пишет их в БД."""
    from spool.collector import run_all

    _check_schema_on_start()
    asyncio.run(run_all())


@app.command()
def outbox() -> None:
    """Запустить воркер отправки исходящих."""
    from spool.outbox.worker import run

    _check_schema_on_start()
    asyncio.run(run())


@app.command()
def media() -> None:
    """Запустить воркер выкачки вложений."""
    from spool.media.worker import run

    _check_schema_on_start()
    asyncio.run(run())


@app.command("media-backfill")
def media_backfill() -> None:
    """Завести записи в очереди для вложений, которые в неё не попали.

    Нужна после SPOOL_MEDIA_ENABLED=false: пока выкачка выключена, записи не
    заводятся вовсе, а сам коллектор к старым сообщениям не возвращается.
    Запуск повторно безопасен - уже заведённые записи команда не трогает.
    """
    from spool.db import connect
    from spool.media.backfill import MediaDisabledError, backfill

    async def _run() -> None:
        async with connect() as conn:
            await _check_schema(conn)
            try:
                enqueued, scanned = await backfill(conn)
            except MediaDisabledError as exc:
                typer.echo(str(exc), err=True)
                raise typer.Exit(code=1) from exc
        typer.echo(f"Просмотрено сообщений: {scanned}, заведено записей: {enqueued}")

    asyncio.run(_run())


@app.command()
def api() -> None:
    """Запустить REST API."""
    import uvicorn

    from spool.auth import check_network_exposure, check_token_is_transferable

    # Те же проверки выполнит lifespan, но оттуда RuntimeError доходит до
    # человека трейсбеком uvicorn с кодом выхода 3. До запуска сервера отказ -
    # одна строка текста и код 1, как у команды mcp. Обе проверки здесь, а не
    # одна: небезопасная конфигурация и непередаваемый токен одинаково
    # означают «сервис запускать нельзя», и разное поведение у них выглядело
    # бы случайностью.
    try:
        check_token_is_transferable()
        check_network_exposure(settings.api_host, "API", "SPOOL_API_HOST")
    except RuntimeError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from exc

    # Схему проверяем до uvicorn по той же причине: из lifespan отказ приезжает
    # трейсбеком с кодом 3, а «накачены не все миграции» человек должен прочесть
    # одной строкой - и в терминале, и в логе контейнера.
    _check_schema_on_start()

    # По умолчанию uvicorn идёт с proxy_headers=True и forwarded_allow_ips=
    # 127.0.0.1, то есть переписывает scope["client"] из X-Forwarded-For, если
    # соединение пришло с loopback. Ровно так стоит `spool api` за nginx на той
    # же машине - и тогда любой клиент подделкой заголовка выбирает себе адрес,
    # по которому считается пауза после неверных паролей: она обходится одной
    # строкой (см. spool/admin/throttle.py). Молча полагаться на то, что чужой
    # nginx перезапишет заголовок, нельзя - минимальный proxy_pass его не
    # трогает, и поломка не видна снаружи. Поэтому по умолчанию заголовок не
    # разбирается вовсе, а доверие включается явно, списком адресов прокси.
    trusted = settings.trusted_proxy_addresses
    if trusted:
        # Через typer, а не через logging: это предупреждение о том, что
        # сервису велели верить чужому заголовку, и оно должно быть видно при
        # любом SPOOL_LOG_LEVEL - в том числе при ERROR, где запись уровня
        # WARNING до вывода не дошла бы.
        typer.echo(
            "X-Forwarded-For принимается от: "
            + ", ".join(trusted)
            + ". Прокси обязан перезаписывать этот заголовок "
            "(proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for), "
            "иначе адрес клиента подделывается одной строкой.",
            err=True,
        )
    uvicorn.run(
        "spool.api.app:app",
        host=settings.api_host,
        port=settings.api_port,
        log_level=settings.log_level.lower(),
        # log_config=None - «не трогай logging вовсе»: uvicorn не зовёт
        # dictConfig, не заводит своих обработчиков и не отвязывает свои
        # логгеры от корня. Его записи доезжают до обработчика, поставленного
        # _setup_logging, в одном формате с записями сервиса и ровно по одному
        # разу. Со своей конфигурацией он поставил бы второй обработчик и увёл
        # журнал запросов в stdout, где тот смешался бы с полезным выводом.
        # Уровень при этом всё равно применяется - его берёт log_level выше.
        log_config=None,
        proxy_headers=bool(trusted),
        forwarded_allow_ips=trusted or None,
    )


@app.command()
def mcp(
    http: bool = typer.Option(
        None, "--http/--stdio", help="Слушать по сети вместо stdio (SPOOL_MCP_HTTP)."
    ),
    host: str = typer.Option(None, help="Адрес для --http (SPOOL_MCP_HOST)."),
    port: int = typer.Option(None, help="Порт для --http (SPOOL_MCP_PORT)."),
    path: str = typer.Option(None, help="Путь эндпоинта для --http (SPOOL_MCP_PATH)."),
) -> None:
    """Запустить MCP-сервер: stdio по умолчанию, с --http - по сети.

    stdio подключает Claude Code на этой же машине. По сети (--http) вход
    требует X-Spool-Token со значением SPOOL_API_TOKEN - тот же секрет, что у
    REST.
    """
    from spool.mcp.server import main, run_http

    # None у флага означает «не задано в командной строке» - тогда решает
    # конфиг. Иначе --stdio нечем было бы перебить SPOOL_MCP_HTTP=true.
    use_http = settings.mcp_http if http is None else http
    if not use_http:
        # Журнал в этом режиме настроен всё равно - вопрос только, кем: импорт
        # spool.mcp.server выше зовёт configure_logging из MCP SDK. Настройка
        # из callback происходит раньше этого импорта и перебивает его, так что
        # здесь ничего делать не надо: наш обработчик пишет в stderr, stdout
        # остаётся каналом протокола, а уровень слушается.
        #
        # Схему проверяем здесь, до запуска транспорта: у stdio объясниться
        # потом уже негде - канал протокола это stdout, и посторонние строки в
        # нём рвут связь с клиентом. У --http ту же проверку делает run_http
        # вместе с остальными стартовыми, поэтому здесь она только для stdio.
        _check_schema_on_start()
        main()
        return

    try:
        run_http(host=host, port=port, path=path)
    except RuntimeError as exc:
        # Небезопасная конфигурация: человек читает это в логе контейнера,
        # трейсбек тут только мешает. Код 1 - чтобы оркестратор не счёл
        # остановку штатной.
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from exc


@app.command()
def chats(consumer: str = "claude", unread: bool = False, limit: int = 30) -> None:
    """Показать чаты и число непрочитанного."""
    from spool import repository
    from spool.db import connect

    async def _run() -> None:
        async with connect() as conn:
            await _check_schema(conn)
            rows = await repository.list_chats(conn, consumer, unread, limit)
        for row in rows:
            mark = f"{row['unread']:>3} новых" if row["unread"] else "  -      "
            title = row["title"] or row["external_chat_id"]
            typer.echo(f"#{row['id']:<5} {mark}  [{row['account']}] {title}")

    asyncio.run(_run())


@app.command()
def tail(chat_id: int, limit: int = 20) -> None:
    """Показать последние сообщения чата."""
    from spool import repository
    from spool.db import connect, from_db_time

    async def _run() -> None:
        async with connect() as conn:
            await _check_schema(conn)
            rows = await repository.get_messages(conn, chat_id, limit=limit)
        for row in reversed(rows):
            # SQLite отдаёт время строкой, поэтому для форматирования нужен datetime.
            sent_at = from_db_time(row["sent_at"])
            when = f"{sent_at:%d.%m %H:%M}" if sent_at else "--.-- --:--"
            sender = row["sender_username"] or row["sender_first_name"] or "?"
            who = "→" if row["direction"] == "out" else sender
            typer.echo(f"[{when}] {who}: {row['text'] or '<вложение>'}")

    asyncio.run(_run())


keys_app = typer.Typer(help="Ключи интеграций: выпуск, список, отзыв.")
app.add_typer(keys_app, name="keys")

#: Границы того, что принимает `spool keys add`. Сто лет и двести символов -
#: то же, что и у формы панели (MAX_EXPIRES_DAYS/MAX_KEY_NAME_LENGTH в
#: spool/admin/routes.py): две двери к одному замку не должны разъезжаться.
#:
#: Своя копия, а не импорт оттуда, - по той же причине, по которой routes.py
#: держит свою копию _local_time вместо импорта из этого модуля: там за
#: константой приехали бы fastapi и jinja2, тут - typer и весь CLI. Ради двух
#: чисел тащить в чужой процесс полпакета - плохой обмен, и зависимость
#: получилась бы круговой.
#:
#: Верхняя граница срока нужна не для красоты: без неё `--expires-days`
#: с 99999999 роняет команду трейсбеком OverflowError («date value out of
#: range»), а с 10**20 - трейсбеком уже из timedelta.
MAX_EXPIRES_DAYS = 36525
MAX_KEY_NAME_LENGTH = 200


def _format_key_time(value: str | None) -> str:
    """Время из базы в вид для чтения глазами - в местной зоне и с её пометкой.

    Год нужен: сроки бывают дальние. Зона - потому что в базе время хранится в
    UTC, и печатать его как есть нельзя: ключ, отозванный в 01:02 по местному
    времени, показывался как «02.09.2026 22:02», то есть вчерашним числом. Для
    «когда последний раз ходили» это терпимо, для срока действия - нет: по этой
    строке человек решает, жив ключ или пора выпускать новый.

    astimezone() без аргумента переводит в зону машины, %Z дописывает её имя -
    иначе у строки остаётся два прочтения, и это ровно та неоднозначность, из-за
    которой путаница и вышла. В контейнере без TZ зона называется UTC, и строка
    честно об этом говорит.
    """
    from spool.db import from_db_time

    moment = from_db_time(value)
    return f"{moment.astimezone():%d.%m.%Y %H:%M %Z}" if moment else "-"


def _key_state(row: dict) -> str:
    """Одна колонка на весь жизненный цикл ключа: почему он работает или нет."""
    from datetime import UTC, datetime

    from spool.db import from_db_time

    if row["revoked_at"]:
        return f"отозван {_format_key_time(row['revoked_at'])}"
    expires_at = from_db_time(row["expires_at"])
    if expires_at is None:
        return "действует бессрочно"
    if expires_at <= datetime.now(UTC):
        return f"истёк {_format_key_time(row['expires_at'])}"
    return f"действует до {_format_key_time(row['expires_at'])}"


@keys_app.command("list")
def keys_list() -> None:
    """Показать ключи интеграций - вместе с отозванными и истёкшими.

    Отозванные не прячем: «отозван тогда-то» - это и есть ответ на вопрос,
    почему интеграция перестала ходить.
    """
    from spool import repository
    from spool.db import connect

    async def _run() -> None:
        async with connect() as conn:
            await _check_schema(conn)
            rows = await repository.list_integration_keys(conn)
        if not rows:
            typer.echo("Ключей нет. Выпустить: spool keys add <имя>")
            return
        for row in rows:
            used = (
                f"{_format_key_time(row['last_used_at'])} с {row['last_used_ip'] or '?'}"
                if row["last_used_at"]
                else "не использовался"
            )
            typer.echo(
                f"#{row['id']:<4} {row['prefix']}...  {row['scope']:<5}  "
                f"{_key_state(row):<33}  {used:<32}  {row['name']}"
            )
        # Колонка состояния говорит про сам ключ, а при пустом SPOOL_API_TOKEN
        # сервис пускает вообще всех - и «действует» читалось бы как «доступ
        # ограничен этим ключом», чего нет. Отдельной строкой, а не в колонке:
        # это состояние сервиса, а не свойство конкретного ключа.
        if not settings.api_token:
            # Формулировка та же, что у warn_if_keys_are_ignored в логе, и по
            # той же причине: «ключи ничего не ограничивают» с появлением
            # областей стало неправдой - область предъявленного ключа
            # проверяется и здесь. Неограничен ровно тот, кто заголовок не
            # прислал, и сказать про это надо прямо, иначе человек решит, что
            # read-ключ в этом режиме безопасен ровно настолько же.
            typer.echo(
                "Внимание: SPOOL_API_TOKEN пуст - сервис пускает всех, включая "
                "отозванные ключи и запросы без заголовка, и все они получают "
                "полные права. Область проверяется только у честно предъявленного "
                "ключа: read-ключ не отправляет, а без заголовка отправляет кто "
                "угодно. Границей доступа ключи станут, когда токен будет задан.",
                err=True,
            )

    asyncio.run(_run())


@keys_app.command("add")
def keys_add(
    name: str = typer.Argument(..., help="Чей это ключ: «Claude Code на ноутбуке»."),
    expires_days: int = typer.Option(
        None, "--expires-days", help="Срок действия в днях. Без него ключ бессрочный."
    ),
    scope: str = typer.Option(
        None,
        "--scope",
        help=(
            "Область действия: read - только чтение архива, write - ещё и отправка "
            "сообщений. По умолчанию write."
        ),
    ),
) -> None:
    """Выпустить ключ. Значение печатается один раз - в базе только хеш."""
    from datetime import UTC, datetime, timedelta

    from spool.auth import DEFAULT_SCOPE, SCOPES, TOKEN_HEADER, issue_key
    from spool.db import connect

    if not name.strip():
        typer.echo("Имя ключа пустое: по нему потом узнают, чей это ключ.", err=True)
        raise typer.Exit(code=1)
    if len(name.strip()) > MAX_KEY_NAME_LENGTH:
        typer.echo(
            f"Имя ключа длиннее {MAX_KEY_NAME_LENGTH} символов: это подпись "
            "«чей это ключ», а не описание интеграции.",
            err=True,
        )
        raise typer.Exit(code=1)
    # Умолчание берём из auth, а не пишем строкой в объявлении опции: правило
    # «ключ по умолчанию умеет всё, как SPOOL_API_TOKEN» одно на весь сервис.
    # Сравниваем именно с None: пустая строка - это заданная опция с мусорным
    # значением (`--scope "$SCOPE"` с незаданной переменной), и раздать по ней
    # полный доступ молча значило бы ошибиться в сторону разрешения.
    if scope is None:
        scope = DEFAULT_SCOPE
    if scope not in SCOPES:
        # Опечатку ловим здесь, хотя её не пропустит и CHECK в схеме: оттуда
        # она вернулась бы трейсбеком IntegrityError, из которого не видно,
        # что вообще можно писать в --scope.
        typer.echo(
            f"Неизвестная область {scope!r}: допустимы {' и '.join(SCOPES)}.", err=True
        )
        raise typer.Exit(code=1)
    if expires_days is not None and expires_days < 1:
        # Ноль и отрицательное дали бы ключ, истёкший в момент выпуска, - это
        # почти наверняка опечатка, а не желание выпустить мёртвый ключ.
        typer.echo("--expires-days должен быть положительным числом дней.", err=True)
        raise typer.Exit(code=1)
    if expires_days is not None and expires_days > MAX_EXPIRES_DAYS:
        # Проверяем до timedelta: на больших числах переполняется уже она сама,
        # и вместо строки с объяснением в терминал приезжает трейсбек.
        typer.echo(
            f"--expires-days больше {MAX_EXPIRES_DAYS} дней (это сто лет). Ключ "
            "на такой срок - это бессрочный ключ: не указывайте --expires-days.",
            err=True,
        )
        raise typer.Exit(code=1)

    expires_at = (
        datetime.now(UTC) + timedelta(days=expires_days) if expires_days is not None else None
    )

    async def _run() -> None:
        async with connect() as conn:
            await _check_schema(conn)
        value, row = await issue_key(name.strip(), expires_at, scope)
        typer.echo(
            f"Ключ #{row['id']} «{row['name']}» выпущен, область {row['scope']}, "
            f"{_key_state(row)}."
        )
        typer.echo("")
        typer.echo(f"    {value}")
        typer.echo("")
        typer.echo(
            "Сохраните значение сейчас: в базе лежит только его хеш, показать "
            "второй раз неоткуда. Потерянный ключ не восстанавливают, а отзывают "
            "и выпускают заново."
        )
        typer.echo(f"Передавать в заголовке {TOKEN_HEADER}.")
        # Про ограничение говорим прямо при выпуске: иначе отказ на отправке
        # разбирают как поломку сервиса, а не как выданную область.
        if row["scope"] != DEFAULT_SCOPE:
            typer.echo(
                "Область read - только чтение: отправка сообщений и действия с "
                "очередями таким ключом отклоняются."
            )

    asyncio.run(_run())


@keys_app.command("revoke")
def keys_revoke(
    key_id: int = typer.Argument(..., help="Номер ключа из `spool keys list`."),
) -> None:
    """Отозвать ключ. Действует сразу, перезапускать сервис не нужно."""
    from spool import repository
    from spool.auth import hash_key
    from spool.db import connect, transaction

    async def _run() -> None:
        async with connect() as conn:
            await _check_schema(conn)
            async with transaction(conn):
                revoked = await repository.revoke_integration_key(conn, key_id)
            # Строку читаем в обоих исходах: при удаче - чтобы сверить её хеш с
            # конфиговым токеном, при отказе - чтобы объяснить его причину.
            existing = {row["id"]: row for row in await repository.list_integration_keys(conn)}
            if revoked:
                typer.echo(
                    f"Ключ #{key_id} отозван: он перестаёт работать сразу, "
                    "перезапускать сервис не нужно."
                )
                # Обещание «перестаёт работать» бывает неправдой: если это же
                # значение скопировали ещё и в SPOOL_API_TOKEN, доступ по нему
                # останется - секрет едет в том же заголовке, и проверка его
                # примет. Отзыв - ровно та операция, где верят на слово,
                # поэтому оговариваем вслух. Хеш конфигового токена считаем той
                # же функцией, значение самого ключа при этом нигде не всплывает.
                row = existing.get(key_id)
                if (
                    row is not None
                    and settings.api_token
                    and hash_key(settings.api_token) == row["key_hash"]
                ):
                    typer.echo(
                        "Внимание: это же значение задано в SPOOL_API_TOKEN, и по "
                        "нему доступ сохраняется. Смените SPOOL_API_TOKEN.",
                        err=True,
                    )
                return
        # Отказ объясняем по-разному: «нет такого» и «уже отозван» чинятся
        # по-разному, а из общего «не вышло» непонятно, что делать дальше.
        row = existing.get(key_id)
        if row is None:
            typer.echo(f"Ключа #{key_id} нет. Посмотреть выпущенные: spool keys list", err=True)
        else:
            typer.echo(
                f"Ключ #{key_id} «{row['name']}» уже отозван "
                f"{_format_key_time(row['revoked_at'])}.",
                err=True,
            )
        raise typer.Exit(code=1)

    asyncio.run(_run())


if __name__ == "__main__":
    app()
