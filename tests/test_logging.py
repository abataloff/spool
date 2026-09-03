"""Журнал сервиса: он вообще есть, он один и он в stderr.

Проверяется то, что раньше пропадало молча (#35). Команды `spool api` и
`spool mcp --http` отдают запуск uvicorn, а тот настраивает только свои
логгеры: корневого обработчика не появлялось, и всё, что сервис пишет через
`log.info` - «выпущен ключ интеграции #N», адрес сетевого входа, отметки
живости, - в вывод не попадало вовсе.

Здесь же закреплена чистота stdout у stdio: там stdout - это канал протокола
MCP, и одна посторонняя строка в нём рвёт связь с клиентом. Проверка идёт
подпроцессом, а не подменами внутри процесса: интересно ровно то, что видит
клиент на другом конце трубы.
"""

import io
import json
import logging
import os
import re
import subprocess
import sys
from pathlib import Path

import httpx
import pytest
import uvicorn
from typer.testing import CliRunner

from spool import cli
from spool.config import settings
from spool.db import connect

#: Корень репозитория - того, из которого приехал импортированный `spool`, а не
#: того, что прописан в venv: набор гоняют и из отдельной копии дерева, и
#: подпроцессу нужно отдать ровно проверяемый код.
REPO_ROOT = Path(cli.__file__).resolve().parent.parent

#: Логгеры, которые правит uvicorn при настройке журнала. Перечислены, чтобы
#: фикстура вернула их к умолчаниям перед тестом: своя конфигурация uvicorn
#: ставит им propagate=False, и приехавшая из соседнего теста она отвязала бы
#: их от корня ещё до того, как тест что-нибудь проверит.
UVICORN_LOGGERS = ("uvicorn", "uvicorn.error", "uvicorn.access", "uvicorn.asgi")


@pytest.fixture
def uvicorn_logging_reset():
    """Даёт тесту логгеры uvicorn в том виде, в каком их застаёт свежий процесс.

    Только сброс на входе: возвращает всё как было автоиспользуемая
    logging_restored из tests/conftest.py, одна на весь набор. Сброс нужен
    затем, что uvicorn со своей родной конфигурацией ставит этим логгерам
    propagate=False навсегда, а живой `spool api` стартует в чистом процессе, -
    проверять его надо в таком же состоянии, а не в остатках чужого прогона.
    """
    for name in UVICORN_LOGGERS:
        logger = logging.getLogger(name)
        logger.handlers[:] = []
        logger.setLevel(logging.NOTSET)
        logger.propagate = True
    yield


def test_setup_logging_applies_the_level_from_settings(monkeypatch, capsys):
    """SPOOL_LOG_LEVEL применяется к записям сервиса, а не только к uvicorn."""
    monkeypatch.setattr(settings, "log_level", "WARNING")
    cli._setup_logging()

    log = logging.getLogger("spool.проверка")
    log.info("это не должно доехать")
    log.warning("а это должно")

    err = capsys.readouterr().err
    assert "это не должно доехать" not in err
    assert "а это должно" in err


def test_setup_logging_writes_to_stderr_and_leaves_stdout_alone(capsys):
    """Журнал уходит в stderr: у `spool mcp` в режиме stdio stdout занят протоколом."""
    cli._setup_logging()

    logging.getLogger("spool.проверка").info("метка живости")

    captured = capsys.readouterr()
    assert "метка живости" in captured.err
    assert captured.out == ""


def test_setup_logging_takes_over_a_handler_left_by_a_library(monkeypatch, capsys):
    """Чужой обработчик на корне не должен отменять нашу настройку.

    Так и происходит: импорт `spool.mcp.server` создаёт MCPServer, а тот в
    конструкторе зовёт свой configure_logging и вешает на корень RichHandler.
    basicConfig при занятом корне и без force молча не делает ничего - остаются
    чужой формат и чужой уровень, то есть INFO при любом SPOOL_LOG_LEVEL.
    """
    root = logging.getLogger()
    foreign_output = io.StringIO()
    foreign = logging.StreamHandler(foreign_output)
    root.handlers[:] = [foreign]
    root.setLevel(logging.INFO)

    monkeypatch.setattr(settings, "log_level", "WARNING")
    cli._setup_logging()

    logging.getLogger("spool.проверка").info("чужой обработчик это пропустил бы")

    assert foreign not in root.handlers
    assert foreign_output.getvalue() == ""
    assert "чужой обработчик" not in capsys.readouterr().err


def _uvicorn_call(monkeypatch, argv: list[str]) -> tuple[object, dict]:
    """Запускает команду, перехватив uvicorn.run, и отдаёт её аргументы.

    Подменяется именно `uvicorn.run`: без этого тест не упал бы, а повис на
    вечно слушающем сервере.
    """
    captured: dict = {}

    def fake_run(app, **kwargs) -> None:
        captured["app"] = app
        captured["kwargs"] = kwargs

    monkeypatch.setattr("uvicorn.run", fake_run)
    result = CliRunner().invoke(cli.app, argv)
    assert result.exit_code == 0, result.output
    return captured["app"], captured["kwargs"]


def _lines_of_one_stream(app, kwargs) -> list[str]:
    """Отдаёт uvicorn его конфигурацию и смотрит, что доедет до нашего обработчика.

    Настоящий uvicorn.Config, а не сверка со словарём: проверять надо не то,
    что мы передали, а то, что из этого вышло, - настройка журнала происходит
    прямо в конструкторе Config.
    """
    output = io.StringIO()
    root = logging.getLogger()
    root.handlers[:] = [logging.StreamHandler(output)]
    root.setLevel(logging.INFO)

    uvicorn.Config(app, **kwargs)

    logging.getLogger("uvicorn.error").info("строка uvicorn")
    logging.getLogger("uvicorn.access").info("журнал запросов")
    logging.getLogger("spool.проверка").info("строка сервиса")
    return output.getvalue().splitlines()


def _assert_logging_is_set_up() -> None:
    """Корень настроен нами: наш единственный обработчик и уровень из настроек.

    Уровня мало: WARNING - это и умолчание корня, и на нём проверка прошла бы,
    даже если настройки не случилось вовсе. Поэтому уровень берётся DEBUG, а
    обработчик сверяется поимённо: под pytest у корня их четыре своих, и
    команда, не настроившая журнал, разложить их в одну переменную не даст.
    """
    root = logging.getLogger()
    assert root.level == logging.DEBUG
    (handler,) = root.handlers
    assert isinstance(handler, logging.StreamHandler)
    assert handler.formatter is not None
    assert handler.formatter._fmt.startswith("%(asctime)s")


#: Все команды CLI, кроме долгоживущих (`collect`, `outbox`, `media`) и самих
#: сетевых входов - у тех своя проверка ниже, с подменённым uvicorn.run.
#: Перечислены поимённо, а не собраны из app: список должен ломаться при
#: появлении новой команды, чтобы её тоже осознанно сюда внесли.
COMMANDS_WITHOUT_A_SERVER = (
    ["migrate"],
    ["media-backfill"],
    ["chats"],
    ["tail", "1"],
    ["keys", "list"],
    ["keys", "add", "Проверка"],
)


@pytest.mark.parametrize("argv", COMMANDS_WITHOUT_A_SERVER, ids=lambda argv: " ".join(argv))
def test_every_command_sets_up_logging(migrated, monkeypatch, argv):
    """SPOOL_LOG_LEVEL действует в любой команде, а не в тех шести, что помнили о нём.

    До этого журнал настраивала каждая команда у себя, и `chats`, `tail` и все
    `keys *` про это забывали: корень у них оставался пустым, записи уходили в
    аварийный logging.lastResort - WARNING и выше, без формата, - а
    SPOOL_LOG_LEVEL не значил ничего. Теперь настройка одна, в callback группы,
    и правило у всех команд одно.
    """
    monkeypatch.setattr(settings, "log_level", "DEBUG")

    result = CliRunner().invoke(cli.app, argv)

    assert result.exit_code == 0, result.output
    _assert_logging_is_set_up()


def test_version_does_not_touch_logging():
    """`--version` - единственное исключение, и оно обязано остаться исключением.

    Его eager-callback печатает версию и выходит, не доходя до тела группы.
    Настраивать журнал ради одной строки версии незачем, но проверить это
    стоит: перенеси настройку строкой выше - и `spool --version` начнёт
    закрывать чужие обработчики (см. force=True в _setup_logging).
    """
    before = logging.getLogger().handlers[:]

    result = CliRunner().invoke(cli.app, ["--version"])

    assert result.exit_code == 0, result.output
    assert logging.getLogger().handlers == before


def test_api_command_sets_up_logging_before_starting_the_server(
    migrated, uvicorn_logging_reset, monkeypatch
):
    """У сетевого входа журнал настроен до старта сервера, а не отдан uvicorn."""
    monkeypatch.setattr(settings, "log_level", "DEBUG")

    _uvicorn_call(monkeypatch, ["api"])

    _assert_logging_is_set_up()


def test_mcp_http_command_sets_up_logging_before_starting_the_server(
    migrated, uvicorn_logging_reset, monkeypatch
):
    """То же у сетевого входа MCP - и вопреки MCP SDK.

    Импорт spool.mcp.server внутри команды создаёт MCPServer, а тот в
    конструкторе вешает на корень свой RichHandler. Настройка из callback
    случается раньше импорта, поэтому чужой basicConfig застаёт корень занятым
    и молча ничего не делает - остаётся наш обработчик и наш уровень.
    """
    monkeypatch.setattr(settings, "log_level", "DEBUG")
    monkeypatch.setattr(settings, "api_token", "test-token-latin-only")

    _uvicorn_call(monkeypatch, ["mcp", "--http"])

    _assert_logging_is_set_up()


def test_api_command_hands_uvicorn_a_config_that_keeps_one_stream(
    migrated, uvicorn_logging_reset, monkeypatch
):
    """Строки uvicorn и строки сервиса выходят одним потоком и по одному разу."""
    monkeypatch.setattr(settings, "log_level", "INFO")
    app, kwargs = _uvicorn_call(monkeypatch, ["api"])

    assert _lines_of_one_stream(app, kwargs) == [
        "строка uvicorn",
        "журнал запросов",
        "строка сервиса",
    ]


def test_mcp_http_command_hands_uvicorn_a_config_that_keeps_one_stream(
    migrated, uvicorn_logging_reset, monkeypatch
):
    """То же для сетевого входа MCP: у него в этом потоке «MCP слушает http://...»."""
    monkeypatch.setattr(settings, "log_level", "INFO")
    monkeypatch.setattr(settings, "api_token", "test-token-latin-only")
    app, kwargs = _uvicorn_call(monkeypatch, ["mcp", "--http"])

    assert _lines_of_one_stream(app, kwargs) == [
        "строка uvicorn",
        "журнал запросов",
        "строка сервиса",
    ]


#: Стартовая отметка stdio в нашем формате: дата, уровень, имя логгера, текст.
#: Сверяется целиком, а не подстрокой: под чужим обработчиком (MCP SDK вешает
#: свой RichHandler при импорте) эта же запись тоже оказалась бы в stderr - но
#: чужим форматом и чужим уровнем, мимо SPOOL_LOG_LEVEL.
STDIO_STARTUP_LINE = re.compile(
    r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3} INFO\s+spool\.mcp\.server: MCP слушает stdio$",
    re.MULTILINE,
)


@pytest.mark.parametrize("level,startup_line_shown", [("INFO", True), ("WARNING", False)])
def test_mcp_stdio_keeps_stdout_for_the_protocol_and_logs_to_stderr(
    migrated, tmp_path, level, startup_line_shown
):
    """У stdio в stdout нет ничего, кроме протокола, а журнал уходит в stderr.

    Подпроцессом, потому что подменённые внутри процесса потоки как раз и
    скрыли бы поломку: рвёт связь с клиентом настоящий байт в настоящей трубе.
    Каталог запуска - временный: рядом с репозиторием лежит .env, и читать его
    настройки посреди теста незачем.

    Второй случай (WARNING) проверяет, что SPOOL_LOG_LEVEL слушается и здесь:
    без своей настройки уровень в этом режиме задаёт MCP SDK, и он всегда INFO.
    """
    handshake = [
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "tests", "version": "1"},
            },
        },
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
    ]
    env = {
        **os.environ,
        "SPOOL_DATABASE_PATH": migrated,
        "SPOOL_MEDIA_DIR": str(tmp_path / "media"),
        "SPOOL_LOG_LEVEL": level,
    }
    proc = subprocess.run(
        [sys.executable, "-m", "spool.cli", "mcp", "--stdio"],
        input="".join(json.dumps(frame) + "\n" for frame in handshake).encode(),
        capture_output=True,
        cwd=tmp_path,
        env=env,
        timeout=120,
    )
    stdout = proc.stdout.decode()
    stderr = proc.stderr.decode()
    assert proc.returncode == 0, stderr

    lines = [line for line in stdout.splitlines() if line.strip()]
    assert lines, f"сервер не ответил, чистоту stdout проверять не на чем: {stderr}"
    for line in lines:
        # Любая посторонняя строка - лог, предупреждение, трейсбек - разбор
        # здесь и провалит: JSON-RPC в stdout идёт по кадру на строку.
        assert json.loads(line)["jsonrpc"] == "2.0", line

    assert "MCP слушает stdio" not in stdout
    assert bool(STDIO_STARTUP_LINE.search(stderr)) is startup_line_shown, stderr


async def test_debug_does_not_print_sql_parameters(migrated, monkeypatch, capsys):
    """На DEBUG в журнал не попадают значения параметров запросов.

    Через параметры проходят `token_hash` и `password_hash` сессий панели и
    `key_hash` ключей интеграций, а aiosqlite на DEBUG печатает каждый запрос
    целиком: `LOG.debug("executing %s", functools.partial(...))`, и SQL вместе
    со значениями лежит прямо в repr. Для воркеров так было и раньше, для
    `spool api` и `spool mcp --http` стало новым - до этого их записи не
    доезжали до обработчика вовсе, и включённый DEBUG у сетевого входа теперь
    делал бы журнал, который опасно кому-нибудь показать.
    """
    monkeypatch.setattr(settings, "log_level", "DEBUG")
    cli._setup_logging()

    async with connect() as conn:
        await conn.execute(
            "SELECT * FROM admin_sessions WHERE token_hash = ?", ("хеш-сессии-панели",)
        )
    logging.getLogger("spool.проверка").debug("отладка своего кода")

    err = capsys.readouterr().err
    assert "хеш-сессии-панели" not in err, "значение параметра уехало в журнал"
    assert "admin_sessions" not in err, "текст запроса уехал в журнал"
    assert "отладка своего кода" in err, "заглушили заодно и отладку своего кода"


def test_debug_does_not_print_the_telegram_token(monkeypatch, capsys):
    """Токен бота не попадает в журнал даже на DEBUG - и не попадал бы на INFO.

    httpx печатает адрес запроса целиком уже на INFO, а у Bot API токен лежит
    прямо в пути: `https://api.telegram.org/bot<токен>/getUpdates`. То есть на
    уровне по умолчанию коллектор выкладывал в журнал собственный токен бота.
    Запрос здесь настоящий, через MockTransport: проверяется та строка, которую
    httpx пишет сам, а не её пересказ.
    """
    monkeypatch.setattr(settings, "log_level", "DEBUG")
    cli._setup_logging()

    transport = httpx.MockTransport(lambda request: httpx.Response(200, json={"ok": True}))
    with httpx.Client(
        base_url="https://api.telegram.org/bot424242:AAHsecretBotToken", transport=transport
    ) as client:
        client.post("/getUpdates")

    err = capsys.readouterr().err
    assert "AAHsecretBotToken" not in err, "токен бота уехал в журнал"


@pytest.mark.parametrize("level,shown", [("DEBUG", True), ("INFO", True), ("ERROR", False)])
def test_the_floor_does_not_make_a_muted_logger_louder(level, shown, monkeypatch, capsys):
    """Приглушённому логгеру задан порог, а не уровень.

    Разница видна на краях. Свой уровень логгера сильнее уровня корня, поэтому
    просто `setLevel(INFO)` означало бы, что при SPOOL_LOG_LEVEL=ERROR aiosqlite
    один остаётся разговорчивым, когда молчит весь остальной сервис. С другой
    стороны, глушить его до WARNING тоже нельзя: на INFO у него есть что
    сказать - например, про исключение при закрытии соединения.
    """
    monkeypatch.setattr(settings, "log_level", level)
    cli._setup_logging()

    logging.getLogger("aiosqlite").info("исключение при закрытии соединения")

    assert ("исключение при закрытии" in capsys.readouterr().err) is shown


#: Мини-набор из двух тестов для проверки самой фикстуры logging_restored.
#: Первый оставляет за собой ровно то, что оставляет любая команда CLI:
#: basicConfig(force=True) снимает и закрывает чужие обработчики и вешает свой
#: на поток, который вот-вот закроется (в бою - stderr, живущий до конца
#: процесса; под pytest - буфер CliRunner). Второй просто пишет запись.
LEAKY_PAIR = '''
import io
import logging


def test_leaves_a_dead_handler_on_the_root():
    stream = io.StringIO()
    logging.basicConfig(stream=stream, force=True)
    stream.close()


def test_writes_a_record_afterwards():
    logging.getLogger("проверка").warning("запись после чужой команды")
'''

#: conftest мини-набора: сбой записи обязан ронять тест. Штатно logging глотает
#: его молча - печатает «--- Logging error ---» в stderr и идёт дальше, - и
#: именно поэтому набор мог оставаться зелёным при мёртвом обработчике на корне.
FATAL_LOGGING_ERRORS = '''
import logging


def _fatal(self, record):
    raise RuntimeError("запись ушла в мёртвый обработчик")


logging.Handler.handleError = _fatal
'''

#: Строка, которой мини-набор подключает нашу фикстуру. Импорт по имени, а не
#: `import *`: autouse-пометка живёт на самой функции, а остальные фикстуры
#: набора (временная база, каталог медиа) мини-набору не нужны.
IMPORT_THE_FIXTURE = "from tests.conftest import logging_restored  # noqa: F401\n"


@pytest.mark.parametrize("with_the_fixture", [True, False])
def test_logging_state_is_restored_between_tests(tmp_path, with_the_fixture):
    """Мёртвый обработчик от одного теста не доезжает до следующего.

    Прогоняется мини-набор из двух тестов - отдельным процессом pytest, дважды:
    с нашей фикстурой и без неё. Второй прогон и есть излом: без восстановления
    состояния второй тест падает на записи в закрытый поток. Так это выглядело
    и на всём наборе - `pytest -s tests` печатал 2931 строку «--- Logging
    error ---», а с фатальным handleError набор разваливался на 21 упавший тест
    и 299 ошибок, то есть зелёным был случайно.

    Подпроцессом, потому что проверяется поведение pytest вокруг тестов -
    изнутри теста его не подсмотреть. Каталог запуска временный: иначе pytest
    подхватил бы конфигурацию репозитория, а с ней и весь набор.
    """
    conftest = FATAL_LOGGING_ERRORS + (IMPORT_THE_FIXTURE if with_the_fixture else "")
    (tmp_path / "conftest.py").write_text(conftest, encoding="utf-8")
    (tmp_path / "test_pair.py").write_text(LEAKY_PAIR, encoding="utf-8")

    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-q", str(tmp_path)],
        capture_output=True,
        cwd=tmp_path,
        env={
            **os.environ,
            # Свой корень репозитория, а не тот, что прописан в venv: набор
            # гоняют и из отдельной копии дерева.
            "PYTHONPATH": str(REPO_ROOT),
            "PYTHONDONTWRITEBYTECODE": "1",
        },
        timeout=300,
    )
    output = proc.stdout.decode() + proc.stderr.decode()

    if with_the_fixture:
        assert proc.returncode == 0, output
        assert "2 passed" in output, output
    else:
        assert proc.returncode != 0, output
        assert "2 passed" not in output, output
