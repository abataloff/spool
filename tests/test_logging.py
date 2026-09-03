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

import pytest
import uvicorn
from typer.testing import CliRunner

from spool import cli
from spool.config import settings

#: Логгеры, которые правит uvicorn при настройке журнала. Перечислены, чтобы
#: фикстура вернула их в исходное состояние: своя конфигурация uvicorn ставит
#: им propagate=False, и утёкшая в соседний тест она отвязала бы их от корня.
UVICORN_LOGGERS = ("uvicorn", "uvicorn.error", "uvicorn.access", "uvicorn.asgi")


@pytest.fixture
def logging_restored():
    """Даёт тесту чистые логгеры uvicorn и возвращает всё как было после.

    Настройка журнала - глобальная и на весь процесс. Восстановление нужно,
    чтобы тест не унёс с собой перехват вывода у следующих; сброс до умолчаний
    на входе - чтобы он сам не наследовал чужую настройку: соседний тест уже
    поднимал uvicorn с его родной конфигурацией, а та ставит логгерам uvicorn
    propagate=False навсегда. Живой `spool api` стартует в свежем процессе, и
    проверять его надо в таком же состоянии, а не в остатках чужого прогона.
    """
    root = logging.getLogger()
    saved_root = (root.handlers[:], root.level)
    saved_uvicorn = {
        name: (logger.handlers[:], logger.level, logger.propagate)
        for name, logger in ((name, logging.getLogger(name)) for name in UVICORN_LOGGERS)
    }
    for name in UVICORN_LOGGERS:
        logger = logging.getLogger(name)
        logger.handlers[:] = []
        logger.setLevel(logging.NOTSET)
        logger.propagate = True
    yield
    root.handlers[:] = saved_root[0]
    root.setLevel(saved_root[1])
    for name, (handlers, level, propagate) in saved_uvicorn.items():
        logger = logging.getLogger(name)
        logger.handlers[:] = handlers
        logger.setLevel(level)
        logger.propagate = propagate


def test_setup_logging_applies_the_level_from_settings(logging_restored, monkeypatch, capsys):
    """SPOOL_LOG_LEVEL применяется к записям сервиса, а не только к uvicorn."""
    monkeypatch.setattr(settings, "log_level", "WARNING")
    cli._setup_logging()

    log = logging.getLogger("spool.проверка")
    log.info("это не должно доехать")
    log.warning("а это должно")

    err = capsys.readouterr().err
    assert "это не должно доехать" not in err
    assert "а это должно" in err


def test_setup_logging_writes_to_stderr_and_leaves_stdout_alone(logging_restored, capsys):
    """Журнал уходит в stderr: у `spool mcp` в режиме stdio stdout занят протоколом."""
    cli._setup_logging()

    logging.getLogger("spool.проверка").info("метка живости")

    captured = capsys.readouterr()
    assert "метка живости" in captured.err
    assert captured.out == ""


def test_setup_logging_takes_over_a_handler_left_by_a_library(
    logging_restored, monkeypatch, capsys
):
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


def test_api_command_sets_up_logging_before_starting_the_server(
    migrated, logging_restored, monkeypatch
):
    """Команда api настраивает журнал сама, а не надеется на uvicorn.

    DEBUG, а не WARNING: WARNING - это и есть уровень корневого логгера по
    умолчанию, и на нём тест прошёл бы, даже если настройки не случилось.
    """
    monkeypatch.setattr(settings, "log_level", "DEBUG")

    _uvicorn_call(monkeypatch, ["api"])

    assert logging.getLogger().level == logging.DEBUG


def test_api_command_hands_uvicorn_a_config_that_keeps_one_stream(
    migrated, logging_restored, monkeypatch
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
    migrated, logging_restored, monkeypatch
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
