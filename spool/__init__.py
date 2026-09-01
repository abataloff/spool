"""spool - коллектор Telegram-апдейтов."""

from importlib.metadata import PackageNotFoundError, version

try:
    # Единственный источник правды для версии - git-тег: его подхватывает
    # hatch-vcs при сборке и записывает в метаданные пакета. Поэтому читаем
    # версию оттуда, а не держим отдельный литерал, который надо синхронизировать.
    __version__ = version("spool")
except PackageNotFoundError:
    # Запуск из исходников без установки: метаданных нет, но импорт ронять нельзя.
    __version__ = "0.0.0+unknown"
