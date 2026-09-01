FROM python:3.12-slim

# Версия пакета. Проставляется workflow'ом из git-тега (например 0.1.0).
# hatch-vcs берёт версию из git, но .git в контекст сборки не попадает
# (исключён в .dockerignore), поэтому подсказываем версию явно.
ARG VERSION=0.0.0
ENV SETUPTOOLS_SCM_PRETEND_VERSION=$VERSION

LABEL org.opencontainers.image.source="https://github.com/abataloff/spool" \
      org.opencontainers.image.description="Коллектор Telegram-апдейтов с хранением в SQLite, REST и MCP" \
      org.opencontainers.image.version=$VERSION

WORKDIR /app

COPY pyproject.toml README.md ./
# Миграции лежат внутри пакета (spool/migrations) и ставятся вместе с ним -
# отдельная копия в /app не нужна и только развела бы два источника правды.
COPY spool ./spool

RUN pip install --no-cache-dir .

# Каталог под файл SQLite; в compose сюда монтируется ./data с хоста.
RUN mkdir -p /app/data

ENTRYPOINT ["spool"]
CMD ["collect"]
