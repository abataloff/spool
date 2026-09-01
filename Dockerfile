FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml README.md ./
COPY spool ./spool
COPY migrations ./migrations

RUN pip install --no-cache-dir .

# Каталог под файл SQLite; в compose сюда монтируется ./data с хоста.
RUN mkdir -p /app/data

ENTRYPOINT ["spool"]
CMD ["collect"]
