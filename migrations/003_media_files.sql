-- Выкачка вложений.
--
-- Зачем: в messages.media лежит только описание вложения с file_id, а он не
-- вечен. Через год текст в архиве останется, а картинки по нему уже не достать -
-- для долговременного архива этого мало.
--
-- Дедуп идёт по file_unique_id: он стабилен для одного и того же файла, тогда
-- как file_id различается между ботами и меняется со временем. Пересланная сто
-- раз картинка скачивается один раз.
CREATE TABLE media_files (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    source          TEXT    NOT NULL,
    file_unique_id  TEXT    NOT NULL,
    file_id         TEXT    NOT NULL,   -- последний известный, им и качаем
    type            TEXT    NOT NULL,   -- photo | video | document | voice | ...
    mime_type       TEXT,
    file_size       INTEGER,            -- из апдейта, после скачивания - фактический
    local_path      TEXT,               -- путь относительно каталога медиа
    status          TEXT    NOT NULL DEFAULT 'pending'
                            CHECK (status IN ('pending', 'downloading', 'done',
                                              'failed', 'skipped')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT,
    next_attempt_at TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    downloaded_at   TEXT,
    created_at      TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    UNIQUE (source, file_unique_id)
);

-- Очередь загрузки читается по статусу и времени следующей попытки - тот же
-- приём аренды, что и в outbox: в SQLite нет SKIP LOCKED.
CREATE INDEX media_files_pending_idx ON media_files (status, next_attempt_at);

-- Связь сообщения с файлом: many-to-one, потому что одно вложение может
-- встретиться в нескольких сообщениях (пересылка, повторная отправка).
ALTER TABLE messages ADD COLUMN media_file_id INTEGER REFERENCES media_files(id);

CREATE INDEX messages_media_file_id_idx ON messages (media_file_id)
    WHERE media_file_id IS NOT NULL;
