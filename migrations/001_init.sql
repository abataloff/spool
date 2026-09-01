-- Время везде хранится как TEXT в UTC формата 'YYYY-MM-DD HH:MM:SS[.ffffff]':
-- такой формат сортируется лексикографически и понимается функциями datetime().
-- JSON-поля хранятся как TEXT.

-- Подключённый источник: бот (Bot API) или пользовательская сессия (MTProto).
-- Курсор чтения источника (для Bot API - offset getUpdates) живёт в cursor_state.
CREATE TABLE accounts (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    source       TEXT    NOT NULL,           -- telegram_bot | telegram_user | ...
    label        TEXT    NOT NULL,           -- человекочитаемая метка из конфига
    external_id  TEXT,                       -- id бота/пользователя в источнике
    username     TEXT,
    cursor_state TEXT    NOT NULL DEFAULT '{}',
    enabled      INTEGER NOT NULL DEFAULT 1,
    created_at   TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    UNIQUE (source, label)
);

CREATE TABLE people (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    source           TEXT    NOT NULL,
    external_user_id TEXT    NOT NULL,
    username         TEXT,
    first_name       TEXT,
    last_name        TEXT,
    is_bot           INTEGER NOT NULL DEFAULT 0,
    updated_at       TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    UNIQUE (source, external_user_id)
);

CREATE TABLE chats (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id       INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    source           TEXT    NOT NULL,
    external_chat_id TEXT    NOT NULL,
    type             TEXT    NOT NULL,       -- private | group | supergroup | channel
    title            TEXT,
    username         TEXT,
    last_message_at  TEXT,
    created_at       TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    UNIQUE (account_id, external_chat_id)
);

CREATE INDEX chats_last_message_at_idx ON chats (last_message_at DESC);

-- Сырой апдейт как пришёл от источника. Единственный источник правды:
-- нормализованные таблицы всегда можно перестроить отсюда.
CREATE TABLE raw_updates (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id         INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    external_update_id INTEGER NOT NULL,
    payload            TEXT    NOT NULL,
    received_at        TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    UNIQUE (account_id, external_update_id)  -- дедуп при at-least-once доставке
);

CREATE TABLE messages (
    id                   INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id              INTEGER NOT NULL REFERENCES chats(id) ON DELETE CASCADE,
    account_id           INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    external_message_id  INTEGER NOT NULL,
    raw_update_id        INTEGER REFERENCES raw_updates(id) ON DELETE SET NULL,
    direction            TEXT    NOT NULL CHECK (direction IN ('in', 'out')),
    sender_id            INTEGER REFERENCES people(id) ON DELETE SET NULL,
    text                 TEXT,
    reply_to_external_id INTEGER,
    entities             TEXT,
    media                TEXT,
    sent_at              TEXT    NOT NULL,   -- время из источника
    edited_at            TEXT,
    created_at           TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    UNIQUE (chat_id, external_message_id)
);

CREATE INDEX messages_chat_id_id_idx ON messages (chat_id, id DESC);
CREATE INDEX messages_sent_at_idx ON messages (sent_at DESC);

-- Полнотекстовый поиск по архиву. external content: индекс не дублирует текст,
-- а ссылается на messages по rowid, синхронизация - триггерами ниже.
-- remove_diacritics 2 корректно работает с кириллицей.
CREATE VIRTUAL TABLE messages_fts USING fts5(
    text,
    content='messages',
    content_rowid='id',
    tokenize="unicode61 remove_diacritics 2"
);

CREATE TRIGGER messages_fts_ai AFTER INSERT ON messages BEGIN
    INSERT INTO messages_fts(rowid, text) VALUES (new.id, new.text);
END;

CREATE TRIGGER messages_fts_ad AFTER DELETE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, text) VALUES ('delete', old.id, old.text);
END;

CREATE TRIGGER messages_fts_au AFTER UPDATE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, text) VALUES ('delete', old.id, old.text);
    INSERT INTO messages_fts(rowid, text) VALUES (new.id, new.text);
END;

-- Позиция чтения отдельно на каждого потребителя: Claude, автоворкер, дайджест
-- и т.д. читают независимо и не «съедают» непрочитанное друг у друга.
CREATE TABLE cursors (
    consumer             TEXT    NOT NULL,
    chat_id              INTEGER NOT NULL REFERENCES chats(id) ON DELETE CASCADE,
    last_seen_message_id INTEGER NOT NULL DEFAULT 0,
    updated_at           TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    PRIMARY KEY (consumer, chat_id)
);

-- Исходящие идут только отсюда: один рейт-лимит на всех, ретраи и запись
-- отправленного в ту же историю, что и входящее.
-- Статус sending - взятое воркером в работу; в SQLite нет SKIP LOCKED,
-- поэтому запись «арендуется» атомарным UPDATE со сменой статуса.
CREATE TABLE outbox (
    id                   INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id              INTEGER NOT NULL REFERENCES chats(id) ON DELETE CASCADE,
    text                 TEXT    NOT NULL,
    reply_to_external_id INTEGER,
    idempotency_key      TEXT    NOT NULL UNIQUE,
    status               TEXT    NOT NULL DEFAULT 'pending'
                                 CHECK (status IN ('pending', 'sending', 'sent', 'failed')),
    attempts             INTEGER NOT NULL DEFAULT 0,
    last_error           TEXT,
    external_message_id  INTEGER,
    next_attempt_at      TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    created_at           TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    sent_at              TEXT
);

CREATE INDEX outbox_pending_idx ON outbox (status, next_attempt_at);
