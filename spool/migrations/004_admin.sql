-- Веб-панель: сессии входа и признак живости коллектора.

-- Сессии админки. Браузер не умеет слать X-Spool-Token, поэтому у панели свой
-- вход: пароль обменивается на сессию, её идентификатор лежит в cookie.
-- В базе хранится только хеш: утёкший дамп не должен давать вход в панель.
CREATE TABLE admin_sessions (
    token_hash   TEXT    PRIMARY KEY,          -- sha256 от значения cookie
    csrf_token   TEXT    NOT NULL,             -- своё поле у каждой сессии
    created_at   TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    expires_at   TEXT    NOT NULL,
    last_seen_at TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    user_agent   TEXT,
    remote_addr  TEXT
);

-- Выборка живых сессий и уборка протухших идут по сроку.
CREATE INDEX idx_admin_sessions_expires ON admin_sessions (expires_at);

-- Отметка живости источника. По последнему сообщению судить нельзя: в тихом
-- чате апдейтов нет часами, и остановившийся коллектор выглядел бы так же, как
-- работающий. Поэтому коллектор отмечается сам на каждом витке поллинга,
-- независимо от того, принёс ли виток что-нибудь.
ALTER TABLE accounts ADD COLUMN last_poll_at TEXT;

-- Причина остановки, если источник встал (401, отозванный токен и т.п.):
-- в панели видно, почему бот молчит, без чтения логов контейнера.
ALTER TABLE accounts ADD COLUMN last_error TEXT;
