-- Реакции на сообщения и посты каналов (#46).
--
-- Ключ хранения - пара (external_chat_id, external_message_id), а не ссылка на
-- messages.id. Реакция приходит и на сообщение, которого в архиве нет: пост
-- опубликован до появления spool, или апдейт с самим сообщением не дошёл.
-- Внешний ключ на messages такие реакции выбрасывал бы ровно там, где они
-- нужнее всего - на старых постах с накопленным рейтингом. По той же причине
-- нет и ссылки на chats: чат заводится первым увиденным сообщением, а реакция
-- может прийти раньше него.
--
-- Колонки account_id тоже нет: счётчики реакций - свойство самого сообщения в
-- Telegram, а не бота, который их увидел. Два бота-администратора одного
-- канала получают один и тот же снимок, и писаться он обязан в одну строку, а
-- не в две, иначе выдача наружу зависела бы от того, чей апдейт спросили.

-- Снимок раскладки по сообщению: что пришло в message_reaction_count.
-- Апдейт приносит ПОЛНОЕ текущее состояние, а не дельту, поэтому строка одна
-- на сообщение и перезаписывается целиком - так снятая читателем реакция
-- исчезает из раскладки сама.
--
-- reaction_date - время апдейта из Telegram (а не момент записи). Именно по
-- нему отбивается апдейт, приехавший с опозданием: апдейты группируются и
-- доставляются с задержкой, переживают рестарт коллектора и приходят не строго
-- по порядку, а снимок со старым date, положенный поверх свежего, молча
-- откатил бы счётчики назад.
CREATE TABLE message_reaction_counts (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    source              TEXT    NOT NULL,
    external_chat_id    TEXT    NOT NULL,
    external_message_id INTEGER NOT NULL,
    reactions           TEXT    NOT NULL,   -- JSON [{type, emoji?, custom_emoji_id?, total_count}]
    total_count         INTEGER NOT NULL,   -- сумма по всем эмодзи, для сортировок
    reaction_date       TEXT    NOT NULL,   -- date апдейта, UTC
    updated_at          TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    created_at          TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    UNIQUE (source, external_chat_id, external_message_id)
);

-- Чтение идёт по паре (чат, сообщение) без источника, поэтому отдельный индекс:
-- в UNIQUE выше source стоит первым, и как префикс для такого запроса он не
-- годится.
CREATE INDEX message_reaction_counts_message_idx
    ON message_reaction_counts (external_chat_id, external_message_id);

-- Поимённые реакции: что пришло в message_reaction. Приходит там, где реакции
-- не анонимны (группы и супергруппы); в каналах их не бывает вообще.
-- Апдейт тоже приносит полное состояние одного читателя (new_reaction), так
-- что строка одна на (сообщение, автор) и перезаписывается целиком: снятая
-- реакция превращается в пустой список, а не остаётся висеть.
--
-- actor_key - "user:<id>" или "chat:<id>" (реакция от имени канала).
CREATE TABLE message_reaction_actors (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    source              TEXT    NOT NULL,
    external_chat_id    TEXT    NOT NULL,
    external_message_id INTEGER NOT NULL,
    actor_key           TEXT    NOT NULL,
    reactions           TEXT    NOT NULL,   -- JSON [{type, emoji?, custom_emoji_id?}]
    reaction_date       TEXT    NOT NULL,   -- date апдейта, UTC
    updated_at          TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    created_at          TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now')),
    UNIQUE (source, external_chat_id, external_message_id, actor_key)
);

CREATE INDEX message_reaction_actors_message_idx
    ON message_reaction_actors (external_chat_id, external_message_id);
