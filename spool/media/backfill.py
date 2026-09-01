"""Наверстывание очереди вложений по уже сохранённым сообщениям.

Зачем: пока SPOOL_MEDIA_ENABLED=false, коллектор записи в media_files не
заводит вовсе, а после включения сам к старым сообщениям не возвращается -
поллинг идёт вперёд по offset и назад не смотрит. Без этой команды всё, что
пришло за время выключенной выкачки, не скачалось бы уже никогда, хотя данных
для постановки в очередь хватает: описание вложения с file_id и
file_unique_id лежит в messages.media. Сюда же попадают сообщения, принятые
до появления самой подсистемы медиа.

Идемпотентность держится не на счётчиках, а на схеме: заводится запись через
ту же repository.enqueue_media, что и при обычном приёме, с тем же дедупом по
(source, file_unique_id) и тем же правилом «заводить или нет». Уже
обработанные сообщения второй раз не читаются - у них проставлен
media_file_id, и выборка их не возвращает.
"""

import logging

import aiosqlite

from spool import repository
from spool.config import settings
from spool.db import transaction

log = logging.getLogger(__name__)

#: Сколько сообщений разбирать за одну транзакцию. Пачками, а не одним
#: проходом: писатель в SQLite один на всю базу, и длинная транзакция на
#: большом архиве остановила бы коллектор, API и outbox на всё время работы.
BATCH_SIZE = 500


class MediaDisabledError(RuntimeError):
    """Наверстывать нечего: выкачка вложений выключена настройкой."""


async def backfill(
    conn: aiosqlite.Connection, batch_size: int = BATCH_SIZE
) -> tuple[int, int]:
    """Ставит в очередь вложения сообщений, для которых записи ещё нет.

    Возвращает (заведено записей, просмотрено сообщений). Заведено может быть
    меньше просмотренного, и это норма: у location и contact скачивать нечего,
    а несколько сообщений с одной и той же пересланной картинкой дают одну
    запись.

    При выключенной выкачке отказывается работать: сама постановка в очередь
    при SPOOL_MEDIA_ENABLED=false ничего не заводит, так что молчаливый проход
    отчитался бы нулём заведённых записей на полном архиве вложений - ровно та
    же незаметная потеря, ради которой команда и написана.
    """
    if not settings.media_enabled:
        raise MediaDisabledError(
            "Выкачка вложений выключена (SPOOL_MEDIA_ENABLED=false): очередь наверстывать "
            "бессмысленно, записи всё равно не заведутся. Включите выкачку и повторите."
        )

    enqueued = 0
    scanned = 0
    after_id = 0
    while True:
        # Транзакция на пачку: выборка и постановка идут в одной, иначе между
        # ними коллектор успел бы завести запись сам, и мы бы наткнулись на
        # уже занятый media_file_id.
        async with transaction(conn):
            rows = await repository.messages_missing_media_file(conn, after_id, batch_size)
            for row in rows:
                media_file_id = await repository.enqueue_media(
                    conn, row["source"], row["id"], row["media"]
                )
                if media_file_id is not None:
                    enqueued += 1
            scanned += len(rows)
            if rows:
                after_id = rows[-1]["id"]

        if len(rows) < batch_size:
            log.info(
                "Наверстывание закончено: заведено записей %s, просмотрено сообщений %s",
                enqueued,
                scanned,
            )
            return enqueued, scanned
