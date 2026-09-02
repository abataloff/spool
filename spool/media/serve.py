"""Отдача скачанного вложения: общая часть REST и веб-панели.

Один код на оба входа не ради экономии строк, а потому что здесь живут две
защиты, которые обязаны быть одинаковыми: проверка, что путь из БД не увёл за
каталог медиа, и белый список типов. Разъехавшиеся копии - это дыра в том
входе, который забыли поправить.
"""

import logging
from pathlib import Path

from spool.config import settings
from spool.db import connect

logger = logging.getLogger(__name__)

# Типы, которые разрешено повторить в Content-Type как есть. Принцип белого
# списка, а не чёрного: mime_type записи пришёл вместе с файлом от постороннего
# человека, проверить его нечем, а перечислить все опасные типы невозможно -
# поэтому знакомые пассивные форматы (картинка, звук, видео, pdf, простой
# текст) отдаём под своим типом, а всё незнакомое - потоком байт.
# Сюда сознательно не входят text/html и image/svg+xml: браузер исполняет их
# скрипты в origin сервиса. SVG выглядит обычной картинкой, но это XML со
# скриптами внутри, и его любят использовать ровно для такой подмены - не
# добавляйте его к остальным image/*.
#
# На этом же списке стоит Content-Security-Policy панели (ADMIN_CSP в
# spool/admin/routes.py). Там script-src 'self', а /admin/media/N/file - это
# свой origin, так что политика такой <script src> пропускает; не выполняется
# он только потому, что незнакомый тип вырождается здесь в
# application/octet-stream, а X-Content-Type-Options: nosniff запрещает
# браузеру догадываться. Добавить сюда text/javascript или image/svg+xml -
# значит молча отменить защиту панели, а не расширить список форматов.
SAFE_MEDIA_TYPES = frozenset(
    {
        "image/jpeg",
        "image/png",
        "image/gif",
        "image/webp",
        "audio/mpeg",
        "audio/ogg",
        "audio/mp4",
        "audio/wav",
        "video/mp4",
        "video/webm",
        "video/quicktime",
        "application/pdf",
        "text/plain",
    }
)


class MediaUnavailableError(Exception):
    """Файл отдать нельзя. Код и текст готовы к передаче наверх как есть."""

    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


def safe_media_type(mime_type: str | None) -> str:
    """Тип для Content-Type: свой - только из белого списка, иначе поток байт."""
    mime = (mime_type or "").split(";")[0].strip().lower()
    return mime if mime in SAFE_MEDIA_TYPES else "application/octet-stream"


async def resolve_media_file(media_id: int) -> tuple[Path, str]:
    """Путь к файлу вложения и безопасный Content-Type.

    Поднимает MediaUnavailableError с готовым кодом ответа, если записи нет,
    файл ещё не скачан, путь выводит за каталог медиа или файла нет на диске.
    """
    async with connect() as conn:
        cursor = await conn.execute(
            "SELECT status, local_path, mime_type FROM media_files WHERE id = ?",
            (media_id,),
        )
        row = await cursor.fetchone()
    if row is None:
        raise MediaUnavailableError(404, f"Нет записи медиа с id {media_id}")

    status, local_path, mime_type = row["status"], row["local_path"], row["mime_type"]
    if status != "done" or not local_path:
        # 409, а не 404: запись существует, но её состояние не позволяет отдать
        # файл. 404 заставил бы клиента думать, что id неверный, хотя pending
        # или failed - временные состояния, а skipped - осознанное решение.
        raise MediaUnavailableError(
            409,
            f"Файл не скачан: статус записи {media_id} - {status!r}, отдать можно только done",
        )

    # Путь в БД относительный; склеиваем с каталогом медиа и проверяем уже
    # разрешённый результат, а не строку: даже если в БД когда-нибудь попадёт
    # `../../etc/passwd` или симлинк наружу, отдача не должна превращаться в
    # произвольное чтение файлов машины.
    media_root = settings.media_root
    file_path = (media_root / local_path).resolve()
    if not file_path.is_relative_to(media_root):
        logger.error(
            "Путь записи media_files id=%s выходит за каталог медиа: %r", media_id, local_path
        )
        raise MediaUnavailableError(404, f"Файл записи {media_id} недоступен: некорректный путь")
    if not file_path.is_file():
        # Запись есть, а файла нет - удалили руками или каталог не тот. Отдаём
        # внятную ошибку вместо трейсбека от FileResponse.
        raise MediaUnavailableError(
            404,
            f"Файл записи {media_id} отсутствует на диске "
            "(скачан, но удалён или каталог медиа не тот)",
        )
    return file_path, safe_media_type(mime_type)
