"""Раннер коллектора: связывает источник с хранилищем.

Контракт надёжности - at-least-once. Апдейт сначала коммитится в БД одной
транзакцией, и только потом двигается курсор. Падение между этими шагами
приведёт к повторной обработке апдейта, а не к его потере; дубль отсекается
уникальным индексом на raw_updates.
"""

import asyncio
import logging

from spool import repository
from spool.config import settings
from spool.db import connect, transaction
from spool.migrate import ensure_schema
from spool.sources.base import Source
from spool.sources.telegram import TelegramBotSource
from spool.sources.telegram.client import TelegramError

log = logging.getLogger(__name__)

RECONNECT_DELAY = 5
# Потолок backoff: чаще долбиться в стабильно падающий источник смысла нет,
# а реже - слишком долго не замечать, что причина сбоя устранена.
MAX_RECONNECT_DELAY = 300
# Продержался дольше - значит сбой новый, а не продолжение прежней серии:
# паузу перезапуска можно сбросить к начальной.
STABLE_RUN_SECONDS = 60
# Период фоновой отметки живости в accounts.last_poll_at. Модульная константа,
# а не литерал в коде: тесты подменяют её, чтобы не ждать настоящие полминуты.
HEARTBEAT_INTERVAL = 30


class SchemaNotMigratedError(Exception):
    """В базе нет схемы. Без `spool migrate` не исправится, перезапуск бессмыслен."""


async def _heartbeat(label: str, account_id: int) -> None:
    """Фоновая отметка живости источника раз в HEARTBEAT_INTERVAL секунд.

    Соединение своё, а не из run_source: основной цикл берёт BEGIN IMMEDIATE
    на каждый апдейт, и запись из второй корутины в то же соединение попала бы
    внутрь чужой транзакции. error=None в отметке не случайность: успешный
    виток обнуляет last_error, иначе однажды упавший и восстановившийся
    источник навсегда значился бы в панели «остановленным».
    """
    async with connect() as conn:
        while True:
            await asyncio.sleep(HEARTBEAT_INTERVAL)
            try:
                await repository.mark_account_polled(conn, account_id)
            except Exception:
                # Разовый сбой записи (база занята, диск моргнул) не повод
                # хоронить биение до перезапуска источника. CancelledError
                # сюда не попадает: задача обязана останавливаться по cancel()
                # из run_source, а не крутиться вечно.
                log.warning("[%s] Не удалось отметить живость источника", label, exc_info=True)


async def _record_source_error(source: Source, error: str) -> None:
    """Пишет причину сбоя источника в accounts.last_error для панели.

    Соединение run_source к этому моменту уже закрыто, поэтому берём своё
    короткое. account_id добываем повторным upsert_account по (name, label):
    он идемпотентен и работает даже когда сбой случился раньше, чем run_source
    узнал account_id (например, в identify()), - это проще и надёжнее, чем
    протаскивать id из run_source через атрибут или возврат. Недоступность
    базы не должна мешать перезапуску источника: пишем в лог и продолжаем.
    """
    try:
        async with connect() as conn:
            account = await repository.upsert_account(conn, source.name, source.label)
            await repository.record_account_error(conn, account["id"], error)
    except Exception:
        log.warning(
            "[%s] Не удалось записать причину сбоя в базу", source.label, exc_info=True
        )


async def run_source(source: Source) -> None:
    identity = await source.identify()

    # Соединение живёт весь цикл поллинга, а транзакция берётся коротко на
    # каждый апдейт. Открывать соединение заново на апдейт незачем, но и
    # держать транзакцию между апдейтами нельзя: писатель в SQLite один на всю
    # базу, и открытая транзакция заблокировала бы её на всё ожидание long
    # polling - до poll_timeout секунд простоя для API, MCP и outbox-воркера.
    async with connect() as conn:
        # Проверяем схему до первых запросов, иначе упадём на невнятном
        # `no such table` - в том числе на базе с недокаченными миграциями, где
        # часть таблиц на месте. ensure_schema кидает голый RuntimeError,
        # поэтому заворачиваем его в свой тип прямо у места вызова: так
        # run_source_forever не придётся ловить все RuntimeError подряд.
        try:
            await ensure_schema(conn)
        except RuntimeError as exc:
            raise SchemaNotMigratedError(str(exc)) from exc

        async with transaction(conn):
            account = await repository.upsert_account(
                conn, source.name, source.label, identity.get("external_id"),
                identity.get("username"),
            )
            account_id = account["id"]
            cursor_state = await repository.get_cursor_state(conn, account_id)
            # Первая отметка живости - здесь, а не в фоновой задаче: той ещё
            # нужно дождаться планировщика, и только что запущенный источник
            # до HEARTBEAT_INTERVAL секунд выглядел бы «не отмечавшимся».
            # Заодно после рестарта сразу обнуляется last_error.
            await repository.mark_account_polled(conn, account_id)

        # Отметка живости - отдельная задача, а не строчка в цикле по
        # апдейтам: long polling в тихом чате не приносит апдейтов часами,
        # тело цикла всё это время не выполняется, и остановившийся коллектор
        # выглядел бы точно так же, как работающий. Биение обязано идти
        # независимо от того, принёс ли виток апдейты.
        heartbeat = asyncio.create_task(_heartbeat(source.label, account_id))
        try:
            log.info(
                "[%s] Коллектор запущен, аккаунт #%s, курсор %s",
                source.label, account_id, cursor_state or "с нуля",
            )

            async for update in source.poll(cursor_state):
                async with transaction(conn):
                    stored = await repository.store_update(conn, account_id, source.name, update)
                    cursor_state = source.advance_cursor(cursor_state, update)
                    await repository.set_cursor_state(conn, account_id, cursor_state)

                if stored:
                    # Реакции считаются отдельной цифрой, а не растворяются в
                    # «сообщений: 0»: апдейт реакций сообщений не приносит, и
                    # по журналу иначе не отличить «реакции идут и пишутся» от
                    # «Telegram их не шлёт» - а лечится это по-разному.
                    log.info(
                        "[%s] Апдейт %s сохранён, сообщений: %s, реакций: %s",
                        source.label, update.external_update_id,
                        len(update.messages), len(update.reactions),
                    )
                else:
                    log.debug(
                        "[%s] Апдейт %s уже был, пропуск", source.label, update.external_update_id
                    )
        finally:
            # Биение живёт ровно столько, сколько поллинг: переживи оно
            # run_source, упавший источник продолжал бы отмечаться живым.
            heartbeat.cancel()
            try:
                await heartbeat
            except asyncio.CancelledError:
                # Отмену глотаем только свою. Если отменяли нас самих (cancel
                # пришёл снаружи, пока мы ждали биение), проглоченная отмена
                # означала бы, что процесс не может остановиться.
                if asyncio.current_task().cancelling():
                    raise
            except Exception:
                # Биение упало само (например, connect не смог открыть базу).
                # Молчать нельзя, но и подменять причину выхода из run_source
                # тоже: наружу должно уйти исходное исключение - иначе 401
                # превратился бы в «database is locked», источник ушёл бы в
                # вечный перезапуск, а панель показала бы ложный диагноз.
                log.warning(
                    "[%s] Задача отметки живости завершилась с ошибкой",
                    source.label, exc_info=True,
                )


async def run_source_forever(source: Source) -> None:
    """Перезапускает поллинг после сбоя: простой коллектора = потеря апдейтов.

    Пауза между перезапусками растёт экспоненциально до потолка, чтобы
    повторяющаяся ошибка не засыпала лог. Неисправимое не перезапускаем:
    отсутствие схемы уходит наверх и роняет весь процесс, а 401 останавливает
    только этот источник - остальные продолжают работать.
    """
    loop = asyncio.get_running_loop()
    delay = RECONNECT_DELAY
    while True:
        started = loop.time()
        try:
            await run_source(source)
        except asyncio.CancelledError:
            raise
        except SchemaNotMigratedError:
            # Перезапуск не накатит миграции: отдаём наверх, run_all остановит
            # процесс с одной внятной ошибкой вместо потока трейсбеков.
            raise
        except Exception as exc:
            if isinstance(exc, TelegramError) and exc.code == 401:
                log.error(
                    "[%s] Telegram ответил 401 Unauthorized: токен неверен или отозван, "
                    "перезапуск это не починит. Источник остановлен - поправьте токен "
                    "в SPOOL_TELEGRAM_BOT_TOKENS и перезапустите коллектор.",
                    source.label,
                )
                # Панель должна показывать не просто «остановлен», а почему:
                # без причины «остановлен навсегда» выглядит как баг коллектора.
                await _record_source_error(source, str(exc))
                return
            if loop.time() - started >= STABLE_RUN_SECONDS:
                delay = RECONNECT_DELAY
            if isinstance(exc, TelegramError) and exc.code == 409:
                # Причину и способ починки 409 уже подробно объяснил источник -
                # не дублируем и не добавляем трейсбек, только называем паузу.
                log.error("[%s] Перезапуск через %s с", source.label, delay)
            else:
                log.exception(
                    "[%s] Коллектор упал, перезапуск через %s с", source.label, delay
                )
            # Пока источник ждёт перезапуска, биения нет, и панель показала бы
            # «не отмечался» без объяснений - записываем причину паузы. После
            # удачного перезапуска её сотрёт первая же отметка живости.
            await _record_source_error(source, str(exc))
            await asyncio.sleep(delay)
            delay = min(delay * 2, MAX_RECONNECT_DELAY)


def build_sources() -> list[Source]:
    return [
        TelegramBotSource(bot.label, bot.token, poll_timeout=settings.poll_timeout)
        for bot in settings.bots
    ]


async def run_all() -> None:
    sources = build_sources()
    if not sources:
        raise SystemExit("Не настроен ни один источник: заполни SPOOL_TELEGRAM_BOT_TOKENS")

    # Счётчик живых источников: run_source_forever возвращается штатно только
    # когда источник остановлен навсегда (401). Пока живые есть, смерть одного
    # не должна ронять остальные, но обязана быть заметной в логе - иначе
    # апдейты по нему теряются молча. Когда не осталось никого, процесс обязан
    # выйти с ненулевым кодом: exit 0 оркестратор (Docker с restart:
    # unless-stopped) принял бы за штатное завершение и перезапустил без
    # какого-либо признака ошибки.
    alive = len(sources)

    async def supervise(source: Source) -> None:
        nonlocal alive
        await run_source_forever(source)
        alive -= 1
        log.error(
            "[%s] Источник остановлен навсегда, апдейты по нему больше не собираются. "
            "Живых источников: %s из %s.",
            source.label, alive, len(sources),
        )

    try:
        # gather без return_exceptions: штатный возврат одного источника (401)
        # не трогает остальные, а первое исключение завершает процесс.
        await asyncio.gather(*(supervise(s) for s in sources))
    except SchemaNotMigratedError as exc:
        # Ошибка общая для всех источников и на лету не лечится: выходим с
        # коротким текстом, оркестратор перезапустит уже после `spool migrate`.
        raise SystemExit(str(exc)) from exc
    finally:
        for source in sources:
            await source.close()

    # Сюда попадаем, только когда завершились все источники, то есть живых не
    # осталось. SystemExit поднимаем здесь, а не внутри supervise: BaseException
    # из задачи gather всплывает через обработчик событийного цикла, а не через
    # await, и до вызывающего доходит непредсказуемо.
    log.error("Все источники остановлены, собирать апдейты больше некому")
    raise SystemExit(1)
