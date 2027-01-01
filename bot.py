import asyncio
import os
import json
import hashlib
import hmac
import secrets
import time as time_module
from urllib.parse import parse_qsl
from aiohttp import web
from aiogram import Bot, Dispatcher, types, F
from aiogram.filters import CommandStart, Command
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from aiogram.types import (
    InlineKeyboardMarkup, InlineKeyboardButton,
    WebAppInfo, LabeledPrice, PreCheckoutQuery
)
from aiogram.exceptions import TelegramMigrateToChat, TelegramRetryAfter

# ── Счётчик трафика Firebase (/traffic) ─────────────────────────────────────────
# Firebase берёт деньги за каждый скачанный ГБ. Чтобы видеть, ЧТО именно качает бот,
# каждую aiohttp-сессию оборачиваем трассировкой и копим байты ответов по пути запроса
# (id игроков/кланов заменяем на {pid}/{id}). Только в памяти процесса, с момента запуска.
import re as _re_traffic
import aiohttp as _aiohttp_traffic

_TRAFFIC = {}  # нормализованный путь -> [запросов, байт]
_TRAFFIC_SINCE = time_module.time()


def _traffic_key(url):
    parts = []
    for seg in url.path.strip('/').split('/'):
        seg = seg[:-5] if seg.endswith('.json') else seg
        if _re_traffic.match(r'^tg_\d+$', seg):
            seg = '{pid}'
        elif _re_traffic.match(r'^-[\w-]{10,}$', seg) or _re_traffic.match(r'^\d{4,}$', seg):
            seg = '{id}'
        parts.append(seg)
    key = '/' + '/'.join(parts)
    if 'shallow=true' in (url.query_string or ''):
        key += ' (shallow)'
    return key


async def _traffic_on_chunk(session, ctx, params):
    if 'firebaseio.com' not in (params.url.host or ''):
        return
    key = _traffic_key(params.url)
    _TRAFFIC.setdefault(key, [0, 0])[1] += len(params.chunk)


async def _traffic_on_request_end(session, ctx, params):
    if 'firebaseio.com' in (params.url.host or '') and params.method == 'GET':
        _TRAFFIC.setdefault(_traffic_key(params.url), [0, 0])[0] += 1


_TRAFFIC_TRACE = _aiohttp_traffic.TraceConfig()
_TRAFFIC_TRACE.on_response_chunk_received.append(_traffic_on_chunk)
_TRAFFIC_TRACE.on_request_end.append(_traffic_on_request_end)
_OrigClientSession = _aiohttp_traffic.ClientSession


def _counting_client_session(*args, **kwargs):
    kwargs['trace_configs'] = list(kwargs.get('trace_configs') or []) + [_TRAFFIC_TRACE]
    return _OrigClientSession(*args, **kwargs)


# Код бота везде делает `import aiohttp; aiohttp.ClientSession()` — подменяем атрибут модуля.
# aiogram импортирован выше и держит свою ссылку на оригинал — трафик Telegram не считаем.
_aiohttp_traffic.ClientSession = _counting_client_session

BOT_TOKEN = os.getenv("BOT_TOKEN", "ВСТАВЬ_ТОКЕН")
GAME_URL  = os.getenv("GAME_URL",  "https://ВАШ_НИК.github.io/fish-farm/")
ADMIN_ID  = int(os.getenv("ADMIN_ID", "0"))
PORT      = int(os.getenv("PORT", "8080"))
PARTNER_API_KEY = os.getenv("PARTNER_API_KEY", "")  # секретный ключ для проверки заданий кросс-промо-партнёров
PUBLIC_URL = os.getenv("PUBLIC_URL", "").rstrip("/")  # публичный URL сервиса в Railway, для webhook
GETGEMS_COLLECTION = os.getenv("GETGEMS_COLLECTION", "")  # адрес коллекции NFT-значков (mainnet, с API-ключом)
GETGEMS_API_KEY = os.getenv("GETGEMS_API_KEY", "")        # authorization для Getgems minting API (16.11)
WEBHOOK_PATH = "/webhook"
WEBHOOK_SECRET = secrets.token_hex(16)  # генерируется заново при каждом старте — это ок, т.к. используется вместе с set_webhook в этом же запуске
FIREBASE_DB_SECRET = os.getenv("FIREBASE_DB_SECRET", "")
# Добавляется ко всем запросам бота к Firebase — даёт админский доступ в обход правил безопасности,
# которые теперь можно спокойно ужесточать для обычных клиентов (игры в браузере), не боясь сломать бота.
FB_AUTH = ("?auth=" + FIREBASE_DB_SECRET) if FIREBASE_DB_SECRET else ""

CLAN_NAME_MIN = 2
CLAN_NAME_MAX = 20


def t(user, ru, en):
    """Возвращает нужный вариант текста по language_code игрока (не влияет на админские команды)."""
    lang = getattr(user, 'language_code', None)
    return ru if lang == 'ru' else en


async def _cache_player_lang(session, base, pid, telegram_language_code):
    """
    Сохраняет упрощённый язык игрока ('ru' или 'en') в saves/{pid}/langCode — вызывается
    там, где сервер и так получил свежий language_code от Telegram (сейчас — /clan_status,
    он опрашивается фронтом каждые 60 секунд у КАЖДОГО игрока,
    поэтому язык кэшируется практически для всех активных игроков). Нужно это для пушей
    «третьим лицам» (см. _player_lang) — в момент такой рассылки нет живого Telegram-апдейта
    ОТ получателя, поэтому t() тут не применить, а language_code Telegram присылает только
    вместе с апдейтом от самого пользователя, не отдаёт по запросу. Best-effort — падение
    записи не должно ронять основной запрос, вызывающий код оборачивает в try/except.
    """
    lang = 'ru' if telegram_language_code == 'ru' else 'en'
    # PATCH на РОДИТЕЛЬСКИЙ узел с объектом {langCode: ...} — как и все остальные PATCH
    # в этом файле (см. {'clanId': ...} и т.п.). PATCH прямо на лист (saves/{pid}/langCode.json)
    # с голым скаляром в теле Firebase REST не гарантированно поддерживает как "update
    # children" — вероятный молчаливый баг: не кидает исключение (try/except у вызывающего
    # кода ловил бы только сетевые ошибки), но и не записывает, из-за чего _player_lang()
    # всегда возвращал дефолтный 'en', даже у русскоязычных игроков.
    await session.patch(f"{base}/saves/{pid}.json{FB_AUTH}", json={'langCode': lang})


async def _player_lang(session, base, pid):
    """
    Читает язык игрока, закэшированный туда _cache_player_lang(). 'en' по умолчанию, если
    игрок ещё ни разу не «засветился» с момента добавления кэша, или сохранённое значение
    не 'ru'/'en'. Используется вместо t() для пушей «третьим лицам» — см. её докстринг.
    """
    try:
        async with session.get(f"{base}/saves/{pid}/langCode.json{FB_AUTH}") as r:
            v = await r.json()
    except Exception:
        v = None
    return v if v in ('ru', 'en') else 'en'

bot = Bot(token=BOT_TOKEN)
dp  = Dispatcher()

CORS = {
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Headers': 'Content-Type',
    'Access-Control-Allow-Methods': 'POST, GET, OPTIONS',
}


def validate_init_data(init_data: str, max_age_seconds: int = 86400) -> dict | None:
    """
    Проверяет подпись Telegram WebApp initData по официальному алгоритму:
    https://core.telegram.org/bots/webapps#validating-data-received-via-the-mini-app
    Возвращает распарсенные данные, если подпись верна и данные не протухли, иначе None.
    """
    if not init_data:
        return None
    try:
        parsed = dict(parse_qsl(init_data, strict_parsing=True))
        received_hash = parsed.pop('hash', None)
        if not received_hash:
            return None
        data_check_string = '\n'.join(f'{k}={v}' for k, v in sorted(parsed.items()))
        secret_key = hmac.new(b'WebAppData', BOT_TOKEN.encode(), hashlib.sha256).digest()
        computed_hash = hmac.new(secret_key, data_check_string.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(computed_hash, received_hash):
            return None
        auth_date = int(parsed.get('auth_date', 0))
        if max_age_seconds and (time_module.time() - auth_date) > max_age_seconds:
            return None
        return parsed
    except Exception:
        return None

BOOST_NAMES = {
    'doubleTap':       'Auto Boost +2 auto income per minute for 1 hour',
    'turboDry':        'Instant Dry - all drying packets finish instantly',
    'luckyRod':        'Lucky Rod +50pct for 30min',
    'turboSpeed':      'Turbo Speed x2 transport speed for 1 hour',
    'turboPack':       'Instant Packing - all packing finishes instantly',
    'instantDelivery': 'Instant Delivery - all active deliveries finish instantly',
    'repairAll':       'Repair All Transport - fully repairs all vehicles',
    'truckRental':      'Rent a Truck with Trailer - 200 capacity for 12 hours',
    'energyFull':       'Refill Energy - instantly fills your energy to max',
    'lottery':         'Lottery - spin the wheel and win coins or jackpot!',
    'weather_sunny':   'Weather Change - Sunny for 30 minutes',
    'weather_cloudy':  'Weather Change - Cloudy for 30 minutes',
    'weather_rain':    'Weather Change - Rain for 30 minutes',
    'weather_storm':   'Weather Change - Storm for 30 minutes',
    'weather_perfect': 'Weather Change - Perfect Fishing for 30 minutes',
    'fridge':          'Fridge - fish and products keep longer for 24 hours',
    'freezer':         "Freezer - salted/cut fish won't spoil waiting for the next step, for 24 hours",
    'umbrella':        'Umbrella - lock the current weather for 10 minutes',
    'clanBoost':       'Treat your clan - +20pct catch for the whole clan for 1 hour',
}
BOOST_LABELS = {
    'doubleTap':       '⚡ Авто-буст (+2 автодобычи/мин на 1 час)',
    'turboDry':        '🌡 Мгновенная сушка',
    'luckyRod':        '🎣 Удачная рыбалка',
    'turboSpeed':      '🏎 Турбо скорость',
    'turboPack':       '📦 Мгновенная упаковка',
    'instantDelivery': '🚀 Мгновенная доставка',
    'repairAll':       '🔧 Ремонт всего транспорта',
    'truckRental':      '🚛 Грузовик с прицепом (аренда 12ч, вместимость 200)',
    'energyFull':       '⚡ Заполнить энергию',
    'lottery':         '🎰 Лотерея',
    'weather_sunny':   '☀️ Погода: Ясно',
    'weather_cloudy':  '🌥 Погода: Облачно',
    'weather_rain':    '🌧 Погода: Дождь',
    'weather_storm':   '⛈ Погода: Шторм',
    'weather_perfect': '🌟 Погода: Отличный клёв',
    'fridge':          '🧊 Холодильник (24ч)',
    'freezer':         '❄️ Морозильник (24ч)',
    'umbrella':        '☂️ Зонт (погода закреплена на 10 мин)',
    'clanBoost':       '🎁 Угостить клан (+20% улова, 1ч)',
}
# Цена в Stars за буст — по умолчанию 1, для отдельных бустов можно переопределить
BOOST_PRICES = {
    'fridge': 2,
    'freezer': 5,  # 19.11, решение Саши — защита от порчи засолки/разделки за 1.5ч
    'umbrella': 3,
    'repairAll': 2,
    'truckRental': 5,
    'energyFull': 5,
}
# Бусты, растущие в цене вместе с локацией — начиная с Тропиков (order>=3).
# repairAll: +2⭐ за локацию (Пруд/Река 2⭐, Тропики 4⭐, Глубины 6⭐, Космос 10⭐ — особое значение).
# Остальные обычные бусты: +1⭐ за локацию (Пруд/Река 1⭐, Тропики 2⭐, Глубины 3⭐, Космос 5⭐ — особое значение).
SCALING_BOOST_STEP = {
    'doubleTap': 1, 'turboDry': 1, 'luckyRod': 1, 'turboSpeed': 1,
    'turboPack': 1, 'instantDelivery': 1,
    'repairAll': 2,
    # Смена погоды (13.10.2026, решение Саши): раньше везде 1⭐, теперь растёт с локацией, как обычные бусты.
    'weather_sunny': 1, 'weather_cloudy': 1, 'weather_rain': 1, 'weather_storm': 1, 'weather_perfect': 1,
    # Бустеры 13.10.2026: Холодильник ⭐2→2→3→4→5, Зонт ⭐3→3→4→5→6
    'fridge': 1, 'freezer': 1, 'umbrella': 1,
}
# В Космосе (order=5) цена не по формуле база+step*3, а заданное вручную значение —
# обычные бусты ⭐5, ремонт ⭐10 (просьба Sasha).
SPACE_PRICE_OVERRIDE = {
    'doubleTap': 5, 'turboDry': 5, 'luckyRod': 5, 'turboSpeed': 5,
    'turboPack': 5, 'instantDelivery': 5,
    'repairAll': 10,
    'weather_sunny': 5, 'weather_cloudy': 5, 'weather_rain': 5, 'weather_storm': 5, 'weather_perfect': 5,
    'freezer': 5,  # совпадает с клиентским SPACE_PRICE_OVERRIDE_NORMAL — иначе на Космосе
    # формула база+step*3 дала бы 8⭐, а кнопка в игре показывала бы 5⭐ (расхождение цены).
}
# Бусты с нелинейной прогрессией цены — фиксированная таблица по order (1..5):
# Пруд/Река 5⭐, Тропики 10⭐, Глубины 15⭐, Космос 25⭐.
CUSTOM_SCALED_BOOST_PRICES = {
    'truckRental': {1: 5, 2: 5, 3: 10, 4: 15, 5: 25},
    'energyFull':  {1: 5, 2: 5, 3: 10, 4: 15, 5: 25},
    'clanBoost':   {1: 10, 2: 10, 3: 15, 4: 20, 5: 30},   # «Угостить клан» (13.10.2026)
}
UMBRELLA_LOCK_MS = 10 * 60 * 1000       # ☂️ Зонт: погоду нельзя сменить 10 минут
CLAN_BOOST_MS = 60 * 60 * 1000          # 🎁 Угостить клан: +20% к улову всему клану на 1 час


async def weather_locked_until():
    """До какого момента погода закреплена зонтом (0 — не закреплена)."""
    import aiohttp
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/weather/lockedUntil.json{FB_AUTH}") as r:
                v = await r.json()
        v = int(v or 0)
        return v if v > int(time_module.time() * 1000) else 0
    except Exception:
        return 0


async def refund_stars(message, user_id, amount, reason_ru, reason_en):
    """Возврат звёзд за покупку, которую нельзя выполнить (погода закреплена, нет клана). Сбой — алерт админу."""
    try:
        await bot.refund_star_payment(user_id=int(user_id),
                                      telegram_payment_charge_id=message.successful_payment.telegram_payment_charge_id)
        await log_finance('expense', 'stars_refund', amount * STAR_TO_USD, note=f"возврат: {reason_ru}", stars=amount)
        try:
            await message.answer(t(message.from_user, f"↩️ {reason_ru} Звёзды ({amount}⭐) возвращены.",
                                   f"↩️ {reason_en} Your stars ({amount}⭐) have been refunded."))
        except Exception:
            pass
    except Exception as e:
        await _alert_payment_fulfillment_failed(user_id, "Возврат звёзд", detail=f"{reason_ru} — refund не прошёл: {e}. Верни {amount}⭐ вручную.")

def scaled_boost_price(boost_id, base_price, location_order):
    """Базовая цена не меняется на Пруду/Реке (order 1-2). С Тропиков (order>=3)
    растёт на step⭐ за каждую локацию дальше Реки, а в Космосе (order=5) берётся
    заданное вручную значение из SPACE_PRICE_OVERRIDE. Считаем на сервере по
    location_order из get_location_order(), не доверяя клиенту."""
    table = CUSTOM_SCALED_BOOST_PRICES.get(boost_id)
    if table:
        return table.get(location_order, base_price)
    if location_order == 5 and boost_id in SPACE_PRICE_OVERRIDE:
        return SPACE_PRICE_OVERRIDE[boost_id]
    step = SCALING_BOOST_STEP.get(boost_id)
    if not step:
        return base_price
    extra_steps = max(0, location_order - 2)
    return base_price + step * extra_steps
PREMIUM_PRICE = 300  # ⭐/месяц
PREMIUM_PRICE_45 = 400  # ⭐/45 дней, разовая покупка без автопродления (19.11, решение Саши)
PREMIUM_DAYS_45 = 45
# Покупка монет за ⭐ (решение Саши, 06.10.2026, вариант «купленные монеты выводятся»):
# пакет -> (цена в ⭐, монет на Пруду). Монеты умножаются на множитель ЛУЧШЕЙ открытой
# локации — тогда в долларах вывода пакет стоит одинаково везде. Безубыточно было бы
# ~870 монет за 1⭐ на Пруду (1⭐ ≈ $0.013 нам, 100 000 монет = $1.50 вывода); здесь
# 400–480 — запас на прокачку, которую покупают на эти монеты, и 10% рефереру.
COIN_PACKS = {
    'c50':  (50, 20000),
    'c100': (100, 44000),
    'c250': (250, 120000),
}
REFERRAL_MARKET_PRICE = 10  # ⭐ за право стать рефером игрока, зашедшего без ссылки
SUPPORT_GROUP_ID = -1003903288440
# Раньше КАЖДАЯ отправка в эту группу была обёрнута в свой собственный тихий
# try/except: pass — если бот терял доступ к группе (кикнут, утратил право писать,
# группа мигрировала в supergroup и т.п.), дубликаты заявок на выплату просто
# перестают приходить, а в логах и в личке админа — ничего, полная тишина.
# Подтверждённый случай (13.09): после передачи прав на группу другому аккаунту
# группа «Выплаты 💵» технически мигрировала из обычной группы в supergroup — Telegram
# в этот момент НАВСЕГДА меняет chat_id (это у него общее свойство миграции, не
# специфика передачи прав), старый ID (-5478312122) перестал существовать как чат
# для отправки вообще, и bot.send_message на него падал с TelegramMigrateToChat, а
# не просто "нет прав". /checkgroup поймал это и вытащил настоящий новый chat_id
# прямо из ответа Telegram (поле migrate_to_chat_id) — он и зашит здесь теперь.
# _support_group_chat_id — актуальный chat_id группы В ПАМЯТИ ЭТОГО ПРОЦЕССА, не
# обязательно равен константе выше. Если группа мигрирует ЕЩЁ раз в будущем (бывает
# при смене настроек супергруппы), notify_support_group() сам на лету переключится
# на новый ID и пересошлёт застрявшее сообщение — но это лечение живёт только до
# следующего перезапуска бота, так что новый ID всё равно придётся аналогично
# перенести в эту константу и задеплоить (см. алерт в личку при такой миграции).
_support_group_chat_id = SUPPORT_GROUP_ID
# _support_group_broken — защита от повторного спама одним и тем же алертом на
# каждую новую заявку, пока проблему не починили: первая неудача шлёт админу алерт
# с точным текстом ошибки Telegram и взводит флаг, дальше молчит до первой успешной
# отправки (которая сама сбрасывает флаг) или до ручной проверки /checkgroup.
_support_group_broken = False


async def notify_support_group(text, reply_markup=None):
    """
    Единая точка дублирования в группу поддержки — используй её вместо прямого
    bot.send_message(SUPPORT_GROUP_ID, ...), чтобы сбой отправки никогда больше не
    пропадал молча, и чтобы миграция группы в supergroup лечилась на лету (см.
    комментарий у SUPPORT_GROUP_ID выше).

    Реальный случай (18.09): игрок сделал 3 запроса на выплату подряд очень быстро —
    3 почти одновременных successful_payment вызвали 3 почти одновременных отправки
    сюда, и Telegram ответил флуд-контролем (TelegramRetryAfter) на одну из них —
    это раньше ловилось голым except Exception ниже и сообщение просто пропадало
    молча (не пересылалось повторно), пока другой успешный вызов не сбрасывал
    _support_group_broken. Теперь TelegramRetryAfter обрабатывается отдельно —
    ждём указанное Telegram время и реально повторяем отправку (до 3 попыток),
    вместо того чтобы один раз чихнуть в лог и потерять заявку на выплату.
    """
    global _support_group_broken, _support_group_chat_id
    for attempt in range(3):
        try:
            await bot.send_message(_support_group_chat_id, text, reply_markup=reply_markup)
            if _support_group_broken:
                # Снова заработало — сбрасываем флаг, чтобы СЛЕДУЮЩИЙ сбой (если будет)
                # не потерялся из-за того, что "мы же уже предупреждали один раз".
                _support_group_broken = False
            return
        except TelegramRetryAfter as e:
            wait_s = float(getattr(e, 'retry_after', 3) or 3) + 0.5
            if attempt < 2:
                await asyncio.sleep(wait_s)
                continue
            # Все 3 попытки упёрлись во флуд-контроль — это уже не мимолётная гонка,
            # сообщаем админу как об обычном сбое, чтобы заявка на выплату не потерялась.
            if ADMIN_ID and not _support_group_broken:
                _support_group_broken = True
                try:
                    await bot.send_message(
                        ADMIN_ID,
                        f"⚠️ Группа поддержки: Telegram флуд-контроль не отпустил после 3 "
                        f"попыток (retry_after={wait_s}с каждый раз) — сообщение не доставлено.\n\n"
                        f"Текст сообщения:\n{text}"
                    )
                except Exception:
                    pass
            return
        except TelegramMigrateToChat as e:
            old_id = _support_group_chat_id
            new_id = e.migrate_to_chat_id
            _support_group_chat_id = new_id  # дальше в этом процессе шлём сразу на новый ID
            try:
                await bot.send_message(new_id, text, reply_markup=reply_markup)
                healed = True
            except Exception:
                healed = False
            if ADMIN_ID and not _support_group_broken:
                _support_group_broken = True
                try:
                    await bot.send_message(
                        ADMIN_ID,
                        f"⚠️ Группа поддержки мигрировала из обычной группы в supergroup: "
                        f"{old_id} → {new_id}.\n\n"
                        + (f"Сообщение переотправлено на новый ID — дубли снова идут, но "
                           f"ТОЛЬКО до следующего перезапуска бота (подмена есть только в "
                           f"памяти процесса)." if healed else
                           f"Попытка отправить на новый ID ТОЖЕ провалилась — проверь права "
                           f"бота в новой супергруппе отдельно, возможно его там больше нет.")
                        + f"\n\n❗️Обнови константу SUPPORT_GROUP_ID в коде на {new_id} и "
                        f"задеплой — иначе при следующем перезапуске бот снова начнёт со "
                        f"старого несуществующего ID.\n\nТекст сообщения:\n{text}"
                    )
                except Exception:
                    pass
            return
        except Exception as e:
            if ADMIN_ID and not _support_group_broken:
                _support_group_broken = True
                try:
                    await bot.send_message(
                        ADMIN_ID,
                        f"⚠️ Не удалось продублировать сообщение в группу поддержки "
                        f"(ID {_support_group_chat_id}):\n{type(e).__name__}: {e}\n\n"
                        f"Похоже, бот потерял доступ к группе (кикнут, нет прав на отправку "
                        f"сообщений и т.п.) — проверь командой /checkgroup. Дальше это же "
                        f"сообщение повторно не пришлю, пока не починится или не проверишь "
                        f"/checkgroup.\n\nТекст, который не удалось отправить в группу:\n{text}"
                    )
                except Exception:
                    pass  # не получилось написать даже админу — дальше эскалировать некуда
            return


async def log_finance(ftype, category, amount_usd, note='', stars=None, ton=None, session=None):
    """
    Пишет одну строку в finance_log — учёт реального дохода/расхода бизнеса в USD,
    источник данных для /finance. ftype: 'income' | 'expense', amount_usd — всегда
    положительное число (знак учитывается по ftype, не по значению).

    Это append-only лог (POST с авто-ключом, как action_logs/stars_payments) — конкурентные
    записи друг друга не перезаписывают, ETag тут не нужен. Сбой записи НЕ должен ронять
    вызывающий код (выплата/приём Stars уже состоялись по-настоящему к этому моменту), но
    и не должен тихо теряться — иначе /finance молча разъедется с реальностью так же, как
    раньше разъезжались caught/totalEarned без пола на уменьшение. При сбое шлём алерт
    админу с деталями строки, чтобы её можно было добавить вручную через /addexpense или
    учесть при следующем /finance.
    """
    own_session = session is None
    try:
        import aiohttp
        base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
        entry = {
            'ts': int(time_module.time() * 1000),
            'type': ftype,
            'category': category,
            'amountUsd': round(float(amount_usd), 5),
            'note': note,
        }
        if stars is not None:
            entry['stars'] = stars
        if ton is not None:
            # Курс TON/USD пляшет сильнее, чем ⭐ — помимо оценки в $ (amountUsd, по
            # TON_USD_RATE) храним ещё и реальную сумму в TON, чтобы можно было прикинуть
            # по текущему курсу самому, не доверяя устаревшей константе (16.11, просьба Саши).
            entry['ton'] = round(float(ton), 5)
        if own_session:
            async with aiohttp.ClientSession() as s:
                await s.post(f"{base}/finance_log.json{FB_AUTH}", json=entry)
        else:
            await session.post(f"{base}/finance_log.json{FB_AUTH}", json=entry)
    except Exception as e:
        if ADMIN_ID:
            try:
                sign = '+' if ftype == 'income' else '-'
                await bot.send_message(
                    ADMIN_ID,
                    f"⚠️ Не удалось записать в finance_log: {sign}${float(amount_usd):.2f} "
                    f"({category}, {note}) — {type(e).__name__}: {e}. Добавь вручную через "
                    f"/addexpense или /addincome, если нужно, чтобы отчёт /finance не разъехался."
                )
            except Exception:
                pass


async def is_premium(user_id):
    """Проверяет, активна ли премиум-подписка игрока прямо сейчас."""
    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/premium/tg_{user_id}.json{FB_AUTH}") as resp:
                until = await resp.json()
        return bool(until) and until > int(time.time() * 1000)
    except Exception:
        return False


LOCATION_MULT = {'pond': 1, 'river': 2, 'tropics': 5, 'deep': 15, 'space': 50}
# Сам пул джекпота растёт и сбрасывается ТОЧНО как раньше (стартует/сбрасывается на 50,
# диапазон 50-1000 — см. все места с литералом 50 рядом с jackpot). JACKPOT_WIN_THRESHOLD —
# НЕ пол пула, а порог ВЫИГРЫШНОСТИ для платной ⭐-крутки и бесплатной Premium-крутки:
# пока накопленный джекпот меньше этой суммы, приз 'jackpot' просто не попадает в пул
# призов лотереи (см. pick_lottery_prize) — выиграть его физически нельзя, хотя сама
# цифра на экране может быть и ниже. У рекламной крутки свой, более высокий порог —
# см. AD_JACKPOT_WIN_THRESHOLD и ad_can_win_jackpot в lottery_spin. Выше своего порога
# шанс приза 'jackpot' внутри pick_lottery_prize — флэт 1%, для всех видов круток.
JACKPOT_WIN_THRESHOLD = 125
LOTTERY_ENERGY_PRIZE = 25    # приз лотереи «⚡ +25 энергии» (11.11.2026)
LOTTERY_LUCK_MIN = 60        # приз лотереи «🎣 Удачная рыбалка» — минут (в магазине 30)
AD_JACKPOT_WIN_THRESHOLD = 150
DEPOSIT_MIN_AMOUNT = 50000
DEPOSIT_RATES = {15: 0.08, 30: 0.12}  # срок в днях -> ставка ГОДОВЫХ (не за весь срок!)
DEPOSIT_YEAR_DAYS = 365
LOCATION_ORDER = {'pond': 1, 'river': 2, 'tropics': 3, 'deep': 4, 'space': 5}
# Оптовая покупка круток лотереи (14.12.2026, решение Саши): 12 круток по цене 10 —
# тот же ⭐/крутку тариф, что у одиночной (get_location_order), бонус 12/10 = 1.2.
LOTTERY_BULK_SPINS = 12
LOTTERY_BULK_PRICE_UNITS = 10

# ── Формулы экономики (зеркалят index.html) — используются ТОЛЬКО для расчёта
# верхнего "потолка" правдоподобного заработка на /sync, не для точной симуляции игры.
ROD_TAP = [0.1, 0.2, 0.3, 0.4, 0.5, 0.7]           # монет за улов по уровню удочки (0-5)
AUTO_PER_LEVEL = {'net': 0.1, 'boat': 0.3, 'sonar': 0.5}  # автодоход за уровень апгрейда, монет В МИНУТУ (не в секунду — см. index.html: autoPerMin, деление elapsed/1000/60)
OFFLINE_INCOME_MAX_SEC = 72 * 3600                  # автодоход за отсутствие копится максимум 3 суток (с 15.10.2026)
ENERGY_REGEN_SEC = 126                              # 1 энергия каждые 126 секунд

# Доход от NFT-значков на привязанном TON-кошельке (17.11, решения Саши): 0.00001 монет/сек
# за КАЖДУЮ NFT нашей коллекции на кошельке (считаем копии, не уникальные типы — иначе
# рынок NFT не имеет смысла, см. обсуждение). В отличие от обычного автодохода — БЕЗ
# потолка в днях (копится всегда, даже если не заходить месяцами) и НЕ идёт в totalEarned
# (как купленные монеты COIN_PACKS) — это не игровой заработок, а пассивный доход от
# владения, не должен влиять на турнир недели/значок "Богач".
NFT_INCOME_RATE_PER_SEC = 0.00001
NFT_HOLDINGS_CHECK_INTERVAL_MS = 6 * 3600 * 1000    # как часто спрашивать блокчейн (лениво, на игрока)

# 24.11.2026 (решение Саши): отдельные повышенные тарифы для конкретных разовых/лимитированных
# NFT — пока только "event_gta6" (13.666 монет/сутки вместо обычных 0.864). Остальной список
# из черновика (NFT_dohod_chernovik.pdf, 21.11) ещё НЕ согласован и не включён сюда — его
# тарифы не кодировать, пока Саша явно не попросит именно по этому значку. Какая именно NFT
# на кошельке относится к такому типу — определяем по адресу через nft_item_badge/{ключ}
# (пишется при каждой чеканке именной медали, см. /nftmint) — остальные типы NFT в этот
# словарь не входят и продолжают считаться по общему NFT_INCOME_RATE_PER_SEC, как раньше.
NFT_INCOME_RATE_OVERRIDES = {
    'event_gta6': 136.66 / 86400,  # 29.11 (решение Саши): было 13.666, ×10
    'lottery_nft': 3 / 86400,
    'jackpot': 173 / 86400,  # 30.11 (решение Саши) — джекпот лотереи редкий, 0 владельцев на момент ввода
    'premium_1': 15 / 86400,  # 01.12 (решение Саши)
    'premium_2': 50 / 86400,
    'premium_3': 150 / 86400,
    'clanwin_1': 35 / 86400,  # 01.12 (решение Саши) — медаль без ограничения по числу побед, намеренно скромный тариф
    # Путешественник (27.11) — тариф растёт с уровнем локации, composite-ключ "traveler_{tier}"
    # (не просто "traveler" — у разных уровней разная цена, см. nft_item_badge index в /nftmint).
    'traveler_1': 450 / 86400,
    'traveler_2': 1350 / 86400,
    'traveler_3': 3600 / 86400,
    'traveler_4': 9000 / 86400,
    'captain_1': 300 / 86400,  # 08.12 (решение Саши) — уровень клана 3, будучи капитаном
    'captain_2': 1000 / 86400,  # уровень клана 5
    'captain_3': 5000 / 86400,  # уровень клана 10 (36 клановых битв суммарно) — штучное достижение
    'prize_1': 200 / 86400,  # 08.12 (решение Саши) — 5 раз в топ-3 турнира недели
    'prize_2': 700 / 86400,  # 15 раз
    'prize_3': 3000 / 86400,  # 50 раз — почти год подряд в призах
    'event_halfyear': 1000 / 86400,  # 13.12 (решение Саши) — 3000 рыб за сутки 16.12, разовое событие
    'event_newyear2027': 1000 / 86400,  # 29.12 (решение Саши) — 3000 рыб за сутки 31.12, разовое событие
    # Оптовый торговец (29.12, решение Саши) — тариф растёт с уровнем, composite-ключ "wholesale_{tier}"
    # (как у traveler/captain/prize выше — у разных уровней разная цена).
    'wholesale_1': 85 / 86400,
    'wholesale_2': 150 / 86400,
    'wholesale_3': 250 / 86400,
    'wholesale_4': 350 / 86400,
    'wholesale_5': 500 / 86400,
    # Штормовой торговец (29.12, решение Саши) — 3 уровня, composite-ключ "storm_{tier}".
    'storm_1': 100 / 86400,
    'storm_2': 200 / 86400,
    'storm_3': 300 / 86400,
    # Меценат (31.12, решение Саши) — 3 уровня, composite-ключ "patron_{tier}".
    'patron_1': 100 / 86400,
    'patron_2': 300 / 86400,
    'patron_3': 500 / 86400,
}


def nft_item_key(addr):
    """Канонический ключ адреса КОНКРЕТНОЙ NFT (не кошелька игрока) — тот же приём, что и
    wallet_key/normalize_ton_address для кошельков: Getgems при чеканке и TON Center в
    nft/items могут отдавать адрес в разном виде (сырой/дружественный), а ключ должен
    совпадать независимо от формата."""
    return wallet_key(normalize_ton_address(addr))


def nft_daily_income(nft_count, nft_special):
    """Оценка дохода в монетах/сутки по числу NFT и разбивке по особым типам (nftSpecial) —
    общая формула для /actions (точный расчёт) и /playerinfo (показ). nft_special — тот же
    словарь {badge_id: count}, что хранится в saves/{pid}/nftSpecial."""
    nft_special = nft_special if isinstance(nft_special, dict) else {}
    special_total = 0
    per_day = 0.0
    for bid, rate in NFT_INCOME_RATE_OVERRIDES.items():
        cnt = int(nft_special.get(bid) or 0)
        special_total += cnt
        per_day += cnt * rate * 86400
    base_count = max(0, int(nft_count or 0) - special_total)
    per_day += base_count * NFT_INCOME_RATE_PER_SEC * 86400
    return per_day


async def check_nft_holdings_count(wallet):
    """Сколько NFT нашей коллекции лежит на кошельке — напрямую у TON Center (toncenter.com),
    Firebase тут не участвует (кроме чтения индекса nft_item_badge ниже — лёгкий отдельный
    узел, не saves/leaderboard). None при сбое сети — тогда вызывающий код не трогает
    закэшированное значение (не обнуляет доход из-за временной недоступности API).
    collection_address можно передать и в "дружеской" форме (EQ...) — TON Center сам понимает.
    Возвращает (total, special): total — общее число NFT; special — {badge_id: count} только
    для типов из NFT_INCOME_RATE_OVERRIDES (24.11), определяется по адресу каждой NFT через
    индекс nft_item_badge. Пустой special, если ни одна не распознана или словарь тарифов пуст —
    тогда индекс даже не запрашиваем."""
    if not wallet or not GETGEMS_COLLECTION:
        return None, {}
    import aiohttp
    url = ("https://toncenter.com/api/v3/nft/items"
           f"?owner_address={wallet}&collection_address={GETGEMS_COLLECTION}&limit=1000")
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=8)) as r:
                if r.status != 200:
                    return None, {}
                data = await r.json()
        items = data.get('nft_items') if isinstance(data, dict) else None
        if not isinstance(items, list):
            return None, {}
        total = len(items)
        special = {}
        if NFT_INCOME_RATE_OVERRIDES and items:
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(f"{base}/nft_item_badge.json{FB_AUTH}") as r2:
                        index = await r2.json()
            except Exception:
                index = None
            if isinstance(index, dict):
                for it in items:
                    addr_s = it.get('address') if isinstance(it, dict) else None
                    if not addr_s:
                        continue
                    bid = index.get(nft_item_key(addr_s))
                    if bid in NFT_INCOME_RATE_OVERRIDES:
                        special[bid] = special.get(bid, 0) + 1
        return total, special
    except Exception as e:
        print(f"[nft_income] check_nft_holdings_count: {e}")
        return None, {}


def energy_now(prev, regen_sec, max_energy):
    """Энергия с регеном по времени. С 11.11.2026 (решение Саши) энергия может быть СВЕРХ потолка — приз
    лотереи «⚡ +25» даётся и при полном баке. Избыток не обрезается, а просто не растёт: реген идёт,
    только пока энергия ниже потолка. Раньше везде было min(max, prev + regen) — оно срезало бы приз."""
    if prev >= max_energy:
        return prev
    return min(max_energy, prev + max(0, regen_sec) / ENERGY_REGEN_SEC)
PREMIUM_AUTO_MULT = 1.25

# Игроки, которым тапы НИКОГДА не тратят энергию (решение Саши, навсегда) — регенерация
# по времени всё равно продолжает идти как обычно, просто расход при улове им не
# засчитывается. Используется только в process_actions (a_type == 'catch'), ID числовые
# и постоянные — юзернейм для этого не годится, он может смениться.
UNLIMITED_ENERGY_USER_IDS = set()  # @mapitom убран 25.12 (решение Саши) — энергия теперь как у всех
# 25.12: список больше не жёстко в коде — управляется командой /unlimitedenergy (см. ниже),
# сам список хранится в config/unlimited_energy_ids и подгружается в это множество при
# старте бота (unlimited_energy_load) и при каждом изменении командой.
MISC_BUFFER_PER_MIN = 200   # запас на доставку/лотерею/квесты/ежедневный бонус, * множитель локации

# Максимальная цена самой редкой/дорогой рыбы в каждой локации (BASE_PRICES из index.html) —
# используется для потолка дохода с РЫНКА (продажа улова), который раньше не учитывался
# и приводил к ложным срабатываниям /audit на честных активных игроках.
LOCATION_MAX_FISH_PRICE = {'pond': 6, 'river': 13, 'tropics': 28, 'deep': 60, 'space': 250}
MARKET_PRICE_MAX_MULT = 4    # рынок: цена может подскочить максимум до 4x от базовой
FILET_SELL_MULT = 5          # продажа филе — x5 к цене за штуку
# Продажа не мгновенна — ограничена вместимостью транспорта и временем доставки.
# 200 — разовый запас (грузовик 100 + водитель 100, отправленные почти одновременно),
# плюс постоянная пропускная способность ~0.083 рыбы/сек (два грузовика подряд).
IMMEDIATE_SELL_ALLOWANCE = 200
SELL_THROUGHPUT_PER_SEC = 100 / 1200


def _max_tap_power_and_auto(ulocs, upg_levels, is_premium, auto_mult=1.0):
    """
    Возвращает (max_tap_power, max_auto_per_min, max_location_mult) — самые щедрые
    из ВСЕХ разлоченных локаций игрока (на случай, если он переключался между ними
    в течение периода между синками). Небольшой запас в пользу игрока — это ceiling,
    не точная симуляция.

    ВАЖНО: max_auto_per_min — монеты В МИНУТУ (как autoPerMin в index.html), не в
    секунду. Раньше здесь и в AUTO_PER_LEVEL было название "per_sec" при том, что вся
    игра всегда считала эту величину за минуту (elapsed/1000/60 в index.html) — сама
    формула ceiling (auto_ceiling = max_auto * elapsed_sec / 60 ниже) была верной, но
    название вводило в заблуждение при устных расчётах.
    """
    ulocs = ulocs or ['pond']
    upg_levels = upg_levels or {}
    premium_mult = PREMIUM_AUTO_MULT if is_premium else 1
    max_tap = 0.0
    max_auto = 0.0
    max_mult = 1
    for loc_id in ulocs:
        mult = LOCATION_MULT.get(loc_id, 1)
        if mult > max_mult:
            max_mult = mult
        lv = upg_levels.get(loc_id, {}) if isinstance(upg_levels, dict) else {}
        rod_level = int(lv.get('rod', 0) or 0)
        rod_level = max(0, min(rod_level, len(ROD_TAP) - 1))
        tap = ROD_TAP[rod_level] * mult
        if tap > max_tap:
            max_tap = tap
        auto = 0.0
        for upg_id, per_level in AUTO_PER_LEVEL.items():
            lvl = int(lv.get(upg_id, 0) or 0)
            lvl = max(0, min(lvl, 5))
            auto += per_level * lvl
        auto = auto * mult * premium_mult * auto_mult
        if auto > max_auto:
            max_auto = auto
    return max_tap, max_auto, max_mult


def _best_unlocked_location(ulocs):
    """Локация с максимальным множителем среди разлоченных — используется и для тапа,
    и для потолка рыночной цены."""
    ulocs = ulocs or ['pond']
    best_loc, best_mult = 'pond', 1
    for loc_id in ulocs:
        m = LOCATION_MULT.get(loc_id, 1)
        if m > best_mult:
            best_mult = m
            best_loc = loc_id
    return best_loc


def compute_earning_ceiling(prev_save, is_premium, elapsed_ms, auto_mult=1.0):
    """
    Верхний потолок правдоподобного увеличения coins/caught за elapsed_ms с последнего
    подтверждённого сервером состояния. Специально щедрый (лучше не заблокировать
    честного игрока, чем поймать всех читеров разом) — это защита от грубой накрутки,
    а не точная симуляция игровой экономики.
    Учитывает ДВА источника: прямые монеты за тап/автодоход, И рыночную стоимость улова
    (каждая пойманная рыба может быть продана позже, в лучшем случае — как филе редкого
    вида по пиковой цене рынка).
    """
    elapsed_sec = max(0, elapsed_ms) / 1000
    ulocs = prev_save.get('ulocs') or ['pond']
    upg_levels = prev_save.get('upgLevels') or {}
    max_tap, max_auto, max_mult = _max_tap_power_and_auto(ulocs, upg_levels, is_premium, auto_mult)

    # РАНЬШЕ сюда добавлялась ЕЩЁ и вся ТЕКУЩАЯ энергия (prev_energy) — расчёт был
    # "сколько успеет наловить ПОЛНОЙ шкалой энергии прямо сейчас". Проблема: energy в
    # сейве не тратится от самого вызова /sync — сервер просто сохраняет то значение,
    # которое прислал клиент. Если клиент на каждом вызове докладывает "энергия полная"
    # (она и не расходуется, если это спам-скрипт, а не реальная игра), ТО КАЖДЫЙ
    # повторный /sync — хоть через 30 секунд после предыдущего — снова видел "полную"
    # энергию и снова выдавал ПОЛНЫЙ тап-потолок заново, без учёта того, что этот же
    # потолок уже выдавался минуту назад. Подтверждённый случай: ID 8533159836, 04.10,
    # 4 вызова /sync за 15 минут, каждый зачислил РОВНО потолок (3596/4729/7208/6413) —
    # итог +25,881 монет и вывод 25,000 в USDT сразу следом. Теперь тап-потолок зависит
    # ТОЛЬКО от энергии, реально регенерировавшей за elapsed_ms — тем же принципом, что
    # уже применяется к auto_ceiling/misc_buffer ниже. Легитимный долгий оффлайн (дни)
    # по-прежнему даёт большой потолок (regen за несколько дней намного больше 100), а
    # повторный спам через секунды/минуты больше не "видит" одну и ту же полную шкалу
    # заново. Реальный оффлайн-доход за отсутствие при этом не затрагивается вообще —
    # он считается отдельно в /actions (fresh_auto_earned), этот потолок там не участвует.
    regen_energy = elapsed_sec / ENERGY_REGEN_SEC
    max_catches = regen_energy * 3

    best_loc = _best_unlocked_location(ulocs)
    max_fish_price = LOCATION_MAX_FISH_PRICE.get(best_loc, 6)
    max_sale_per_fish = max_fish_price * MARKET_PRICE_MAX_MULT * FILET_SELL_MULT
    # IMMEDIATE_SELL_ALLOWANCE раньше был БЕЗУСЛОВНЫМ допущением "у игрока всегда есть
    # 200 рыбы на продажу прямо сейчас" — не завязанным на реальный склад (unsoldCaught) из
    # прошлого подтверждённого сейва. Из-за этого /sync мог пропустить крупный прирост монет
    # (до IMMEDIATE_SELL_ALLOWANCE * пиковая цена филе на локации) ДАЖЕ игроку с минимальной
    # прокачкой и без единой реально подтверждённой продажи такого объёма в /actions.
    # Подтверждённый случай: ID 1285969153 (Пруд, Удочка 3, без крупных sell в логе) получил
    # потолок ~24,431, из которых ~24,000 — именно это ничем не обеспеченное допущение.
    # Теперь burst-допущение ограничено тем, что у игрока РЕАЛЬНО лежит на складе на момент
    # прошлого сейва, а не фиксированной константой — честный игрок с большим стоком
    # по-прежнему получает прежний широкий потолок, а не любой ценой 200 "из воздуха".
    actual_unsold_stock = float(prev_save.get('unsoldCaught', 0) or 0)
    pre_existing_sellable = min(IMMEDIATE_SELL_ALLOWANCE, actual_unsold_stock)
    sellable_fish = min(max_catches, pre_existing_sellable + elapsed_sec * SELL_THROUGHPUT_PER_SEC)
    market_ceiling = sellable_fish * max_sale_per_fish

    tap_ceiling = max_catches * max_tap
    auto_ceiling = max_auto * elapsed_sec / 60
    misc_buffer = MISC_BUFFER_PER_MIN * max_mult * (elapsed_sec / 60)

    coin_ceiling = tap_ceiling + market_ceiling + auto_ceiling + misc_buffer + 10  # +10 — запас на округления
    return coin_ceiling, max_catches


async def get_location_order(user_id):
    """
    Порядковый номер (1-5) самой продвинутой РАЗЛОЧЕННОЙ локации игрока —
    используется для цены билета лотереи (Пруд=1⭐ ... Космос=5⭐).
    Считаем на сервере, не доверяя клиенту.
    """
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    order = 1
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/tg_{user_id}/ulocs.json{FB_AUTH}") as resp:
                unlocked = await resp.json()
        if unlocked:
            for loc_id in unlocked:
                o = LOCATION_ORDER.get(loc_id, 1)
                if o > order:
                    order = o
    except Exception:
        pass
    return order



async def get_location_mult(user_id):
    """
    Множитель самой продвинутой РАЗЛОЧЕННОЙ локации игрока — считаем на сервере
    по данным его сохранения, а не доверяем тому, что мог бы прислать клиент
    (иначе курс/комиссию легко подделать).
    """
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    mult = 1
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/tg_{user_id}/ulocs.json{FB_AUTH}") as resp:
                unlocked = await resp.json()
        if unlocked:
            for loc_id in unlocked:
                m = LOCATION_MULT.get(loc_id, 1)
                if m > mult:
                    mult = m
    except Exception:
        pass
    return mult


async def get_exchange_rate(user_id, mult=None):
    """
    Сколько монет составляют один "юнит" вывода — растёт вместе с локацией игрока.
    До 26.09.2026 этот юнит выплачивался реальным 1 GRAM (курс которого гуляет на
    рынке) — по итогам голосования игроков (67% за USDT) заменён на фиксированные
    USDT_PER_UNIT долларов в USDT (TON), см. константу ниже. Сама таблица монет-за-юнит
    по локациям не менялась и не меняется этим переходом.
    """
    if mult is None:
        mult = await get_location_mult(user_id)
    return 100000 * mult


# $ за один юнит вывода (см. get_exchange_rate) — фиксированная цена вместо рыночной
# цены GRAM, по итогам голосования игроков от 26.09.2026. Ключевое отличие от GRAM:
# раньше юнит стоил столько, сколько давал рынок в моменте отправки; теперь — всегда
# ровно эта сумма, независимо от каких-либо курсов.
# С 01.11.2026 00:00 МСК курс $1.00 вместо $1.50 (решение Саши 30.10: выводы ≈ весь доход
# от ⭐). Переключение по времени, чтобы файл можно было выложить заранее. Сумма в $ считается
# в момент оплаты комиссии (successful_payment) и пишется в заявку — оплаченные до полуночи
# заявки остаются по старому курсу. Тот же переход — в index.html (usdtPerUnit).
USDT_PER_UNIT_OLD = 1.50
USDT_PER_UNIT_NEW = 1.00
USDT_RATE_CHANGE_AT_MS = 1793480400000  # 01.11.2026 00:00 МСК


def usdt_per_unit(now_ms=None):
    if now_ms is None:
        now_ms = int(time_module.time() * 1000)
    return USDT_PER_UNIT_OLD if now_ms < USDT_RATE_CHANGE_AT_MS else USDT_PER_UNIT_NEW


async def get_coin_balance(user_id):
    """Реальный баланс монет игрока из Firebase — сервер должен доверять только этому,
    а не числу coins, которое присылает клиент в запросе на обмен."""
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/tg_{user_id}/coins.json{FB_AUTH}") as resp:
                coins = await resp.json()
        return coins or 0
    except Exception:
        return 0


async def add_deposit_entry(user_id, deposit):
    """
    Атомарно добавляет один вклад в saves/{pid}/deposits — та же ETag-защита с retry,
    что и у deduct_coin_balance(), чтобы параллельное открытие вклада (например, через
    оплату звёздами и обычный /actions одновременно) не затёрло чужую запись при записи
    всего массива целиком.
    """
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    url = f"{base}/saves/tg_{user_id}/deposits.json{FB_AUTH}"
    try:
        async with aiohttp.ClientSession() as session:
            for attempt in range(6):
                async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
                    etag = resp.headers.get("ETag")
                    current = await resp.json()
                current = current if isinstance(current, list) else []
                current.append(deposit)
                headers = {"If-Match": etag} if etag else {}
                async with session.put(url, json=current, headers=headers) as put_resp:
                    if put_resp.status == 412:
                        continue
                    return put_resp.status in (200, 204)
    except Exception:
        return False
    return False


async def deduct_coin_balance(user_id, amount):
    """True — списано. Подробный результат — deduct_coin_balance_status()."""
    return await deduct_coin_balance_status(user_id, amount) == 'ok'


async def deduct_coin_balance_status(user_id, amount):
    """
    'ok' | 'insufficient' (монет правда не хватает) | 'error' (сбой записи — после повторов).
    21.10.2026: раньше любой сбой (не 200 / исключение) сразу давал «не списано» без повтора, а игрок
    видел «недостаточно монет» — @Sepehr1olia: 19 664.02 на балансе, вывод 19 664, звёзды списаны.

    Атомарно списывает amount монет с баланса игрока — ETag-блокировка с retry, а не
    голое "прочитал-проверил-записал". Это путь банковского вывода в USDT/Stars —
    самое чувствительное место в игре: без блокировки параллельный /actions мог
    переписать списание обратно (тот пишет ВЕСЬ saves/{pid} по своему более старому
    снимку), отменяя вычет уже ПОСЛЕ того, как USDT/Stars реально отправлены игроку —
    по сути бесплатный вывод денег. Теперь пишем узкий путь saves/{pid}/coins.json
    с If-Match и перепроверкой достаточности баланса на каждой попытке.
    """
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    url = f"{base}/saves/tg_{user_id}/coins.json{FB_AUTH}"
    # Повторяем только то, что точно НЕ записалось: сбой чтения, ответ записи не 200 (Firebase
    # отклонил — ничего не изменилось), 412 (баланс изменился). Если же оборвалась сама запись
    # (исключение во время PUT) — неизвестно, прошла ли она: повтор мог бы списать второй раз,
    # поэтому сразу 'error' (звёзды вернутся, игрок попробует снова, монеты целы или списаны один раз).
    async with aiohttp.ClientSession() as session:
        for attempt in range(6):
            try:
                async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
                    if resp.status != 200:
                        raise RuntimeError(f"GET {resp.status}")
                    etag = resp.headers.get("ETag")
                    current = await resp.json()
                current = float(current or 0)
            except Exception as e:
                print(f"[deduct_coin_balance] {user_id}: чтение — {e}, попытка {attempt + 1}")
                await asyncio.sleep(1 + attempt)
                continue
            if current < amount:
                return 'insufficient'
            new_balance = round((current - amount) * 100) / 100
            headers = {"If-Match": etag} if etag else {}
            try:
                async with session.put(url, json=new_balance, headers=headers) as put_resp:
                    status = put_resp.status
            except Exception as e:
                print(f"[deduct_coin_balance] {user_id}: запись оборвалась — {e}")
                return 'error'
            if status in (200, 204):
                return 'ok'
            if status == 412:
                continue  # баланс изменился между чтением и записью — перечитываем и проверяем заново
            print(f"[deduct_coin_balance] {user_id}: PUT {status}, попытка {attempt + 1}")
            await asyncio.sleep(1 + attempt)
    return 'error'  # исчерпали попытки — безопаснее отказать, чем списать вслепую


# Пруд — "обучающая" локация по выводу: пока у игрока не открыта Река, суммарно за всё
# время он может вывести не больше POND_WITHDRAW_LIFETIME_CAP монет (= $3 по курсу Пруда),
# дальше — только после открытия Реки (решение Саши, 05.10.2026, чтобы подтолкнуть к
# переходу на Реку). Считается с нуля с момента введения — старые выводы не учитываются
# (у ~190 старых записей withdrawals_log всё равно нет user_id). Счётчик лежит отдельно,
# в pond_withdrawn/tg_{id}, а не в saves/{pid}, куда клиент пишет сам через update().
POND_WITHDRAW_LIFETIME_CAP = 200000


async def get_pond_withdrawn(user_id):
    """Сколько монет игрок уже вывел с Пруда (в рамках POND_WITHDRAW_LIFETIME_CAP).
    При сбое чтения возвращает None — вызывающий код должен отказать, а не считать 0."""
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/pond_withdrawn/tg_{user_id}.json{FB_AUTH}") as resp:
                if resp.status != 200:
                    return None
                used = await resp.json()
        return float(used or 0)
    except Exception:
        return None


async def change_pond_withdrawn(user_id, delta):
    """
    Атомарно меняет счётчик вывода с Пруда на delta (ETag + retry, как deduct_coin_balance).
    Возвращает 'ok' | 'error'.
    """
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    url = f"{base}/pond_withdrawn/tg_{user_id}.json{FB_AUTH}"
    # 21.10.2026: сбой чтения / отказ записи повторяем (раньше — сразу 'error'); оборванную запись нет,
    # чтобы не засчитать вывод дважды (см. deduct_coin_balance_status).
    async with aiohttp.ClientSession() as session:
        for attempt in range(6):
            try:
                async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
                    if resp.status != 200:
                        raise RuntimeError(f"GET {resp.status}")
                    etag = resp.headers.get("ETag")
                    current = float(await resp.json() or 0)
            except Exception as e:
                print(f"[change_pond_withdrawn] {user_id}: чтение — {e}, попытка {attempt + 1}")
                await asyncio.sleep(1 + attempt)
                continue
            new_value = max(0.0, current + delta)
            headers = {"If-Match": etag} if etag else {}
            try:
                async with session.put(url, json=new_value, headers=headers) as put_resp:
                    status = put_resp.status
            except Exception as e:
                print(f"[change_pond_withdrawn] {user_id}: запись оборвалась — {e}")
                return 'error'
            if status in (200, 204):
                return 'ok'
            if status != 412:
                await asyncio.sleep(1 + attempt)
    return 'error'


def normalize_ton_address(wallet):
    """TonConnect отдаёт адрес в "сыром" виде ("0:хеш64", с двоеточием) — а весь остальной
    код (payload вида "ex:{user_id}:{coins}:{wallet}:{username}", отображение в заявках на
    вывод) режет строки ПО ДВОЕТОЧИЮ, считая, что в адресе его быть не может (так и было —
    обычный UQ.../EQ... формат двоеточий не содержит). Без конвертации двоеточие в адресе
    сдвигает разбор payload, и в заявку на вывод попадает обрывок хеша вместо username,
    а кошелёк — пустой "0" (поймано вживую 17.11, реальный игрок). Переводим "сырой" адрес
    в обычный невозвратный ("UQ...") перед тем, как вообще куда-то его класть."""
    w = str(wallet or '').strip()
    if ':' not in w:
        return w  # уже обычный формат (или не похоже на адрес вообще) — не трогаем
    try:
        wc_s, hash_hex = w.split(':', 1)
        wc = int(wc_s)
        h = bytes.fromhex(hash_hex)
        if len(h) != 32:
            return w
        wc_byte = wc & 0xFF  # -1 (мастерчейн) -> 0xFF, 0 -> 0x00
        data = bytes([0x51, wc_byte]) + h  # 0x51 — tag невозвратного (UQ) адреса, не testnet
        crc = 0
        for byte in data:
            crc ^= byte << 8
            for _ in range(8):
                crc = ((crc << 1) ^ 0x1021) & 0xFFFF if crc & 0x8000 else (crc << 1) & 0xFFFF
        full = data + crc.to_bytes(2, 'big')
        import base64 as _b64
        return _b64.urlsafe_b64encode(full).decode()
    except Exception as e:
        print(f"[normalize_ton_address] {wallet}: {e}")
        return w


def wallet_key(wallet):
    """Один и тот же TON-кошелёк пишут по-разному (UQ…/EQ…, bounceable или нет) — ключ по самому
    адресу: «воркчейн_хеш». Если строка не похожа на адрес — очищенная строка (для ключа Firebase)."""
    import base64 as _b64
    w = str(wallet or '').strip()
    try:
        raw = _b64.urlsafe_b64decode(w.replace('+', '-').replace('/', '_') + '=' * (-len(w) % 4))
        if len(raw) == 36:
            return f"{raw[1] if raw[1] < 128 else raw[1] - 256}_{raw[2:34].hex()}"
    except Exception:
        pass
    return 'x_' + _re_traffic.sub(r'[^A-Za-z0-9_-]', '', w)[:80]


async def wallet_owner_other(user_id, wallet):
    """Чей это кошелёк, если не этого игрока (правило «один кошелёк — один игрок», с 10.10.2026):
    сначала закрытый узел wallet_owner/{ключ}, затем история withdrawals_log (до правила). None — свободен
    или его. Сбой чтения — None (не блокируем вывод из-за сети)."""
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    key = wallet_key(wallet)
    me = str(user_id)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/wallet_owner/{key}.json{FB_AUTH}") as r:
                owner = await r.json()
            if owner:
                return None if str(owner) == me else str(owner)
            async with session.get(f"{base}/withdrawals_log.json{FB_AUTH}") as r:
                wl = await r.json() or {}
        first = None
        for e in sorted((e for e in wl.values() if isinstance(e, dict) and e.get('user_id')), key=lambda e: e.get('ts', 0)):
            if wallet_key(e.get('wallet')) == key:
                first = str(e['user_id'])
                break
        return None if (first is None or first == me) else first
    except Exception as e:
        print(f"[wallet_owner_other] {user_id}: {e}")
        return None


async def wallet_claim(user_id, wallet):
    """После оплаты вывода закрепляет кошелёк за игроком (если ещё ни за кем)."""
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    url = f"{base}/wallet_owner/{wallet_key(wallet)}.json{FB_AUTH}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url) as r:
                if await r.json():
                    return
            await session.put(url, json=str(user_id))
    except Exception as e:
        print(f"[wallet_claim] {user_id}: {e}")


# ── Отметка «проверен» для заявок на вывод (с 13.10.2026, просьба Саши) ─────────────
# verified_players/{uid} = {ts, wallets: {wallet_key: true}} — закрытый узел (пишет только бот).
# В «💰 Новый обмен!» после имени: ✅ проверен / ❌ не проверен / ⚠️ проверен, но … (новый кошелёк,
# подозрительные действия после проверки, бан) — чтобы однажды проверенный не начал хитрить незаметно.
VERIFIED_SEED = {  # проверены вручную в переписке с Claude до 13.10 — разовая отметка при старте
    6118945800: 'Oksan_1710', 875558128: 'BonyTa1990', 872942902: 'Kirill_Shulga22', 6712072748: 'kodji67',
    1026073437: 'GokuVanta', 1714272195: 'Alexander5551', 829362447: 'M_chem_97', 1005773561: 'legitpanorama',
    5702511970: 'BaBaI_BDM', 8061543166: 'aartem090', 6048686173: 'abcrelax993', 5430884914: 'a1357ung',
    8083896943: 'Kellogs030', 947008976: 'firecathrine', 1979318945: 'Berdnik9969', 7823484781: 'Sergomend',
    8098701170: 'managersefa', 712385774: 'Andriysaletskiy', 98667432: 'Amirmohsen11', 7291790313: 'yanmaster777',
    6812141175: 'bhlut', 161134707: 'Fa02Ra', 7839766076: 'Sepehr1olia', 189387352: 'Elhamfnn',
    1018495986: 'user1zakaria', 6073254872: 'bahromjontredr', 6362672824: 'Gtrrx',
}


async def _player_wallet_keys(session, base, user_id, wl=None):
    """Ключи всех кошельков, на которые игрок уже выводил (по withdrawals_log)."""
    if wl is None:
        async with session.get(f"{base}/withdrawals_log.json{FB_AUTH}") as r:
            wl = await r.json() or {}
    me = str(user_id)
    return {wallet_key(e.get('wallet')): True for e in wl.values()
            if isinstance(e, dict) and str(e.get('user_id')) == me and e.get('wallet')}


async def verify_player(user_id, on=True):
    """Ставит/снимает отметку «проверен». Запоминает кошельки игрока на момент проверки."""
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    url = f"{base}/verified_players/{int(user_id)}.json{FB_AUTH}"
    async with aiohttp.ClientSession() as session:
        if not on:
            await session.delete(url)
            return True
        wallets = await _player_wallet_keys(session, base, user_id)
        await session.put(url, json={'ts': int(time_module.time() * 1000), 'wallets': wallets or {'none': True}})
    return True


async def verify_status(user_id, wallet=None):
    """Строка-метка для заявки: '✅ проверен 13.10' / '❌ не проверен' / '⚠️ проверен 13.10, но …'."""
    import aiohttp
    from datetime import datetime, timezone, timedelta
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/verified_players/{int(user_id)}.json{FB_AUTH}") as r:
                v = await r.json()
            if not isinstance(v, dict):
                return '❌ не проверен', False
            when = datetime.fromtimestamp((v.get('ts') or 0) / 1000, tz=timezone(timedelta(hours=3))).strftime('%d.%m')
            why = []
            known = {k: x for k, x in (v.get('wallets') or {}).items() if k != 'none'}
            if wallet and not known:
                # Отметили «проверен» ещё до первого вывода — первый кошелёк запоминаем, а не считаем новым (15.10).
                try:
                    async with session.patch(f"{base}/verified_players/{int(user_id)}/wallets.json{FB_AUTH}",
                                             json={wallet_key(wallet): True, 'none': None}):
                        pass
                except Exception as e:
                    print(f"[verify_status] first wallet {user_id}: {e}")
            elif wallet and wallet_key(wallet) not in known:
                why.append('новый кошелёк')
            async with session.get(f"{base}/suspicious_actions/tg_{int(user_id)}.json{FB_AUTH}") as r:
                sus = await r.json()
            if isinstance(sus, dict) and (sus.get('lastTs') or 0) > (v.get('ts') or 0):
                why.append('подозрительные действия после проверки')
            async with session.get(f"{base}/banned/{int(user_id)}.json{FB_AUTH}") as r:
                if await r.json():
                    why.append('ЗАБАНЕН')
        if why:
            return f"⚠️ проверен {when}, но " + ', '.join(why), False
        return f"✅ проверен {when}", True
    except Exception as e:
        print(f"[verify_status] {user_id}: {e}")
        return '❔ статус проверки не прочитался', False


def verify_keyboard(user_id, verified, paid_btn=None):
    """paid_btn — готовая кнопка «💸 Выплачено» (только у заявки в группе «Выплаты»)."""
    rows = []
    if not verified:
        rows.append(InlineKeyboardButton(text="✅ Проверен", callback_data=f"vfy:{int(user_id)}"))
    rows.append(InlineKeyboardButton(text="🔍 Проверить", callback_data=f"vinfo:{int(user_id)}"))
    kb = [rows]
    if paid_btn is not None:
        kb.append([paid_btn])
    return InlineKeyboardMarkup(inline_keyboard=kb)


def paid_button(user_id, amount, req_id, kind='usdt'):
    """kind: 'usdt' — вывод USDT, 's' — выплата звёздами (призы, джекпот, возвраты)."""
    if kind == 's':
        return InlineKeyboardButton(text="⭐ Выплачено", callback_data=f"paid:{int(user_id)}:{amount}:{req_id}:s")
    return InlineKeyboardButton(text="💸 Выплачено", callback_data=f"paid:{int(user_id)}:{amount}:{req_id}")


def _parse_paid(data):
    parts = data.split(':')
    uid, amount, rid = parts[1], parts[2], parts[3]
    kind = 's' if len(parts) > 4 and parts[4] == 's' else 'usdt'
    return uid, amount, rid, kind


def _paid_amount_text(amount, kind):
    return f"{amount}⭐" if kind == 's' else f"${amount}"


def _paid_btn_from_markup(markup):
    """Достаёт кнопку «💸 Выплачено» из клавиатуры сообщения (чтобы не потерять её при перерисовке)."""
    for row in (getattr(markup, 'inline_keyboard', None) or []):
        for b in row:
            if str(getattr(b, 'callback_data', '') or '').startswith('paid:'):
                return b
    return None


async def send_stars_notice(user_id, amount):
    """Уведомление игроку о выплате звёздами — то же, что шлёт /paystars."""
    await bot.send_message(
        int(user_id),
        f"✅ <b>Выплата выполнена!</b>\n\n"
        f"⭐ {amount} Stars отправлены тебе.\n\n"
        f"Спасибо что играешь в FishFarm! 🎣",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="🎣 Играть", web_app=WebAppInfo(url=GAME_URL))
        ]])
    )


async def notify_star_payout(user_id, display, stars, reason):
    """Выплата звёздами — отдельной заявкой на КАЖДОГО игрока в группу «Выплаты» (как вывод USDT):
    метка ✅/❌/⚠️, «🔍 Проверить», «⭐ Выплачено» (уведомит игрока, как /paystars, и удалит заявку).
    Без user_id — просто текст (кнопкам не на кого сослаться)."""
    try:
        stars = int(stars)
    except Exception:
        pass
    if not stars:
        return
    if not user_id:
        await notify_support_group(f"⭐ Выплата звёздами: {reason}\n👤 {display}\n⭐ К выплате: {stars}\n\n(ID неизвестен — кнопок нет)")
        return
    label, ok = await verify_status(user_id)
    await notify_support_group(
        f"⭐ Выплата звёздами: {reason}\n👤 {display} {label}\n⭐ К выплате: {stars}\n\n⭐ Требует выплаты!",
        reply_markup=verify_keyboard(user_id, ok, paid_button(user_id, stars, int(time_module.time()), 's'))
    )


def _uid_of(v, pid=None):
    """userId участника из записи турнира/клана, иначе из pid вида tg_123."""
    uid = v.get('userId') if isinstance(v, dict) else None
    if not uid and pid and str(pid).startswith('tg_'):
        uid = str(pid)[3:]
    return uid


async def send_payout_notice(user_id, amount):
    """Уведомление игроку «✅ Выплата выполнена!» — то же, что шлёт /pay."""
    await bot.send_message(
        int(user_id),
        f"✅ <b>Выплата выполнена!</b>\n\n"
        f"💵 ${amount} USDT (TON) отправлены на твой кошелёк.\n\n"
        f"Спасибо что играешь в FishFarm! 🎣",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="🎣 Играть", web_app=WebAppInfo(url=GAME_URL))
        ]])
    )


async def verified_seed_migrate():
    """Разово при старте: отмечает проверенными игроков из VERIFIED_SEED (флаг verified_players/_seeded)."""
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/verified_players/_seeded.json{FB_AUTH}") as r:
                if await r.json():
                    return
            async with session.get(f"{base}/withdrawals_log.json{FB_AUTH}") as r:
                wl = await r.json() or {}
            now_ms = int(time_module.time() * 1000)
            for uid in VERIFIED_SEED:
                async with session.get(f"{base}/verified_players/{uid}.json{FB_AUTH}") as r:
                    if await r.json():
                        continue
                wallets = await _player_wallet_keys(session, base, uid, wl)
                await session.put(f"{base}/verified_players/{uid}.json{FB_AUTH}",
                                  json={'ts': now_ms, 'wallets': wallets or {'none': True}})
            await session.put(f"{base}/verified_players/_seeded.json{FB_AUTH}", json=True)
            print(f"[verified_seed_migrate] отмечено: {len(VERIFIED_SEED)}")
    except Exception as e:
        print(f"[verified_seed_migrate] ошибка: {e}")


CLAN_TOURNAMENT_ACTIVE_STATUSES = ('funding', 'open', 'matching', 'running')


async def clan_has_active_tournament(session, base, clan_id):
    """
    28.11 (решение Саши): клан не может одновременно вести две битвы — проверяется перед
    clan_tournament_create и clan_tournament_accept. "Активная" — любая НЕ settled/expired,
    где клан инициатор или принявшая сторона.
    """
    async with session.get(f"{base}/clan_tournaments.json{FB_AUTH}") as r:
        all_t = await r.json()
    if not isinstance(all_t, dict):
        return False
    for t in all_t.values():
        if not isinstance(t, dict) or t.get('status') not in CLAN_TOURNAMENT_ACTIVE_STATUSES:
            continue
        if t.get('initiatorClanId') == clan_id or t.get('acceptedByClanId') == clan_id:
            return True
    return False


async def create_invoice(request):
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user_verified = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user_verified = {}
    real_user_id = real_user_verified.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    if await user_is_banned(real_user_id):
        return banned_response()

    action = data.get('action')

    try:
        if action == 'exchange':
            coins   = int(data.get('coins', 0))
            user_id = real_user_id  # берём из проверенной подписи, а не из тела запроса
            username = str(data.get('username', '')).strip()
            # Вывод строго на кошелёк, привязанный через TonConnect (16.11, решение Саши) —
            # адрес из запроса игры больше НЕ используется, только то, что сервер сам знает
            # про этот pid (linked_wallets/{pid}, см. link_wallet). Без привязки — вывод
            # заблокирован, а не просто предупреждение: иначе получится два разных источника
            # правды про "чей это кошелёк", и правило «один кошелёк — один игрок» перестанет
            # что-либо гарантировать.
            try:
                import aiohttp as _lw_aiohttp
                async with _lw_aiohttp.ClientSession() as _lw_session:
                    async with _lw_session.get(
                        f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/linked_wallets/tg_{user_id}.json{FB_AUTH}"
                    ) as _lw_r:
                        _lw = await _lw_r.json()
            except Exception:
                _lw = None
            wallet = (_lw or {}).get('wallet') if isinstance(_lw, dict) else None
            if not wallet:
                is_ru = str(real_user_verified.get('language_code') or '').startswith('ru')
                msg = ('Сначала подключи TON-кошелёк: Настройки → «Кошелёк и NFT».'
                       if is_ru else
                       'Connect your TON wallet first: Settings → "Wallet & NFT".')
                return web.json_response({'error': msg, 'code': 'wallet_not_linked'}, status=400, headers=CORS)
            # normalize_ton_address — защита и для уже привязанных ДО фикса 17.11 кошельков
            # (хранились в "сыром" виде с двоеточием, ломали разбор payload "ex:...").
            wallet = normalize_ton_address(wallet)
            loc_mult = await get_location_mult(user_id)
            # Пруд (loc_mult == 1) — отдельный пониженный потолок по просьбе. Река —
            # исключение, потолок оставлен как на (старом) Пруду по отдельной просьбе, остальные
            # локации по формуле mult^2 (см. комментарий выше про Stars-за-USDT).
            if loc_mult == 1:
                max_withdraw = 25000
                # Общий лимит вывода с Пруда — см. POND_WITHDRAW_LIFETIME_CAP. Проверяем только
                # здесь; после оплаты (successful_payment) вывод уже не блокируем, а лишь учитываем.
                pond_used = await get_pond_withdrawn(user_id)
                if pond_used is None:
                    return web.json_response({'error': 'не удалось проверить лимит вывода, попробуй позже'}, status=503, headers=CORS)
                pond_left = int(POND_WITHDRAW_LIFETIME_CAP - pond_used)
                if pond_left < 1000:
                    is_ru = str(real_user_verified.get('language_code') or '').startswith('ru')
                    msg = (f'Лимит вывода с Пруда ({POND_WITHDRAW_LIFETIME_CAP:,} монет) исчерпан. Открой Реку, чтобы выводить дальше 🏞'
                           if is_ru else
                           f'Pond withdrawal limit ({POND_WITHDRAW_LIFETIME_CAP:,} coins) reached. Unlock the River to keep withdrawing 🏞')
                    return web.json_response({'error': msg, 'code': 'pond_limit'}, status=400, headers=CORS)
                max_withdraw = min(max_withdraw, pond_left)
            elif loc_mult == 2:
                max_withdraw = 50000
            else:
                max_withdraw = 50000 * loc_mult * loc_mult
            if coins < 1000 or coins > max_withdraw or not wallet:
                return web.json_response({'error': f'сумма должна быть от 1,000 до {max_withdraw:,} монет'}, status=400, headers=CORS)
            # Один кошелёк — один игрок (10.10.2026): вывод на кошелёк, которым уже выводил другой
            # аккаунт, не принимаем (фермы аккаунтов собирали выводы на общий кошелёк).
            other = await wallet_owner_other(user_id, wallet)
            if other:
                is_ru = str(real_user_verified.get('language_code') or '').startswith('ru')
                msg = ('Этот кошелёк уже использовался для вывода с другого аккаунта. Правило: один кошелёк — один игрок. Укажи свой кошелёк.'
                       if is_ru else
                       'This wallet was already used for a withdrawal from another account. Rule: one wallet — one player. Please use your own wallet.')
                if ADMIN_ID:
                    try:
                        await bot.send_message(ADMIN_ID, f"🚫 Вывод не принят: ID {user_id} (@{username or '—'}) указал кошелёк "
                                                         f"{wallet}, которым уже выводил ID {other}. /playerinfo {user_id}")
                    except Exception:
                        pass
                return web.json_response({'error': msg, 'code': 'wallet_taken'}, status=400, headers=CORS)
            # Проверяем реальный баланс в Firebase — не доверяем тому, что coins прислал клиент
            balance = await get_coin_balance(user_id)
            if coins > balance:
                return web.json_response({'error': 'недостаточно монет на балансе'}, status=400, headers=CORS)
            # Зашиваем данные прямо в payload — Telegram вернёт их при оплате,
            # так что рестарт бота между созданием счёта и оплатой ничего не потеряет.
            payload = f"ex:{user_id}:{coins}:{wallet}:{username}"
            if len(payload.encode('utf-8')) > 128:
                return web.json_response({'error': 'payload too long (кошелёк/имя слишком длинные)'}, status=400, headers=CORS)
            # Пишем ДО оплаты — если после оплаты списание сорвётся (сбой сети/Firebase),
            # у тебя всё равно останется, что именно игрок пытался вывести, вместо полной
            # неизвестности (реальный случай: @Upasigospod, оплата прошла, дальнейшая
            # цепочка сорвалась — сумму/кошелёк узнать было решительно неоткуда).
            try:
                import aiohttp as _aiohttp
                _base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
                async with _aiohttp.ClientSession() as _session:
                    await _session.put(f"{_base}/pending_exchanges/tg_{user_id}.json{FB_AUTH}", json={
                        "coins": coins, "wallet": wallet, "username": username,
                        "createdAt": int(time_module.time() * 1000)
                    })
            except Exception:
                pass
            # Комиссия фиксированная по локации (5⭐/10⭐/25⭐/75⭐/250⭐ на Пруду/Реке/
            # Тропиках/Глубинах/Космосе, Premium — 3/6/15/45/150⭐), НЕ зависит от суммы
            # вывода — один и тот же взнос что за 1,000 монет, что за весь потолок.
            base_fee = 3 if await is_premium(user_id) else 5
            fee = base_fee * loc_mult
            link = await bot.create_invoice_link(
                title="USDT Exchange",
                description=f"{coins} coins to USDT (TON)",
                payload=payload,
                currency="XTR",
                prices=[LabeledPrice(label="Fee", amount=fee)],
                provider_token="",
            )
            return web.json_response({'link': link}, headers=CORS)

        elif action == 'buy_coins':
            pack_id = str(data.get('pack', ''))
            if pack_id not in COIN_PACKS:
                return web.json_response({'error': 'invalid pack'}, status=400, headers=CORS)
            stars, base_coins = COIN_PACKS[pack_id]
            coins_preview = base_coins * await get_location_mult(real_user_id)
            link = await bot.create_invoice_link(
                title="Монеты FishFarm",
                description=f"{coins_preview:,} монет на игровой баланс".replace(',', ' '),
                payload=f"cn:{real_user_id}:{pack_id}",
                currency="XTR",
                prices=[LabeledPrice(label="Coins", amount=stars)],
                provider_token="",
            )
            return web.json_response({'link': link}, headers=CORS)

        elif action == 'big_fishing_join':
            user_id = real_user_id
            username = str(data.get('username', '')).strip()
            # Предварительная проверка — чисто для UX (не дать открыть счёт, если и так
            # видно, что набор закрыт). Настоящая проверка "не опоздал ли" — атомарная,
            # в _big_fishing_join_atomic внутри successful_payment, ПОСЛЕ реальной оплаты:
            # между этим запросом и оплатой набор мог успеть заполниться.
            import aiohttp as _aiohttp_bf
            _base_bf = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            async with _aiohttp_bf.ClientSession() as _sbf:
                async with _sbf.get(f"{_base_bf}/big_fishing/current.json{FB_AUTH}") as _rbf:
                    bf = await _rbf.json()
            pid = f"tg_{user_id}"
            if isinstance(bf, dict):
                if bf.get('status') == 'active':
                    return web.json_response({'error': 'турнир уже идёт, дождись следующего набора'}, status=400, headers=CORS)
                if bf.get('status') == 'recruiting':
                    participants = bf.get('participants') or {}
                    if pid in participants:
                        return web.json_response({'error': 'ты уже участвуешь в этом наборе'}, status=400, headers=CORS)
                    if len(participants) >= BIG_FISHING_MAX_SLOTS:
                        return web.json_response({'error': 'набор уже заполнен, дождись старта'}, status=400, headers=CORS)
            payload = f"bf:{user_id}:{username}"
            if len(payload.encode('utf-8')) > 128:
                return web.json_response({'error': 'payload too long (username слишком длинный)'}, status=400, headers=CORS)
            link = await bot.create_invoice_link(
                title="Большая рыбалка",
                description=f"Взнос за участие в турнире «Большая рыбалка» ({BIG_FISHING_ENTRY_FEE}⭐, невозвратно)",
                payload=payload,
                currency="XTR",
                prices=[LabeledPrice(label="Entry fee", amount=BIG_FISHING_ENTRY_FEE)],
                provider_token="",
            )
            return web.json_response({'link': link}, headers=CORS)

        elif action == 'open_deposit':
            amount = data.get('amount')
            term_days = data.get('termDays')
            user_id = real_user_id
            if not isinstance(amount, (int, float)) or amount < DEPOSIT_MIN_AMOUNT:
                return web.json_response({'error': f'минимум {DEPOSIT_MIN_AMOUNT:,} монет'}, status=400, headers=CORS)
            if term_days not in DEPOSIT_RATES:
                return web.json_response({'error': 'неверный срок вклада'}, status=400, headers=CORS)
            if await is_premium(user_id):
                return web.json_response({'error': 'Premium открывает вклад бесплатно — инвойс не нужен'}, status=400, headers=CORS)
            balance = await get_coin_balance(user_id)
            if amount > balance:
                return web.json_response({'error': 'недостаточно монет на балансе'}, status=400, headers=CORS)
            payload = f"dep:{user_id}:{int(amount)}:{term_days}"
            if len(payload.encode('utf-8')) > 128:
                return web.json_response({'error': 'payload too long'}, status=400, headers=CORS)
            link = await bot.create_invoice_link(
                title="Open Deposit",
                description=f"{int(amount)} coins for {term_days} days",
                payload=payload,
                currency="XTR",
                prices=[LabeledPrice(label="Deposit fee", amount=1)],
                provider_token="",
            )
            return web.json_response({'link': link}, headers=CORS)

        elif action == 'boost':
            boost_id = str(data.get('boost', ''))
            user_id  = real_user_id  # берём из проверенной подписи, а не из тела запроса
            name = BOOST_NAMES.get(boost_id, 'Boost')
            if boost_id.startswith('weather_') or boost_id == 'umbrella':
                locked = await weather_locked_until()
                if locked:
                    return web.json_response({'error': 'weather_locked', 'code': 'weather_locked', 'lockedUntil': locked},
                                             status=409, headers=CORS)
            if boost_id == 'clanBoost':
                import aiohttp
                async with aiohttp.ClientSession() as cb_session:
                    async with cb_session.get(f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/saves/tg_{user_id}/clanId.json{FB_AUTH}") as cb_resp:
                        cb_clan = await cb_resp.json()
                if not cb_clan:
                    return web.json_response({'error': 'no_clan', 'code': 'no_clan'}, status=409, headers=CORS)
            if boost_id == 'lottery':
                price = await get_location_order(user_id)
            else:
                base_price = BOOST_PRICES.get(boost_id, 1)
                if boost_id in SCALING_BOOST_STEP or boost_id in CUSTOM_SCALED_BOOST_PRICES:
                    location_order = await get_location_order(user_id)
                    price = scaled_boost_price(boost_id, base_price, location_order)
                else:
                    price = base_price
            payload = f"bo:{boost_id}:{user_id}"
            link = await bot.create_invoice_link(
                title=name,
                description=name,
                payload=payload,
                currency="XTR",
                prices=[LabeledPrice(label="Boost", amount=price)],
                provider_token="",
            )
            return web.json_response({'link': link}, headers=CORS)

        elif action == 'lottery_bulk':
            # Оптовая покупка круток лотереи (14.12.2026, решение Саши): 12 круток за
            # цену 10 обычных — та же цена за крутку, что и у одиночной (get_location_order,
            # 1/2/3/4/5⭐ по локации), просто ×10 монет вместо ×1 за ×12 круток (бонус 20%).
            user_id = real_user_id
            price = LOTTERY_BULK_PRICE_UNITS * await get_location_order(user_id)
            payload = f"lb:{user_id}"
            link = await bot.create_invoice_link(
                title="Лотерея ×12",
                description=f"{LOTTERY_BULK_SPINS} lottery spins",
                payload=payload,
                currency="XTR",
                prices=[LabeledPrice(label="Lottery x12", amount=price)],
                provider_token="",
            )
            return web.json_response({'link': link}, headers=CORS)

        elif action == 'subscribe':
            user_id = real_user_id  # берём из проверенной подписи, а не из тела запроса
            payload = f"sub:{user_id}"
            try:
                link = await bot.create_invoice_link(
                    title="FishFarm Premium",
                    description="Премиум-подписка на 30 дней: +25% к автодоходу, бесплатный ежедневный ремонт транспорта, ⭐3 комиссия банка, защита стрика, бесплатная крутка лотереи в день, корона в лидерборде",
                    payload=payload,
                    currency="XTR",
                    prices=[LabeledPrice(label="Premium — 30 дней", amount=PREMIUM_PRICE)],
                    provider_token="",
                    subscription_period=2592000,
                )
            except TypeError:
                # Подписки Stars требуют свежую версию aiogram/Bot API — если сервер ещё не обновлён,
                # создаём разовый счёт без автопродления, чтобы функция не была полностью недоступна
                link = await bot.create_invoice_link(
                    title="FishFarm Premium (30 дней)",
                    description="Премиум на 30 дней без автопродления: +25% к автодоходу, бесплатный ежедневный ремонт транспорта, ⭐3 комиссия банка, защита стрика, бесплатная крутка лотереи в день, корона в лидерборде",
                    payload=payload,
                    currency="XTR",
                    prices=[LabeledPrice(label="Premium — 30 дней", amount=PREMIUM_PRICE)],
                    provider_token="",
                )
            return web.json_response({'link': link}, headers=CORS)

        elif action == 'subscribe45':
            # 19.11, решение Саши: разовая покупка Premium на 45 дней за 400⭐ («5 дней
            # бесплатно» по сравнению с 1.5× обычной месячной цены). БЕЗ subscription_period —
            # Telegram Stars поддерживает автопродление ТОЛЬКО с периодом ровно 2592000с
            # (30 дней), другое число для автопродления технически невозможно. Прибавляется
            # к уже оставшемуся сроку (successful_payment, payload 'sub45:').
            user_id = real_user_id
            payload = f"sub45:{user_id}"
            link = await bot.create_invoice_link(
                title="FishFarm Premium — 45 дней",
                description="Premium на 45 дней (разово, без автопродления): те же привилегии, что и у месячной подписки",
                payload=payload,
                currency="XTR",
                prices=[LabeledPrice(label="Premium — 45 дней", amount=PREMIUM_PRICE_45)],
                provider_token="",
            )
            return web.json_response({'link': link}, headers=CORS)

        elif action == 'buy_referral':
            # Биржа рефералов — покупка права стать рефером игроку, который зашёл без ссылки.
            target_uid = str(data.get('target_uid', '')).strip()
            if not target_uid or not target_uid.isdigit():
                return web.json_response({'error': 'invalid target'}, status=400, headers=CORS)
            if target_uid == str(real_user_id):
                return web.json_response({'error': 'нельзя купить самого себя'}, status=400, headers=CORS)
            import aiohttp as _aiohttp
            fb_base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            async with _aiohttp.ClientSession() as session:
                async with session.get(f"{fb_base}/referrals/used/{target_uid}.json{FB_AUTH}") as resp:
                    existing_ref = await resp.json()
            if existing_ref and not await user_is_banned(existing_ref):  # 08.11: реферал забаненного — свободен
                return web.json_response({'error': 'этот игрок уже занят'}, status=400, headers=CORS)
            if str(existing_ref) == str(real_user_id):
                return web.json_response({'error': 'этот игрок уже занят'}, status=400, headers=CORS)
            payload = f"rb:{real_user_id}:{target_uid}"
            link = await bot.create_invoice_link(
                title="Referral Market",
                description=f"Купить право на реферала (ID {target_uid})",
                payload=payload,
                currency="XTR",
                prices=[LabeledPrice(label="Referral", amount=REFERRAL_MARKET_PRICE)],
                provider_token="",
            )
            return web.json_response({'link': link}, headers=CORS)

        elif action == 'clan_buy_slot':
            # Платное расширение клана — капитан открывает 3-8 слот за Stars.
            # Цена по формуле 10 + 5*(n-2) для n=3..8, что упрощается до 5*n.
            user_id = real_user_id
            import aiohttp as _aiohttp
            fb_base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            pid = f"tg_{user_id}"
            async with _aiohttp.ClientSession() as session:
                async with session.get(f"{fb_base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                    clan_id = await resp.json()
                if not clan_id:
                    return web.json_response({'error': 'у тебя нет клана'}, status=400, headers=CORS)
                async with session.get(f"{fb_base}/clans/{clan_id}.json{FB_AUTH}") as resp2:
                    clan_data = await resp2.json()
            if not isinstance(clan_data, dict) or clan_data.get('captainId') != user_id:
                return web.json_response({'error': 'расширять клан может только капитан'}, status=403, headers=CORS)
            members_count = clan_data.get('membersCount', len(clan_data.get('members') or {}))
            max_members = clan_data.get('maxMembers', 2)
            if members_count < max_members:
                return web.json_response({'error': 'сначала заполни уже открытые места'}, status=400, headers=CORS)
            next_slot = max_members + 1
            if next_slot > 8:
                return web.json_response({'error': 'клан уже максимального размера (8)'}, status=400, headers=CORS)
            price = 5 * next_slot  # 15/20/25/30/35/40⭐ для слотов 3..8
            payload = f"cs:{user_id}:{clan_id}:{next_slot}"
            link = await bot.create_invoice_link(
                title=f"Слот клана #{next_slot}",
                description=f"Открыть {next_slot}-е место в клане «{clan_data.get('name','')}»",
                payload=payload,
                currency="XTR",
                prices=[LabeledPrice(label="Clan slot", amount=price)],
                provider_token="",
            )
            return web.json_response({'link': link, 'price': price}, headers=CORS)

        elif action == 'clan_tournament_create':
            # Капитан создаёт турнир и сразу же сам оплачивает первый взнос — запись в
            # clan_tournaments появляется только по факту оплаты (в successful_payment,
            # ветка ctc:), а не здесь, чтобы не плодить турниры-сироты от брошенных счетов.
            user_id = real_user_id
            try:
                amount = int(data.get('amount', 0))
            except (TypeError, ValueError):
                amount = 0
            if amount < 50:
                return web.json_response({'error': 'минимальный взнос — 50⭐'}, status=400, headers=CORS)
            import aiohttp as _aiohttp
            fb_base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            pid = f"tg_{user_id}"
            async with _aiohttp.ClientSession() as session:
                async with session.get(f"{fb_base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                    clan_id = await resp.json()
                if not clan_id:
                    return web.json_response({'error': 'у тебя нет клана'}, status=400, headers=CORS)
                async with session.get(f"{fb_base}/clans/{clan_id}.json{FB_AUTH}") as resp2:
                    clan_data = await resp2.json()
                if not isinstance(clan_data, dict) or clan_data.get('captainId') != user_id:
                    return web.json_response({'error': 'создавать турнир может только капитан'}, status=403, headers=CORS)
                if await clan_has_active_tournament(session, fb_base, clan_id):
                    return web.json_response({'error': 'ваш клан уже участвует в битве — дождитесь её окончания'}, status=400, headers=CORS)
            payload = f"ctc:{user_id}:{clan_id}:{amount}"
            if len(payload.encode('utf-8')) > 128:
                return web.json_response({'error': 'internal: payload too long'}, status=500, headers=CORS)
            link = await bot.create_invoice_link(
                title=f"Турнир клана «{clan_data.get('name', '')}»",
                description=f"Взнос капитана в банк турнира — {amount}⭐",
                payload=payload,
                currency="XTR",
                prices=[LabeledPrice(label="Tournament stake", amount=amount)],
                provider_token="",
            )
            return web.json_response({'link': link}, headers=CORS)

        elif action == 'clan_tournament_pay':
            # Участник клана вносит взнос в уже созданный турнир — либо своей стороной-
            # инициатором (funding), либо принимающей стороной, куда клан попал через accept
            # (matching). Сторона определяется тем, к какой роли относится СВОЙ клан прямо
            # сейчас — capitан её отдельно не выбирает.
            user_id = real_user_id
            tournament_id = str(data.get('tournament_id', '')).strip()
            if not tournament_id:
                return web.json_response({'error': 'invalid tournament'}, status=400, headers=CORS)
            import aiohttp as _aiohttp
            fb_base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            pid = f"tg_{user_id}"
            async with _aiohttp.ClientSession() as session:
                async with session.get(f"{fb_base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                    my_clan_id = await resp.json()
                if not my_clan_id:
                    return web.json_response({'error': 'у тебя нет клана'}, status=400, headers=CORS)
                async with session.get(f"{fb_base}/clan_tournaments/{tournament_id}.json{FB_AUTH}") as tresp:
                    tdata = await tresp.json()
            if not isinstance(tdata, dict):
                return web.json_response({'error': 'турнир не найден'}, status=404, headers=CORS)
            status = tdata.get('status')
            if status == 'funding' and tdata.get('initiatorClanId') == my_clan_id:
                side = 'A'
                deadline = tdata.get('fundingDeadline', 0)
                already_paid = pid in (tdata.get('participantsA') or {})
            elif status == 'matching' and tdata.get('acceptedByClanId') == my_clan_id:
                side = 'B'
                deadline = tdata.get('matchingDeadline', 0)
                already_paid = pid in (tdata.get('participantsB') or {})
            else:
                return web.json_response({'error': 'сбор взносов для этого турнира сейчас недоступен'}, status=400, headers=CORS)
            if already_paid:
                return web.json_response({'error': 'ты уже внёс взнос'}, status=400, headers=CORS)
            if int(time_module.time() * 1000) >= deadline:
                return web.json_response({'error': 'время сбора истекло'}, status=400, headers=CORS)
            amount = tdata.get('amountPerPerson', 0)
            payload = f"ctp:{user_id}:{tournament_id}:{side}"
            link = await bot.create_invoice_link(
                title="Взнос в турнир клана",
                description=f"Твой взнос в банк турнира — {amount}⭐",
                payload=payload,
                currency="XTR",
                prices=[LabeledPrice(label="Tournament stake", amount=amount)],
                provider_token="",
            )
            return web.json_response({'link': link}, headers=CORS)

        elif action == 'clan_tournament_accept':
            # Капитан другого клана принимает открытый турнир — сам платит свою ставку
            # первым же взносом (символично зеркалит то, как капитан-инициатор платит первым
            # при создании). Запись фактически меняется только в successful_payment (ctа:),
            # чтобы брошенный счёт не переводил турнир в matching без реальной оплаты.
            user_id = real_user_id
            tournament_id = str(data.get('tournament_id', '')).strip()
            if not tournament_id:
                return web.json_response({'error': 'invalid tournament'}, status=400, headers=CORS)
            import aiohttp as _aiohttp
            fb_base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            pid = f"tg_{user_id}"
            async with _aiohttp.ClientSession() as session:
                async with session.get(f"{fb_base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                    my_clan_id = await resp.json()
                if not my_clan_id:
                    return web.json_response({'error': 'у тебя нет клана'}, status=400, headers=CORS)
                async with session.get(f"{fb_base}/clans/{my_clan_id}.json{FB_AUTH}") as cresp:
                    my_clan_data = await cresp.json()
                if not isinstance(my_clan_data, dict) or my_clan_data.get('captainId') != user_id:
                    return web.json_response({'error': 'принять турнир может только капитан'}, status=403, headers=CORS)
                if await clan_has_active_tournament(session, fb_base, my_clan_id):
                    return web.json_response({'error': 'ваш клан уже участвует в битве — дождитесь её окончания'}, status=400, headers=CORS)
                async with session.get(f"{fb_base}/clan_tournaments/{tournament_id}.json{FB_AUTH}") as tresp:
                    tdata = await tresp.json()
                if not isinstance(tdata, dict) or tdata.get('status') != 'open':
                    return web.json_response({'error': 'этот турнир уже недоступен'}, status=400, headers=CORS)
                if tdata.get('initiatorClanId') == my_clan_id:
                    return web.json_response({'error': 'нельзя принять свой же турнир'}, status=400, headers=CORS)
                if int(time_module.time() * 1000) >= tdata.get('listExpiresAt', 0):
                    return web.json_response({'error': 'срок турнира истёк'}, status=400, headers=CORS)
            amount = tdata.get('amountPerPerson', 0)
            payload = f"cta:{user_id}:{tournament_id}:{my_clan_id}"
            if len(payload.encode('utf-8')) > 128:
                return web.json_response({'error': 'internal: payload too long'}, status=500, headers=CORS)
            link = await bot.create_invoice_link(
                title="Принять турнир клана",
                description=f"Твой взнос как принимающего капитана — {amount}⭐",
                payload=payload,
                currency="XTR",
                prices=[LabeledPrice(label="Tournament stake", amount=amount)],
                provider_token="",
            )
            return web.json_response({'link': link}, headers=CORS)

    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    return web.json_response({'error': 'unknown'}, status=400, headers=CORS)


async def health(request):
    return web.json_response({'ok': True}, headers=CORS)


ONLINE_WINDOW_MS = 5 * 60 * 1000
_ONLINE_SEEN = {}  # pid -> время последнего /actions или /sync (мс), см. online_count

# Общий кэш всего leaderboard для экранов, где он нужен целиком (биржа рефералов,
# поиск игроков для клана, список кланов). Каждое полное чтение — ~1.2 МБ трафика
# Firebase, а экраны открывают многие игроки подряд.
_LB_CACHE = {'ts': 0, 'data': None}

# Кэш текущей погоды — только для значка "Штормовой торговец" (узнать, была ли продажа
# в дождь/шторм), не для цен (у тех свой расчёт в get_market_prices). TTL короткий,
# но продажи случаются намного чаще, чем раз в 15с — без кэша это было бы лишнее
# чтение weather.json на КАЖДУЮ продажу.
_WEATHER_ID_CACHE = {'ts': 0, 'id': None}


async def get_current_weather_id_cached(max_age_ms=15000):
    now_ms = int(time_module.time() * 1000)
    if _WEATHER_ID_CACHE['id'] is None or now_ms - _WEATHER_ID_CACHE['ts'] > max_age_ms:
        import aiohttp
        base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/weather.json{FB_AUTH}") as r:
                    w = await r.json()
            wid = w.get('id') if isinstance(w, dict) and w.get('endsAt', 0) > now_ms else 'sunny'
        except Exception:
            wid = _WEATHER_ID_CACHE['id'] or 'sunny'
        _WEATHER_ID_CACHE.update(ts=now_ms, id=wid)
    return _WEATHER_ID_CACHE['id']


async def get_leaderboard_cached(session, base, max_age_ms=60000):
    now_ms = int(time_module.time() * 1000)
    if _LB_CACHE['data'] is None or now_ms - _LB_CACHE['ts'] > max_age_ms:
        async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
            data = await resp.json()
        _LB_CACHE.update(ts=now_ms, data=data or {})
    return _LB_CACHE['data']  # окно "онлайн" — 5 минут с последнего /actions (leaderboard.ts)


async def online_count(request):
    """
    Считает игроков онлайн по leaderboard/*/ts — это поле уже пишет сервер на каждый
    /actions (см. patch leaderboard/{pid} чуть выше по файлу), отдельного presence-узла
    заводить не нужно. Отдаём только число, не список игроков — публичный эндпоинт,
    без CORS-рисков утечки чьих-то данных.
    """
    if request.method == 'OPTIONS':
        return web.json_response({}, headers=CORS)
    # Раньше здесь каждый раз скачивался ВЕСЬ leaderboard (~1.2 МБ), а вкладка «Настройки»
    # дёргала этот эндпоинт при каждой перерисовке — дважды в секунду, пока игрок на ней.
    # Это и был основной расход трафика Firebase (подтверждено 06.10.2026). Теперь считаем
    # по памяти процесса: _ONLINE_SEEN обновляется на каждом /actions и /sync. После
    # рестарта бота цифра 5 минут «набирается» заново — это нормально.
    now_ms = int(time_module.time() * 1000)
    for k in [k for k, ts in _ONLINE_SEEN.items() if now_ms - ts > ONLINE_WINDOW_MS]:
        _ONLINE_SEEN.pop(k, None)
    return web.json_response({'ok': True, 'online': len(_ONLINE_SEEN)}, headers=CORS)


async def referral_market_list(request):
    """
    Биржа рефералов — список игроков, зашедших БЕЗ реферальной ссылки (значит их ещё
    можно "купить"). Показывает ник и базовую статистику, чтобы покупатель мог выбрать
    конкретного, а не тыкать вслепую.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user_id = json.loads(verified.get('user', '{}')).get('id')
    except Exception:
        real_user_id = None
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            players = await get_leaderboard_cached(session, base)
            async with session.get(f"{base}/referrals/used.json{FB_AUTH}") as resp2:
                used = await resp2.json()
            async with session.get(f"{base}/banned.json{FB_AUTH}") as resp3:
                banned = await resp3.json()
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    used = used or {}
    banned = banned or {}
    players = players or {}
    result = []
    list_now_ms = int(time_module.time() * 1000)
    for v in players.values():
        uid = v.get('userId')
        if not uid or uid == real_user_id:
            continue
        ref_of = used.get(str(uid))
        if ref_of and not is_ban_active(banned.get(str(ref_of)), list_now_ms):
            continue  # уже есть реферер — не продаётся. С 08.11: реферер забанен → игрок снова свободен
        if str(ref_of) == str(real_user_id):
            continue
        if banned.get(str(uid)):
            continue  # забаненный игрок — не продаётся
        username = v.get('username') or ''
        if not username:
            continue  # без ника не на что смотреть покупателю
        result.append({
            'uid': uid,
            'username': username,
            'totalEarned': v.get('totalEarned', 0),
            'caught': v.get('caught', 0),
            'lastSeen': v.get('ts', 0),
        })
    result.sort(key=lambda p: p['lastSeen'], reverse=True)
    return web.json_response({'ok': True, 'players': result[:50], 'price': REFERRAL_MARKET_PRICE}, headers=CORS)


async def clear_pending_boosts(request):
    """
    Удаляет pending_boosts/{pid} ПОСЛЕ того, как клиент их применил (см. checkPendingBoosts()
    в index.html). Раньше клиент делал это сам через firebaseDB.ref(...).remove() напрямую —
    если Firebase Rules закрывают этот путь от прямой записи клиентом (а он в списке
    "таймеры бонусов", закрытых при последнем ужесточении Rules), .remove() молча
    проваливается: узел остаётся в базе, и при КАЖДОМ следующем заходе в игру та же самая
    старая запись читается и применяется заново — отсюда повторяющееся "Вся упаковка
    завершена мгновенно!" при каждом входе. У сервера есть FB_AUTH (полный доступ), Rules
    ему не помеха — поэтому удаление теперь делает он, а не клиент.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user_id = json.loads(verified.get('user', '{}')).get('id')
    except Exception:
        real_user_id = None
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            await session.delete(f"{base}/pending_boosts/{pid}.json{FB_AUTH}")
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)
    return web.json_response({'ok': True}, headers=CORS)


async def clear_pending_knives(request):
    """
    Удаляет pending_knives/{pid} ПОСЛЕ того, как клиент применил ножи к knifeByLoc (см.
    checkPendingKnives() в index.html) — зеркалит clear_pending_boosts выше по той же
    причине: knifeByLoc клиент пишет напрямую, и если удаление узла Rules когда-нибудь
    закроют для клиента, лучше сразу делать это сервером (у него FB_AUTH), чем поймать
    повторное начисление при каждом новом входе.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user_id = json.loads(verified.get('user', '{}')).get('id')
    except Exception:
        real_user_id = None
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            await session.delete(f"{base}/pending_knives/{pid}.json{FB_AUTH}")
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)
    return web.json_response({'ok': True}, headers=CORS)


# TTL-кэш готового топ-10 турнирной таблицы — см. tournament_top() ниже. Защищает от
# повторного полного чтения leaderboard, если много игроков открывают вкладку "Лидеры"
# почти одновременно (а пока турнир активен, это постоянная ситуация).
_TOURNAMENT_TOP_CACHE = {"ts": 0, "data": None}

# 08.11: стартовая сумма турнира недели для тех, кого не было в leaderboard на старте.
# Повод — забаненный ID 6860481923: /ban удалил его запись из leaderboard, на старте турнира
# baseline для него не записался, потом бот сам начислил ему бонус и заново создал запись —
# и турнир засчитал «Заработано» за ВСЁ время (67 201) как прирост за неделю → 1-е место.
# Теперь перед записью в leaderboard бот проверяет: если турнир идёт, а у игрока нет baseline —
# пишет baseline = totalEarned ДО этого начисления. Новички получают 0, как и раньше.
# Список pid с baseline держим в памяти (читается один раз за турнир через ?shallow=true —
# это только ключи), состояние турнира перечитываем раз в 5 мин тремя маленькими чтениями.
_TOURN_BASE_CACHE = {"checkedAt": 0, "startedAt": None, "active": False, "endsAt": 0, "pids": set()}
TOURN_BASE_CHECK_MS = 300000


async def tournament_baseline_ensure(session, base, pid, prev_total):
    """Записывает tournament/baseline/{pid} = prev_total, если турнир недели идёт, а baseline
    у игрока нет. Сбой — только в лог: запись в лидерборд и сам запрос игрока не ломаем."""
    try:
        c = _TOURN_BASE_CACHE
        now_ms = int(time_module.time() * 1000)
        if now_ms - c["checkedAt"] > TOURN_BASE_CHECK_MS:
            c["checkedAt"] = now_ms
            vals = {}
            for f in ("active", "startedAt", "endsAt"):
                async with session.get(f"{base}/tournament/{f}.json{FB_AUTH}") as r:
                    vals[f] = await r.json() if r.status == 200 else None
            c["active"] = bool(vals.get("active"))
            c["endsAt"] = int(vals.get("endsAt") or 0)
            started = vals.get("startedAt")
            if c["active"] and started and started != c["startedAt"]:
                async with session.get(f"{base}/tournament/baseline.json{FB_AUTH and FB_AUTH + '&' or '?'}shallow=true") as r:
                    keys = await r.json() if r.status == 200 else None
                if isinstance(keys, dict):
                    c["pids"] = set(keys.keys())
                    c["startedAt"] = started
                else:
                    c["checkedAt"] = 0  # не прочиталось — попробуем в следующий раз
                    return
        if not c["active"] or now_ms >= c["endsAt"] or c["startedAt"] is None:
            return
        if pid in c["pids"]:
            return
        c["pids"].add(pid)
        await session.patch(f"{base}/tournament.json{FB_AUTH}", json={f"baseline/{pid}": round(float(prev_total or 0))})
        print(f"[tournament_baseline_ensure] {pid}: baseline {round(float(prev_total or 0))}")
    except Exception as e:
        print(f"[tournament_baseline_ensure] {pid}: {e}")


async def tournament_drop_banned(rows, uid_of, need):
    """08.11: забаненные не участвуют в турнире недели (ни в рейтинге, ни в итогах и призах).
    rows уже отсортированы; проверяем по порядку (user_is_banned с кэшем 10 мин), пока не наберём need."""
    out = []
    for row in rows:
        uid = uid_of(row)
        if uid and await user_is_banned(uid):
            continue
        out.append(row)
        if len(out) >= need:
            break
    return out
TOURNAMENT_TOP_CACHE_TTL_MS = 1800000  # 30 минут (с 31.10, было 5) — каждое обновление читает весь leaderboard (~1 МБ), это 36% трафика бота


async def tournament_top(request):
    """
    Топ-10 турнирной таблицы (прирост totalEarned с начала турнира) — считается здесь,
    на сервере, вместо того чтобы КАЖДЫЙ клиент тянул к себе весь leaderboard (5600+
    записей) только ради этого списка из 10 строк. Раньше index.html делал это сам
    через firebaseDB.ref('leaderboard').once('value') при каждом открытии вкладки
    "Лидеры", пока активен турнир (а он активен почти всегда) — это оказалось ОСНОВНЫМ
    источником трафика (Downloads) в Firebase, в разы больше всего остального вместе
    взятого (113 ГБ/мес при ~5600 игроках). Та же логика уже была у /tournamentstats
    (админ-команда) — здесь просто то же самое, но отдаётся игровому клиенту и с
    коротким TTL-кэшем, чтобы не читать leaderboard целиком на каждый запрос.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)

    now_ms = int(time_module.time() * 1000)
    cached = _TOURNAMENT_TOP_CACHE.get("data")
    # Кэш на 30 мин только пока турнир идёт и не кончился; «турнира нет» — по-старому 5 мин,
    # чтобы новый турнир появился во вкладке быстро.
    ttl = TOURNAMENT_TOP_CACHE_TTL_MS if (cached or {}).get('active') else 300000
    if cached is not None and cached.get('active') and now_ms >= cached.get('endsAt', 0):
        cached = None
    if cached is not None and (now_ms - _TOURNAMENT_TOP_CACHE.get("ts", 0)) < ttl:
        return web.json_response(cached, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/tournament.json{FB_AUTH}") as resp:
                tourn = await resp.json()
            tourn = tourn or {}
            active = bool(tourn.get('active')) and tourn.get('endsAt', 0) > now_ms
            result = {'ok': True, 'active': active, 'endsAt': tourn.get('endsAt', 0), 'top': []}

            if active:
                baseline = tourn.get('baseline') or {}
                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                    lb = await resp.json()
                lb = lb or {}
                entries = []
                for pid, v in lb.items():
                    if not isinstance(v, dict) or not v.get('userId'):
                        continue
                    delta = (v.get('totalEarned', 0) or 0) - (baseline.get(pid, 0) or 0)
                    if delta > 0:
                        entries.append({
                            'id': pid,
                            'playerName': v.get('playerName', ''),
                            'firstName': v.get('firstName', ''),
                            'username': v.get('username', ''),
                            'num': v.get('num'),
                            'premiumUntil': v.get('premiumUntil', 0),
                            'delta': delta,
                        })
                entries.sort(key=lambda e: e['delta'], reverse=True)
                result['top'] = await tournament_drop_banned(entries, lambda e: str(e['id'])[3:] if str(e['id']).startswith('tg_') else None, 10)

            _TOURNAMENT_TOP_CACHE["data"] = result
            _TOURNAMENT_TOP_CACHE["ts"] = now_ms
            return web.json_response(result, headers=CORS)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)


async def social_tasks_list(request):
    """
    Список активных «социальных» заданий (вступи в группу рекламодателя за монеты) —
    показывает игроку, что ещё не подтверждено на его аккаунте.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user_id = json.loads(verified.get('user', '{}')).get('id')
    except Exception:
        real_user_id = None
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/social_tasks.json{FB_AUTH}") as resp:
                tasks = await resp.json()
            async with session.get(f"{base}/saves/{pid}/socialClaimed.json{FB_AUTH}") as resp2:
                claimed = await resp2.json()
            async with session.get(f"{base}/social_claimed/{pid}.json{FB_AUTH}") as resp3:
                claimed_srv = await resp3.json()
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    tasks = tasks or {}
    claimed = dict(claimed) if isinstance(claimed, dict) else {}
    if isinstance(claimed_srv, dict):
        claimed.update(claimed_srv)
    result = []
    # Сортируем по task_id (в нём зашит unix-таймстамп создания: task_<ts>) по убыванию —
    # самое новое задание должно быть ПЕРВЫМ в списке, отодвигая старые вниз. Раньше
    # порядок был "как отдал Firebase" — это фактически по возрастанию ts (старые сверху),
    # и новое задание всегда попадало в конец списка, а не в начало, как хотелось.
    now_ms = int(time_module.time() * 1000)
    for task_id, t in sorted(tasks.items(), key=lambda kv: kv[0], reverse=True):
        if not isinstance(t, dict) or not t.get('active'):
            continue
        # Истёкшее задание (expires_at в прошлом) не показываем — не трогаем active в
        # Firebase, т.к. /listsocial должен по-прежнему видеть его и отличать от удалённых.
        if t.get('expires_at') and now_ms >= t.get('expires_at'):
            continue
        result.append({
            'id': task_id,
            'label': t.get('label', 'Задание'),
            'link': t.get('link', ''),
            'reward': t.get('reward', 0),
            'claimed': bool(claimed.get(task_id)),
        })
    return web.json_response({'ok': True, 'tasks': result}, headers=CORS)


async def claim_server_flag(session, url, value):
    """Ставит флаг в закрытом узле (social_claimed/…, ad_cooldown/…) ровно один раз: True — поставили мы,
    False — флаг уже стоял (или его поставил параллельный запрос). Узлы закрыты правилами (корень
    .write: false) — в отличие от полей saves/{pid}, которые игрок может переписать сам."""
    for _ in range(6):
        async with session.get(url, headers={"X-Firebase-ETag": "true"}) as r:
            etag = r.headers.get("ETag")
            cur = await r.json()
        if cur:
            return False
        async with session.put(url, json=value, headers={"If-Match": etag} if etag else {}) as w:
            if w.status == 412:
                continue
            if w.status not in (200, 204):
                raise RuntimeError(f"flag PUT {w.status}")
            return True
    raise RuntimeError('flag: too many conflicts')


async def claim_social_task(request):
    """
    Подтверждение выполнения социального задания — сервер сам проверяет через Telegram API,
    что игрок реально состоит в группе (getChatMember), а не просто верит клику "Подтвердить".
    Бот должен быть добавлен в группу рекламодателя, иначе проверка технически невозможна.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user_id = json.loads(verified.get('user', '{}')).get('id')
    except Exception:
        real_user_id = None
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    if await user_is_banned(real_user_id):
        return banned_response()

    task_id = str(data.get('task_id', '')).strip()
    if not task_id or not _re_traffic.fullmatch(r'[A-Za-z0-9_\-]{1,64}', task_id):
        return web.json_response({'error': 'invalid task'}, status=400, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/social_tasks/{task_id}.json{FB_AUTH}") as resp:
                task = await resp.json()
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    if not task or not isinstance(task, dict) or not task.get('active'):
        return web.json_response({'error': 'задание не найдено или неактивно'}, status=400, headers=CORS)
    if task.get('expires_at') and int(time_module.time() * 1000) >= task.get('expires_at'):
        return web.json_response({'error': 'срок действия задания истёк'}, status=400, headers=CORS)

    # Отметка «уже получено» раньше жила только в saves/{pid}/socialClaimed — а saves открыт игроку
    # на запись, и её можно было стереть и забрать награду снова (задания-ссылки — без всякой
    # проверки, бесконечно). С 08.10.2026 главная отметка — закрытый узел social_claimed/{pid}/{task}.
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/socialClaimed/{task_id}.json{FB_AUTH}") as resp:
                already = await resp.json()
            if not already:
                async with session.get(f"{base}/social_claimed/{pid}/{task_id}.json{FB_AUTH}") as resp:
                    already = await resp.json()
    except Exception as e:
        return web.json_response({'error': f'не удалось проверить: {e}'}, status=500, headers=CORS)
    if already:
        return web.json_response({'error': 'уже получено'}, status=400, headers=CORS)

    chat_id = task.get('chat_id')
    if task.get('type') == 'link':
        # Без проверки — считаем сам факт клика "Забрать" достаточным. Защита от
        # повторного клейма (socialClaimed) ниже точно такая же, как у остальных типов.
        pass
    elif task.get('type') == 'bot':
        # Задание за переход в бота-партнёра — проверяем через ЕГО API, не через getChatMember
        # (для ботов этот метод Telegram недоступен в принципе, только для групп/каналов).
        verify_url = task.get('verify_url')
        verify_key = task.get('verify_key')
        if not verify_url:
            return web.json_response({'error': 'задание настроено некорректно'}, status=400, headers=CORS)
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(verify_url, params={'apiKey': verify_key, 'telegramId': real_user_id}) as resp:
                    result = await resp.json()
        except Exception as e:
            return web.json_response({'error': f'не удалось проверить у партнёра: {e}'}, status=400, headers=CORS)
        if not isinstance(result, dict) or not result.get('completed'):
            return web.json_response({'error': 'задание пока не выполнено у партнёра'}, status=400, headers=CORS)
    else:
        try:
            member = await bot.get_chat_member(chat_id, real_user_id)
            if member.status in ('left', 'kicked'):
                return web.json_response({'error': 'не в группе'}, status=400, headers=CORS)
        except Exception as e:
            return web.json_response({'error': f'не удалось проверить вступление: {e}'}, status=400, headers=CORS)

    reward = float(task.get('reward', 0))
    saves_url = f"{base}/saves/{pid}.json{FB_AUTH}"
    try:
        async with aiohttp.ClientSession() as session:
            # Сначала ставим закрытую отметку — кто её поставил, тот и получает награду (один раз).
            if not await claim_server_flag(session, f"{base}/social_claimed/{pid}/{task_id}.json{FB_AUTH}",
                                           int(time_module.time() * 1000)):
                return web.json_response({'error': 'уже получено'}, status=400, headers=CORS)
            for attempt in range(6):
                async with session.get(saves_url, headers={"X-Firebase-ETag": "true"}) as resp:
                    etag = resp.headers.get("ETag")
                    sv = await resp.json()
                sv = sv or {}
                # Перепроверяем "уже получено" на СВЕЖИХ данных на каждой попытке — та же
                # защита, что и в lottery_spin: если конкурентный клик уже засчитал задание
                # между попытками, повтор это увидит и честно откажет, а не даст дубль.
                claimed = sv.get('socialClaimed') or {}
                if isinstance(claimed, dict) and claimed.get(task_id):
                    return web.json_response({'error': 'уже получено'}, status=400, headers=CORS)

                merged = dict(sv)
                merged['coins'] = round((float(sv.get('coins', 0) or 0) + reward) * 100) / 100
                merged['totalEarned'] = round((float(sv.get('totalEarned', 0) or 0) + reward) * 100) / 100
                new_claimed = dict(claimed) if isinstance(claimed, dict) else {}
                new_claimed[task_id] = True
                merged['socialClaimed'] = new_claimed

                headers = {"If-Match": etag} if etag else {}
                async with session.put(saves_url, json=merged, headers=headers) as put_resp:
                    if put_resp.status == 412:
                        continue
                    if put_resp.status not in (200, 204):
                        raise RuntimeError(f'saves PUT failed: {put_resp.status}')
                    break
            else:
                raise RuntimeError('internal: too many conflicts')
    except Exception as e:
        # Награда не записалась — снимаем закрытую отметку, чтобы игрок мог повторить.
        try:
            async with aiohttp.ClientSession() as session:
                await session.delete(f"{base}/social_claimed/{pid}/{task_id}.json{FB_AUTH}")
        except Exception as e2:
            print(f"[claim_social_task] {pid} {task_id}: rollback failed: {e2}")
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    return web.json_response({'ok': True, 'reward': reward}, headers=CORS)


def _clan_members_list(members_dict):
    """Превращает словарь clans/{id}/members в отсортированный список для фронта — капитан первым."""
    result = []
    for mpid, m in (members_dict or {}).items():
        if not isinstance(m, dict):
            continue
        result.append({
            'pid': mpid,
            'userId': m.get('userId'),
            'name': m.get('name', ''),
            'username': m.get('username', ''),
            'role': m.get('role', 'member'),
            'joinedAt': m.get('joinedAt', 0),
        })
    result.sort(key=lambda x: (0 if x['role'] == 'captain' else 1, x['joinedAt']))
    return result


def _clan_public(clan_id, clan_data, real_user_id):
    """Единое представление клана для ответов /clan_status, /clan_create, /clan_invite_respond."""
    members = clan_data.get('members') or {}
    return {
        'id': clan_id,
        'name': clan_data.get('name', ''),
        'membersCount': clan_data.get('membersCount', len(members) or 1),
        'maxMembers': clan_data.get('maxMembers', 2),
        'captainId': clan_data.get('captainId'),
        'isCaptain': clan_data.get('captainId') == real_user_id,
        'createdAt': clan_data.get('createdAt', 0),
        'members': _clan_members_list(members),
        'level': clan_data.get('level', 1),
    }


def _display_handle(real_user, sv=None):
    """Ник для показа другому игроку (чтобы можно было написать в личку) — @username в приоритете,
    иначе playerName/first_name, иначе просто id."""
    username = (real_user or {}).get('username')
    if username:
        return f"@{username}"
    player_name = (sv or {}).get('playerName')
    if player_name:
        return player_name
    first_name = (real_user or {}).get('first_name')
    if first_name:
        return first_name
    return f"ID:{(real_user or {}).get('id', '?')}"


async def _tournament_player_name(session, base, pid, from_user):
    """
    Игровой ник участника турнира для поля 'name' в participantsA/participantsB.
    Раньше сюда писали телеграм username/first_name (message.from_user) — из-за этого
    в карточке турнира имя и @username всегда совпадали, хотя игрок мог задать себе
    другое имя в игре. Теперь берём именно то имя, которое игрок сам указал в игре
    (saves/{pid}.playerName, та же логика, что и в _display_handle/clan_create), и
    только если его нет — падаем обратно на телеграм username/first_name/id.
    """
    player_name = None
    try:
        async with session.get(f"{base}/saves/{pid}/playerName.json{FB_AUTH}") as resp:
            player_name = await resp.json()
    except Exception:
        player_name = None
    if isinstance(player_name, str) and player_name.strip():
        return player_name.strip()
    fallback_id = pid.replace('tg_', '') if pid else (from_user.id if from_user else '?')
    return (from_user.username if from_user else None) or (from_user.first_name if from_user else None) or f"Игрок {fallback_id}"


async def _next_tournament_number(session, base):
    """
    Сквозная нумерация турниров через одиночный счётчик clan_tournament_seq — атомарно
    в той же манере ETag/If-Match+retry, что и остальные денежные операции в файле
    (настоящей Firebase-транзакции через REST API не делаем, но при ожидаемо низкой
    конкуренции на тестах ретраи с ETag дают тот же результат).
    """
    seq_url = f"{base}/clan_tournament_seq.json{FB_AUTH}"
    for _ in range(6):
        async with session.get(seq_url, headers={"X-Firebase-ETag": "true"}) as resp:
            etag = resp.headers.get("ETag")
            cur = await resp.json()
        cur = int(cur or 0)
        new_val = cur + 1
        headers = {"If-Match": etag} if etag else {}
        async with session.put(seq_url, json=new_val, headers=headers) as put_resp:
            if put_resp.status == 412:
                continue
            if put_resp.status in (200, 204):
                return new_val
            return None
    return None


TOURNAMENT_TAUNTS = [
    {'ru': "⚔️ Капитан клана «{clan}» бросил вызов всем — на кону {amount}⭐ с человека! Дайте им отпор!",
     'en': "⚔️ The captain of clan «{clan}» has challenged everyone — {amount}⭐ per player is on the line! Show them what you've got!"},
    {'ru': "🔥 «{clan}» решили, что им нет равных, и выставили {amount}⭐. Покажите, кто здесь главный!",
     'en': "🔥 «{clan}» think nobody can touch them and put up {amount}⭐. Show them who's really in charge!"},
    {'ru': "😤 Куда они лезут?! Капитан «{clan}» открыл турнир на {amount}⭐ — самое время их осадить.",
     'en': "😤 Who do they think they are?! The captain of «{clan}» opened a {amount}⭐ tournament — time to put them in their place."},
    {'ru': "💥 «{clan}» бросают перчатку всем кланам разом — {amount}⭐ на кону. Стоит их порвать!",
     'en': "💥 «{clan}» just threw down the gauntlet to every clan at once — {amount}⭐ on the line. Someone should tear them apart!"},
    {'ru': "🛡 Новый турнир от «{clan}» — ставка {amount}⭐ с человека. Кто-нибудь готов ответить?",
     'en': "🛡 New tournament from «{clan}» — a {amount}⭐ stake per player. Anyone brave enough to answer?"},
    {'ru': "⚡ «{clan}» жаждут лёгкой славы и выставили {amount}⭐. Не дайте им уйти с победой без боя!",
     'en': "⚡ «{clan}» are hungry for easy glory and put up {amount}⭐. Don't let them win without a fight!"},
    {'ru': "🎯 «{clan}» открыли счёт на {amount}⭐ и ждут соперника. Слабо принять вызов?",
     'en': "🎯 «{clan}» opened a {amount}⭐ pot and are waiting for an opponent. Too scared to accept?"},
    {'ru': "👀 Все смотрят на «{clan}» — они выставили {amount}⭐ и очень в себе уверены. А вы?",
     'en': "👀 Everyone's watching «{clan}» — they put up {amount}⭐ and they're feeling very sure of themselves. Are you?"},
    {'ru': "🏆 «{clan}» готовы драться за {amount}⭐ с человека. Найдётся клан, который их остудит?",
     'en': "🏆 «{clan}» are ready to fight for {amount}⭐ per player. Is there a clan out there to cool them down?"},
]


async def _notify_new_open_tournament(session, base, t):
    """
    Турнир опубликован (funding -> open) — «клич» ВООБЩЕ ВСЕМ зарегистрированным игрокам,
    КРОМЕ клана-инициатора: провокационное уведомление в духе «дайте им отпор», чтобы
    игрок открыл вкладку «Клан», увидел турнир в общем списке и, может, принял вызов —
    а для тех, кто ещё не в клане, это заодно и
    тизер самой клановой системы: пусть видят, что где-то там уже идёт битва за звёзды.
    Участников клана-инициатора не трогаем — они уже получили другое уведомление
    («ваш капитан создал турнир, скинься») в момент оплаты первого взноса.
    Раньше рассылалось только участникам ДРУГИХ кланов (через /clans.json) — пока клановая
    фича была доступна единицам тестеров, «другие кланы» были почти пусты, и клич до всех остальных
    игроков просто не доходил (см. разбор с админом — то самое «уведомление приходит
    только тем, кто в клане»). Теперь сначала обходим клановых игроков (как раньше — они
    могут сразу принять вызов), а следом добираем ВСЕХ остальных из leaderboard, кого ещё
    не задели — ровно та же схема рассылки, что и в /broadcast.
    Best-effort: падение здесь не должно мешать самой публикации турнира — вызывающий
    код это гарантирует (см. _fixate_tournament).
    """
    import random
    init_clan_id = t.get('initiatorClanId')
    init_clan_name = t.get('initiatorClanName', '?')
    amount = t.get('amountPerPerson', 0)
    taunt = random.choice(TOURNAMENT_TAUNTS)
    keyboard = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
    ]])

    async def _send_taunt(pid_m, uid):
        lang = await _player_lang(session, base, pid_m)
        text = taunt[lang].format(clan=init_clan_name, amount=amount)
        try:
            await bot.send_message(uid, text, reply_markup=keyboard)
        except Exception:
            pass
        await asyncio.sleep(0.05)

    # Сначала — участники ДРУГИХ кланов (кроме инициатора). already_notified защищает
    # второй проход по leaderboard от повторной отправки этим же людям.
    already_notified = set()
    init_clan_members = set()
    try:
        async with session.get(f"{base}/clans.json{FB_AUTH}") as resp:
            all_clans = await resp.json()
    except Exception:
        all_clans = None
    all_clans = all_clans or {}
    if isinstance(all_clans.get(init_clan_id), dict):
        init_clan_members = set((all_clans[init_clan_id].get('members') or {}).keys())
    for cid, c in all_clans.items():
        if cid == init_clan_id or not isinstance(c, dict):
            continue
        members = c.get('members') or {}
        for pid_m, m in members.items():
            if not isinstance(m, dict):
                continue
            uid = m.get('userId')
            if not uid:
                continue
            already_notified.add(pid_m)
            await _send_taunt(pid_m, uid)

    # Теперь добираем ВСЕХ остальных зарегистрированных игроков (включая тех, кто вообще
    # не в клане) — та же логика прохода по leaderboard.json, что в /broadcast.
    try:
        async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
            all_players = await resp.json()
    except Exception:
        return
    all_players = all_players or {}
    for pid_m, v in all_players.items():
        if pid_m in already_notified or pid_m in init_clan_members:
            continue
        if not isinstance(v, dict):
            continue
        uid = v.get('userId')
        if not uid:
            continue
        await _send_taunt(pid_m, uid)


async def _fixate_tournament(session, base, tournament_id):
    """
    Переводит турнир funding -> open: фиксирует requiredCount по факту оплативших,
    присваивает сквозной номер и публикует в общий список на 7 дней. Используется и
    вручную (капитан жмёт «Зафиксировать сейчас» раньше срока), и автоматически фоновой
    задачей clan_tournament_loop по истечении 6-часового окна сбора. Возвращает свежие
    данные турнира при успехе, иначе None (турнир уже не в funding — гонка или не найден).
    """
    url = f"{base}/clan_tournaments/{tournament_id}.json{FB_AUTH}"
    for _ in range(6):
        async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
            etag = resp.headers.get("ETag")
            t = await resp.json()
        if not isinstance(t, dict) or t.get('status') != 'funding':
            return None
        participants = t.get('participantsA') or {}
        if not participants:
            # При текущей конструкции (запись создаётся только вместе с первым же
            # оплаченным взносом капитана) это не должно происходить — подстраховка.
            return None
        number = await _next_tournament_number(session, base)
        if number is None:
            return None
        now_ms = int(time_module.time() * 1000)
        t['status'] = 'open'
        t['requiredCount'] = len(participants)
        t['number'] = number
        t['publishedAt'] = now_ms
        t['listExpiresAt'] = now_ms + 7 * 24 * 3600 * 1000
        headers = {"If-Match": etag} if etag else {}
        async with session.put(url, json=t, headers=headers) as put_resp:
            if put_resp.status == 412:
                continue
            if put_resp.status in (200, 204):
                try:
                    await _notify_new_open_tournament(session, base, t)
                except Exception:
                    pass
                return t
            return None
    return None


_CLAN_TOURNAMENTS_CACHE = {'ts': 0, 'data': None}
CLAN_TOURNAMENTS_CACHE_TTL_MS = 30000


async def _clan_unresolved_tournament_info(session, base, clan_id, cached=False):
    """
    Защита ставок в клановых турнирах: капитан не может ни распустить клан, ни выгнать
    конкретного участника, пока у клана есть незавершённый турнир (funding/open/matching/
    running — то есть банк ещё не выплачен и не возвращён). Возвращает (has_unresolved,
    paid_pids, summary): has_unresolved — есть ли у клана вообще такой турнир (для disband —
    неважно, чей именно взнос, важно что деньги клана в игре); paid_pids — множество pid
    участников ИМЕННО ЭТОГО клана с оплаченным взносом хоть в одном таком турнире (для
    точечной защиты при kick конкретного игрока); summary — компактная сводка самого
    «актуального» из этих турниров (приоритет running > matching > open > funding, плюс
    поле activeCount — сколько их всего сейчас у клана, лимита на число одновременных
    турниров с соперником больше нет) для баннера на главном экране, см. использование
    в /clan_status; None, если таких нет.
    settled/expired не защищены — там банк уже посчитан либо подлежит ручному возврату,
    роспуск/удаление больше ничего не портит.
    """
    if not clan_id:
        return False, set(), None
    # cached=True — только для показа в /clan_status (его каждый игрок клана зовёт раз в минуту,
    # и весь clan_tournaments качался ~6 800 раз в сутки). Проверки перед роспуском/исключением
    # и всё денежное читают свежие данные (cached=False).
    now_ms = int(time_module.time() * 1000)
    if cached and _CLAN_TOURNAMENTS_CACHE['data'] is not None \
            and now_ms - _CLAN_TOURNAMENTS_CACHE['ts'] < CLAN_TOURNAMENTS_CACHE_TTL_MS:
        all_t = _CLAN_TOURNAMENTS_CACHE['data']
    else:
        async with session.get(f"{base}/clan_tournaments.json{FB_AUTH}") as resp:
            all_t = await resp.json()
        all_t = all_t or {}
        _CLAN_TOURNAMENTS_CACHE.update(ts=now_ms, data=all_t)
    has_unresolved = False
    paid_pids = set()
    active_count = 0
    status_priority = {'running': 0, 'matching': 1, 'open': 2, 'funding': 3}
    deadline_field = {'funding': 'fundingDeadline', 'open': 'listExpiresAt', 'matching': 'matchingDeadline', 'running': 'matchEndsAt'}
    best_tid, best_t = None, None
    for tid, t in all_t.items():
        if not isinstance(t, dict) or t.get('status') in ('settled', 'expired'):
            continue
        is_initiator = t.get('initiatorClanId') == clan_id
        is_acceptor = t.get('acceptedByClanId') == clan_id
        if not is_initiator and not is_acceptor:
            continue
        has_unresolved = True
        active_count += 1
        participants = t.get('participantsA') if is_initiator else t.get('participantsB')
        paid_pids.update((participants or {}).keys())
        if best_t is None or status_priority.get(t.get('status'), 9) < status_priority.get(best_t.get('status'), 9):
            best_tid, best_t = tid, t
    summary = None
    if best_t is not None:
        status = best_t.get('status')
        is_initiator = best_t.get('initiatorClanId') == clan_id
        summary = {
            'id': best_tid,
            'status': status,
            'number': best_t.get('number'),
            'deadline': best_t.get(deadline_field.get(status), 0),
            'opponentClanName': (best_t.get('acceptedByClanName') if is_initiator else best_t.get('initiatorClanName')) or None,
            # Сколько всего одновременных незавершённых турниров у клана — раньше всегда
            # было 0 или 1 (один активный матч на клан), теперь лимита нет, и баннер должен
            # уметь показать "+N", а не молча прятать остальные гонки за приоритетом.
            'activeCount': active_count,
        }
        if status == 'running':
            # Живой счёт для баннера на главном экране — myScore/oppScore уже с точки
            # зрения ЭТОГО клана (не A/B), чтобы фронту не нужно было знать про
            # initiator/acceptor и самому решать, кто "мы".
            try:
                live = await _tournament_live_catches(session, base, best_t)
                participants_a = best_t.get('participantsA') or {}
                participants_b = best_t.get('participantsB') or {}
                score_a = sum(live.get(p, 0) for p in participants_a.keys())
                score_b = sum(live.get(p, 0) for p in participants_b.keys())
                summary['myScore'] = score_a if is_initiator else score_b
                summary['oppScore'] = score_b if is_initiator else score_a
            except Exception:
                pass
    return has_unresolved, paid_pids, summary


async def _start_tournament_race(session, base, tournament_id):
    """
    Переводит турнир matching -> running, как только принимающая сторона полностью
    укомплектована (participantsB достиг requiredCount): берёт снэпшот caught каждого
    участника обеих команд (catchBaseline) и запускает 48-часовой таймер гонки. Вызывается
    синхронно сразу после последнего нужного взноса принимающей стороны; из фонового цикла
    вызывается ещё раз как идемпотентная подстраховка на случай, если синхронный вызов по
    какой-то причине не сработал (сам себя не запустит повторно — статус уже не matching).
    """
    url = f"{base}/clan_tournaments/{tournament_id}.json{FB_AUTH}"
    for _ in range(6):
        async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
            etag = resp.headers.get("ETag")
            tdata = await resp.json()
        if not isinstance(tdata, dict) or tdata.get('status') != 'matching':
            return None
        required = tdata.get('requiredCount', 0)
        participants_a = tdata.get('participantsA') or {}
        participants_b = tdata.get('participantsB') or {}
        if not required or len(participants_b) < required:
            return None
        all_pids = list(participants_a.keys()) + list(participants_b.keys())

        async def _fetch_caught(p):
            async with session.get(f"{base}/leaderboard/{p}/caught.json{FB_AUTH}") as r:
                v = await r.json()
                return p, (v or 0)

        results = await asyncio.gather(*[_fetch_caught(p) for p in all_pids])
        baseline = {p: v for p, v in results}
        now_ms = int(time_module.time() * 1000)
        tdata['status'] = 'running'
        tdata['matchStartedAt'] = now_ms
        tdata['matchEndsAt'] = now_ms + 48 * 3600 * 1000
        tdata['catchBaseline'] = baseline
        headers = {"If-Match": etag} if etag else {}
        async with session.put(url, json=tdata, headers=headers) as put_resp:
            if put_resp.status == 412:
                continue
            if put_resp.status not in (200, 204):
                return None
            # Уведомляем всех участников обеих команд — нет живого Telegram-апдейта ОТ
            # каждого из них в этот момент, поэтому язык берём из кэша (_player_lang),
            # а не из t() (см. её докстринг).
            init_name = tdata.get('initiatorClanName', '')
            acc_name = tdata.get('acceptedByClanName', '')
            number = tdata.get('number')
            for p in all_pids:
                m = participants_a.get(p) or participants_b.get(p) or {}
                uid = m.get('userId')
                if not uid:
                    continue
                lang = await _player_lang(session, base, p)
                text = (f"🏁 Старт! Турнир #{number} между «{init_name}» и «{acc_name}» начался — 48 часов на улов рыбы. Следи за live-счётом во вкладке «Клан»."
                        if lang == 'ru' else
                        f"🏁 Go! Tournament #{number} between «{init_name}» and «{acc_name}» has started — 48 hours to catch fish. Track the live score in the Clan tab.")
                try:
                    await bot.send_message(uid, text)
                except Exception:
                    pass
            # Опыт кланам за битву — только сейчас, когда гонка реально стартовала:
            # за отменённую битву (с ручным возвратом взносов) опыт не начисляется вовсе.
            await clan_award_tournament_start(session, base, tdata)
            return tdata
    return None


async def _expire_matching_window(session, base, tournament_id):
    """
    Переводит турнир matching -> open обратно, если принимающая сторона не успела
    собрать полный состав за 2 часа (matchingDeadline истёк, а participantsB так и не
    дотянул до requiredCount). Турнир возвращается в публичный список — listExpiresAt
    НЕ сбрасывается (это первоначальные 7 дней публикации, а не окно на этот матч),
    так что если исходное окно уже истекло тоже, турнир просто больше никому не
    покажется в /clan_tournaments_open. Тех, кто уже успел заплатить как сторона B,
    нужно вернуть вручную — их список уходит админу и в саппорт-группу. Идемпотентна:
    статус уже не matching после первого успешного вызова, повторный вызов — no-op.
    """
    url = f"{base}/clan_tournaments/{tournament_id}.json{FB_AUTH}"
    for _ in range(6):
        async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
            etag = resp.headers.get("ETag")
            tdata = await resp.json()
        if not isinstance(tdata, dict) or tdata.get('status') != 'matching':
            return None
        required = tdata.get('requiredCount', 0)
        participants_b = tdata.get('participantsB') or {}
        if required and len(participants_b) >= required:
            return None  # успел укомплектоваться — это уже не наш случай, займётся safety-net запуска
        refund_list = [
            (v.get('name', ''), v.get('username', ''), v.get('amount', 0))
            for v in participants_b.values() if isinstance(v, dict)
        ]
        failed_clan_name = tdata.get('acceptedByClanName', '')
        tdata['status'] = 'open'
        tdata.pop('acceptedByClanId', None)
        tdata.pop('acceptedByClanName', None)
        tdata.pop('acceptingCaptainId', None)
        tdata.pop('participantsB', None)
        tdata.pop('matchingDeadline', None)
        headers = {"If-Match": etag} if etag else {}
        async with session.put(url, json=tdata, headers=headers) as put_resp:
            if put_resp.status == 412:
                continue
            if put_resp.status not in (200, 204):
                return None
            if refund_list:
                lines = "\n".join(f"— {('@' + u) if u else (n or 'без имени')} — {a}⭐" for n, u, a in refund_list)
                text = (f"⏳ Окно сбора соперника (2ч) истекло для турнира #{tdata.get('number')} "
                        f"(клан-претендент «{failed_clan_name}» не успел собрать состав). "
                        f"Турнир возвращён в список. Нужен ручной возврат звёзд:\n{lines}")
                if ADMIN_ID:
                    try:
                        await bot.send_message(ADMIN_ID, text)
                    except Exception:
                        pass
                await notify_support_group(text)
            return tdata
    return None


async def _tournament_live_catches(session, base, tdata):
    """
    Живой счёт гонки: для каждого участника турнира считает улов с момента старта —
    leaderboard/{pid}/caught минус его снэпшот в catchBaseline. Используется экраном
    «Клан-Турниры», пока турнир в статусе running (и не мешает settled — там счёт просто
    покажет финальное значение на момент последнего запроса, settlement его не трогает).
    """
    baseline = tdata.get('catchBaseline') or {}
    participants_a = tdata.get('participantsA') or {}
    participants_b = tdata.get('participantsB') or {}
    all_pids = list(participants_a.keys()) + list(participants_b.keys())
    if not all_pids:
        return {}

    async def _fetch(p):
        async with session.get(f"{base}/leaderboard/{p}/caught.json{FB_AUTH}") as r:
            v = await r.json()
            return p, max(0, (v or 0) - baseline.get(p, 0))

    results = await asyncio.gather(*[_fetch(p) for p in all_pids])
    return {p: v for p, v in results}


def _tour_payer_label(v):
    """Ник для строк в списках «на ручную выплату/возврат» — @username в приоритете
    (по нему администратор ищет игрока в Telegram, чтобы отправить/вернуть звёзды),
    иначе игровое имя, иначе ID."""
    if not isinstance(v, dict):
        return '?'
    username = v.get('username')
    if username:
        return '@' + username
    return v.get('name') or f"ID:{v.get('userId')}"


# ===================== «Большая рыбалка» (индивидуальный турнир) =====================
# 50 участников, взнос 10⭐ каждый (невозвратно), банк 500⭐. Автостарт при заполнении
# всех 50 мест — 24 часа на лов, топ-3 по улову забирают фиксированные призы 225/135/90⭐
# (450 из 500 — организатору 50⭐/10%). Модель — прямая калька с клановых турниров
# (_settle_tournament/_tournament_live_catches выше): тот же catchBaseline-снэпшот и та
# же leaderboard.caught как источник живого счёта.
# 11.10.2026 (решение Саши): 25 мест вместо 50 — набор на 50 стоял с 26.09. Банк 250⭐,
# призы 115/65/50⭐ (3-е место 50⭐ — минимум, который Саша может отправить игроку; 230 из 250⭐,
# 20⭐ организатору). Действует и на набор, шедший на момент смены.
BIG_FISHING_MAX_SLOTS = 25
BIG_FISHING_ENTRY_FEE = 10  # ⭐ с человека
BIG_FISHING_PRIZES = [115, 65, 50]  # 1/2/3 место
BIG_FISHING_DURATION_MS = 24 * 3600 * 1000

# Призовой фонд «турнира недели» (общеигровой, /starttournament) — 1/2/3 место, ⭐.
# Числа те же, что в тексте рассылки при запуске турнира (см. starttournament_command) —
# вынесены в константу, чтобы автоподведение итогов (_settle_weekly_tournament) не
# дублировало их отдельным литералом.
WEEKLY_TOURNAMENT_PRIZES = [150, 100, 50]
# 19.10.2026 (решение Саши): было 250/150/100⭐.

# Курс для перевода ⭐ Stars в USD в финансовом учёте (/finance) — по факту того, что
# Саша платит, покупая звёзды для выплат (100⭐ = $1.5, поднято с 0.013 24.11 по его
# данным о реальных тратах). Это оценочная константа для бухгалтерии, а не биржевой
# курс — можно поправить, если цена звёзд у Telegram изменится.
STAR_TO_USD = 0.015

# Курс TON→USD для автоматической записи расхода на чеканку NFT в /finance (16.11) —
# такая же оценочная константа, как STAR_TO_USD: курс TON плавает, но для бухгалтерии
# достаточно ориентира, который Саша сам поправляет, когда курс заметно уходит.
TON_USD_RATE = 1.05

# In-memory кэш активного раунда — только для того, чтобы _bf_track_catch на КАЖДОМ
# /actions-запросе КАЖДОГО игрока не ходил в Firebase проверять, участвует ли он в
# турнире (это было бы лишним read на каждый тап, тот же класс проблемы, что и
# bandwidth-инцидент 15.09 у checkTournament в index.html). Обновляется синхронно в
# момент старта/финиша раунда (_big_fishing_join_atomic/_settle_big_fishing) — гонок
# нет, процесс один (Railway, один воркер). При рестарте бота восстанавливается в main().
_BF_CACHE = {"status": "none", "pids": set(), "number": None}


def _bf_cache_set(status, pids, number=None):
    _BF_CACHE["status"] = status
    _BF_CACHE["pids"] = set(pids)
    if number is not None:
        _BF_CACHE["number"] = number


def _bf_new_round(number):
    return {
        'number': number,
        'status': 'recruiting',
        'maxSlots': BIG_FISHING_MAX_SLOTS,
        'entryFee': BIG_FISHING_ENTRY_FEE,
        'participants': {},
        'createdAt': int(time_module.time() * 1000),
    }


async def _bf_track_catch(session, base, pid):
    """
    Если pid сейчас участвует в АКТИВНОМ раунде «Большой рыбалки» — отмечает момент
    времени, когда его улов только что изменился (big_fishing/current/lastCatchAt/{pid}).
    Нужно ИСКЛЮЧИТЕЛЬНО для tie-break при подведении итогов (см. _settle_big_fishing):
    при равном итоговом улове выше место получает тот, кто набрал его раньше — а
    последнее время изменения улова для игрока, чей ФИНАЛЬНЫЙ улов равен этому значению,
    и есть момент, когда он его достиг. Best-effort, дешёвая проверка через _BF_CACHE —
    см. комментарий к нему.
    """
    if _BF_CACHE.get("status") != "active" or pid not in _BF_CACHE.get("pids", ()):
        return
    try:
        await session.patch(f"{base}/big_fishing/current/lastCatchAt.json{FB_AUTH}",
                             json={pid: int(time_module.time() * 1000)})
    except Exception:
        pass


async def _big_fishing_join_atomic(session, base, user_id, username, name):
    """
    Атомарно добавляет игрока в текущий набор «Большая рыбалка» (ETag + retry — тот же
    приём, что и в _mutate_clan_members/deduct_coin_balance выше). Если это ровно 50-й
    участник — той же атомарной записью переводит раунд recruiting -> active: снимает
    catchBaseline (leaderboard/{pid}/caught на этот момент) для всех 50 и открывает
    24-часовое окно лова. Возвращает (ok, started, bf_data) — ok=False означает, что
    игрок уже участвует / набор уже полон / раунд не в наборе прямо сейчас (деньги с
    игрока Telegram уже списал — вызывающий код должен алертнуть админа на ручной возврат,
    автоматических возвратов Stars в этом боте нет нигде).
    """
    url = f"{base}/big_fishing/current.json{FB_AUTH}"
    pid = f"tg_{user_id}"
    for _ in range(6):
        async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
            etag = resp.headers.get("ETag")
            bf = await resp.json()
        if not isinstance(bf, dict):
            bf = _bf_new_round(1)
        elif bf.get('status') != 'recruiting':
            return False, False, bf

        participants = dict(bf.get('participants') or {})
        if pid in participants or len(participants) >= BIG_FISHING_MAX_SLOTS:
            return False, False, bf
        participants[pid] = {'userId': user_id, 'username': username, 'name': name,
                              'joinedAt': int(time_module.time() * 1000)}
        bf['participants'] = participants

        started = False
        if len(participants) >= BIG_FISHING_MAX_SLOTS:
            async def _fetch(p):
                async with session.get(f"{base}/leaderboard/{p}/caught.json{FB_AUTH}") as r:
                    v = await r.json()
                    return p, int(v or 0)
            results = await asyncio.gather(*[_fetch(p) for p in participants.keys()])
            now_ms = int(time_module.time() * 1000)
            bf['status'] = 'active'
            bf['catchBaseline'] = {p: v for p, v in results}
            bf['lastCatchAt'] = {}
            bf['startedAt'] = now_ms
            bf['endsAt'] = now_ms + BIG_FISHING_DURATION_MS
            started = True

        headers = {"If-Match": etag} if etag else {}
        async with session.put(url, json=bf, headers=headers) as put_resp:
            if put_resp.status == 412:
                continue  # кто-то успел записать раньше (ещё один join) — перечитываем и проверяем заново
            if put_resp.status not in (200, 204):
                return False, False, None
        if started:
            _bf_cache_set('active', participants.keys(), bf.get('number'))
        return True, started, bf
    return False, False, None


# Шутливое объявление победителя «Большой рыбалки» всем игрокам (решение Саши, 24.11) —
# тот же дух, что TOURNAMENT_TAUNTS у клановых битв. Специально только настоящим временем
# и без прилагательных/причастий, согласующихся с победителем, — по роду не ломается ни
# на RU (глаголы настоящего времени в 3-м лице род не показывают), ни на EN.
BIG_FISHING_WIN_TAUNTS = [
    {'ru': "🎣 Итоги «Большой рыбалки»: {winner} забирает {amount}⭐. У остальных, похоже, леска оказалась послабее.",
     'en': "🎣 Big Fishing results: {winner} takes home {amount}⭐. Looks like everyone else's line just wasn't strong enough."},
    {'ru': "🏆 {winner} выигрывает «Большую рыбалку» и уносит {amount}⭐ — удочка явно дороже, чем за 500 рублей на Авито.",
     'en': "🏆 {winner} wins Big Fishing and walks away with {amount}⭐ — that's a rod pricier than anything off AliExpress."},
    {'ru': "😎 Пока все спали, {winner} ловит рыбу на {amount}⭐. Остальным пора обновить снасть.",
     'en': "😎 While everyone else was asleep, {winner} was out fishing for {amount}⭐. Maybe it's time to upgrade your gear."},
    {'ru': "🐟 {winner} вылавливает гору рыбы и забирает {amount}⭐ в придачу! У остальных, похоже, крючки гнутые.",
     'en': "🐟 {winner} hauls in a mountain of fish and grabs {amount}⭐ on top! Everyone else's hooks must've been bent."},
    {'ru': "💰 {winner} забирает {amount}⭐ за первое место. Снасть точно не с Алиэкспресса за 200 рублей.",
     'en': "💰 {winner} takes {amount}⭐ for first place. That gear definitely isn't the $2 special from AliExpress."},
    {'ru': "🎯 {winner} показывает лучший результат в «Большой рыбалке» и уносит {amount}⭐. Остальным — копить на нормальную удочку.",
     'en': "🎯 {winner} posts the best result in Big Fishing and walks off with {amount}⭐. Everyone else — time to save up for a real rod."},
    {'ru': "🔥 {winner} рвёт всех в «Большой рыбалке» и получает {amount}⭐! Теперь можно и лодку купить, а не резиновую уточку.",
     'en': "🔥 {winner} tears through Big Fishing and pockets {amount}⭐! Time to buy an actual boat instead of a rubber duck."},
    {'ru': "🥇 {winner} забирает {amount}⭐ — либо руки золотые, либо рыба сама прыгает в сачок.",
     'en': "🥇 {winner} takes {amount}⭐ — either golden hands, or the fish just jumped straight into the net."},
    {'ru': "😏 {winner} снова доказывает: главное — вовремя закинуть удочку. {amount}⭐ уже в кармане.",
     'en': "😏 {winner} proves once again: timing the cast is everything. {amount}⭐ already in the pocket."},
    {'ru': "🎉 {amount}⭐ улетают к {winner}! Остальным самое время проверить, не дырявая ли у них сеть.",
     'en': "🎉 {amount}⭐ flies off to {winner}! Everyone else might want to check their net for holes."},
]


async def _broadcast_big_fishing_winner(session, base, number, top3):
    """Шутливая рассылка ВСЕМ зарегистрированным игрокам о победителе раунда — та же схема
    обхода leaderboard, что и в _broadcast_big_fishing_start. Шутка — только про 1 место
    (так она остаётся короткой и цепляющей, как и у клановых таунтов), а 2 и 3 места —
    отдельной строкой под ней без юмора, просто факт (решение Саши 24.11 — им тоже
    реально платим звёзды, не должны теряться в шутке). Best-effort, отдельно от личных
    уведомлений участникам и списка на оплату админу."""
    import random
    try:
        async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
            data = await resp.json()
    except Exception:
        return
    if not data:
        return
    taunt = random.choice(BIG_FISHING_WIN_TAUNTS)
    runners_up = "\n".join(
        f"{['🥈', '🥉'][i]} {r['name']} — {r['prize']}⭐" for i, r in enumerate(top3[1:3])
    )
    keyboard = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
    ]])
    for pid_p, v in data.items():
        uid = v.get('userId') if isinstance(v, dict) else None
        if not uid:
            continue
        lang = await _player_lang(session, base, pid_p)
        text = taunt[lang].format(winner=top3[0]['name'], amount=top3[0]['prize'])
        if runners_up:
            text += "\n\n" + runners_up
        try:
            await bot.send_message(uid, text, reply_markup=keyboard)
        except Exception:
            pass
        await asyncio.sleep(0.05)


async def _broadcast_big_fishing_start(session, base, bf):
    """
    Старт раунда рассылается АБСОЛЮТНО ВСЕМ зарегистрированным игрокам (не только его 50
    участникам) — та же логика, что и с уведомлением об открытии кланового турнира: раз
    баннер турнира в игре виден всем, все и узнают, что он начался.
    """
    number = bf.get('number')
    try:
        async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
            data = await resp.json()
    except Exception:
        return
    if not data:
        return
    keyboard = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
    ]])
    for pid_p, v in data.items():
        uid = v.get('userId') if isinstance(v, dict) else None
        if not uid:
            continue
        lang = await _player_lang(session, base, pid_p)
        p1, p2, p3 = BIG_FISHING_PRIZES
        text = (f"🎣 Старт турнира «Большая рыбалка» #{number}! Все {BIG_FISHING_MAX_SLOTS} мест заполнены — 24 часа на лов. "
                f"Топ-3 по улову заберут призы: 🥇{p1}⭐ 🥈{p2}⭐ 🥉{p3}⭐. Удачи!"
                if lang == 'ru' else
                f"🎣 «Big Fishing» tournament #{number} has started! All {BIG_FISHING_MAX_SLOTS} slots are filled — 24 hours of fishing. "
                f"Top 3 by catch win prizes: 🥇{p1}⭐ 🥈{p2}⭐ 🥉{p3}⭐. Good luck!")
        try:
            await bot.send_message(uid, text, reply_markup=keyboard)
        except Exception:
            pass
        await asyncio.sleep(0.05)


async def _settle_big_fishing(session, base):
    """
    Завершает активный раунд «Большой рыбалки» по истечении 24-часового окна: считает
    улов каждого из 50 участников (leaderboard.caught минус catchBaseline), сортирует по
    убыванию улова, при равенстве — по lastCatchAt (кто раньше именно ЭТОТ результат
    показал, см. _bf_track_catch). Топ-3 получают фиксированные 225/135/90⭐ — призовой
    фонд не зависит от факта равенства мест, это ВСЕГДА ровно 50 невозвратных взносов.
    Победителям — личное ЛС с местом/уловом/призом, остальным — общая сводка топ-3.
    Сразу после — открывает следующий набор (recruiting, number+1), т.е. турнир идёт
    циклически, как и еженедельный.
    """
    url = f"{base}/big_fishing/current.json{FB_AUTH}"
    for _ in range(6):
        async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
            etag = resp.headers.get("ETag")
            bf = await resp.json()
        if not isinstance(bf, dict) or bf.get('status') != 'active':
            return None

        participants = bf.get('participants') or {}
        baseline = bf.get('catchBaseline') or {}
        last_catch_at = bf.get('lastCatchAt') or {}

        async def _fetch(p):
            async with session.get(f"{base}/leaderboard/{p}/caught.json{FB_AUTH}") as r:
                v = await r.json()
                return p, max(0, int(v or 0) - int(baseline.get(p, 0) or 0))

        results = await asyncio.gather(*[_fetch(p) for p in participants.keys()])
        scores = {p: v for p, v in results}
        ranked = sorted(participants.keys(),
                         key=lambda p: (-scores.get(p, 0), last_catch_at.get(p, bf.get('startedAt', 0))))

        prizes = BIG_FISHING_PRIZES
        results_list = [{
            'pid': p, 'catches': scores.get(p, 0), 'place': i + 1,
            'prize': prizes[i] if i < len(prizes) else 0,
            'name': (participants.get(p) or {}).get('name') or (participants.get(p) or {}).get('username') or p
        } for i, p in enumerate(ranked)]

        now_ms = int(time_module.time() * 1000)
        finished = dict(bf)
        finished['status'] = 'settled'
        finished['settledAt'] = now_ms
        finished['results'] = results_list
        finished_number = bf.get('number')
        next_round = _bf_new_round((finished_number or 1) + 1)

        headers = {"If-Match": etag} if etag else {}
        async with session.put(url, json=next_round, headers=headers) as put_resp:
            if put_resp.status == 412:
                continue  # кто-то успел записать (join после дедлайна?) — перечитываем и проверяем заново
            if put_resp.status not in (200, 204):
                return None

            try:
                await session.patch(f"{base}/big_fishing_history/{finished_number}.json{FB_AUTH}", json=finished)
            except Exception:
                pass
            _bf_cache_set('recruiting', [], next_round.get('number'))

            top3 = results_list[:3]
            top3_lines = "\n".join(
                f"{['🥇','🥈','🥉'][i]} {r['name']} — {r['catches']} 🐟 ({r['prize']}⭐)"
                for i, r in enumerate(top3)
            )
            place_word = {0: ('1 место', '1st place'), 1: ('2 место', '2nd place'), 2: ('3 место', '3rd place')}

            for i, r in enumerate(results_list):
                v = participants.get(r['pid']) or {}
                uid = v.get('userId')
                if not uid:
                    continue
                lang = await _player_lang(session, base, r['pid'])
                if i < 3:
                    pw = place_word[i]
                    text = (f"🏆 «Большая рыбалка» #{finished_number} завершена! Ты занял {pw[0]} с уловом "
                            f"{r['catches']} 🐟 и выиграл {r['prize']}⭐! Жди звёзды от администратора."
                            if lang == 'ru' else
                            f"🏆 «Big Fishing» #{finished_number} is over! You took {pw[1]} with {r['catches']} "
                            f"catches and won {r['prize']}⭐! Wait for the stars from the admin.")
                else:
                    text = (f"🎣 «Большая рыбалка» #{finished_number} завершена! Твой улов: {r['catches']} 🐟 "
                            f"({r['place']}-е место из 50).\n\n🏆 Топ-3:\n{top3_lines}\n\n"
                            f"Следующий набор уже открыт — вступай!"
                            if lang == 'ru' else
                            f"🎣 «Big Fishing» #{finished_number} is over! Your catch: {r['catches']} 🐟 "
                            f"(place {r['place']} of 50).\n\n🏆 Top 3:\n{top3_lines}\n\n"
                            f"The next signup is already open — join in!")
                try:
                    # bigfish — всего 2 уровня (1=участие, 2=приз топ-3), award_badge сам не
                    # понижает и не задваивает уже выданный уровень — отдельный счётчик не нужен.
                    _bf_pid = f"tg_{uid}"
                    await award_badge(_bf_pid, 'bigfish', 2 if i < 3 else 1, now_ms)
                    if i < 3:
                        await award_named_badge(_bf_pid, f'bigfish_place_{i + 1}', finished_number,
                                                 {'place': i + 1, 'catches': r['catches']}, now_ms)
                except Exception as e:
                    print(f"[badges] bigfish {uid}: {e}")
                try:
                    await bot.send_message(uid, text)
                except Exception:
                    pass
                await asyncio.sleep(0.05)

            if results_list:
                admin_lines = [f"— {_tour_payer_label(participants.get(r['pid'], {}))} — {r['prize']}⭐ "
                               f"(место {r['place']}, улов {r['catches']})" for r in results_list[:3]]
                admin_text = (f"🎣 «Большая рыбалка» #{finished_number} завершена! Нужно вручную отправить "
                              f"звёзды победителям:\n" + "\n".join(admin_lines))
                if ADMIN_ID:
                    try:
                        await bot.send_message(ADMIN_ID, admin_text)
                    except Exception:
                        pass
                for r in results_list[:3]:
                    pv = participants.get(r['pid'], {})
                    await notify_star_payout(_uid_of(pv, r['pid']), _tour_payer_label(pv), r['prize'],
                                             f"«Большая рыбалка» #{finished_number}, {r['place']} место (улов {r['catches']})")
                total_prize_stars = sum(r['prize'] for r in results_list[:3])
                if total_prize_stars > 0:
                    await log_finance('expense', 'big_fishing', total_prize_stars * STAR_TO_USD,
                                       note=f"большая рыбалка #{finished_number}, топ-3",
                                       stars=total_prize_stars, session=session)
                try:
                    await _broadcast_big_fishing_winner(session, base, finished_number, results_list[:3])
                except Exception as e:
                    print(f"[big_fishing] winner broadcast {finished_number}: {e}")
            return finished
    return None


async def big_fishing_loop():
    """
    Фоновая задача — раз в 30 секунд проверяет текущий раунд «Большой рыбалки»: если он
    active и 24-часовое окно истекло — подводит итоги (_settle_big_fishing) и тут же
    открывает следующий набор. Также раз в цикл синхронизирует _BF_CACHE с реальным
    состоянием в Firebase — safety-net на случай рестарта бота между записями (кэш иначе
    остался бы в устаревшем "none" до первого join/finish после рестарта).
    """
    while True:
        try:
            import aiohttp
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            now_ms = int(time_module.time() * 1000)
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/big_fishing/current.json{FB_AUTH}") as resp:
                    bf = await resp.json()
                if isinstance(bf, dict):
                    status = bf.get('status', 'none')
                    if status == 'active':
                        _bf_cache_set('active', (bf.get('participants') or {}).keys(), bf.get('number'))
                        if now_ms >= bf.get('endsAt', 0):
                            try:
                                await _settle_big_fishing(session, base)
                            except Exception as e:
                                print(f"Ошибка подведения итогов «Большой рыбалки»: {e}")
                    else:
                        _bf_cache_set(status, [], bf.get('number'))
        except Exception as e:
            print(f"Ошибка фоновой проверки «Большой рыбалки»: {e}")
        await asyncio.sleep(30)


TOURNAMENT_VICTORY_TAUNTS = [
    {'ru': "⚔️ Клан «{clan}» в тяжелейшей схватке вырвал победу у соперника и забрал {total}⭐ на {count} бойцов!",
     'en': "⚔️ Clan «{clan}» clawed out a hard-fought victory over their rival and walked away with {total}⭐ split among {count} fighters!"},
    {'ru': "💀 Клан «{clan}» разгромил своего противника в клановом турнире и унёс {total}⭐ на {count} участников!",
     'en': "💀 Clan «{clan}» crushed their opponent in the clan tournament and took home {total}⭐ for {count} members!"},
    {'ru': "🔥 Клан «{clan}» порвал соперника в клочья и забрал себе {total}⭐ (на {count} человек)!",
     'en': "🔥 Clan «{clan}» tore their rival to shreds and pocketed {total}⭐ ({count} players strong)!"},
    {'ru': "🩸 Камня на камне не оставил клан «{clan}» от своего соперника — {total}⭐ на {count} участников улетели победителям!",
     'en': "🩸 Clan «{clan}» left nothing standing — {total}⭐ flew straight to the {count} winners!"},
    {'ru': "💥 Клан «{clan}» стёр соперника в порошок и увёз домой {total}⭐ на {count} бойцов!",
     'en': "💥 Clan «{clan}» wiped their rival off the map and carried home {total}⭐ for {count} fighters!"},
    {'ru': "🏆 Клан «{clan}» одержал безоговорочную победу в клановом турнире — {total}⭐ достались {count} участникам команды!",
     'en': "🏆 Clan «{clan}» scored a decisive win in the clan tournament — {total}⭐ went to {count} team members!"},
    {'ru': "⚡ Клан «{clan}» не оставил сопернику ни единого шанса и унёс {total}⭐ на {count} человек!",
     'en': "⚡ Clan «{clan}» gave their rival no chance at all and walked off with {total}⭐ for {count} players!"},
    {'ru': "🛡 Клан «{clan}» вырвал победу в тяжелейшей схватке и забрал {total}⭐ (на {count} бойцов)!",
     'en': "🛡 Clan «{clan}» pulled off a hard-won victory and claimed {total}⭐ ({count} fighters strong)!"},
]


async def _broadcast_tournament_victory(session, base, winner_name, payout, winner_count):
    """
    После завершения турнира с победителем — хайп-рассылка ВСЕМ игрокам (не только
    участникам турнира), в духе спортивных новостей: клан такой-то разгромил соперника и
    забрал N звёзд. Соперника намеренно не называем — по просьбе (см. обсуждение): драма
    без подробностей мотивирует сильнее и не выставляет проигравший клан перед всей игрой.
    Best-effort — падение здесь не должно мешать основному завершению турнира, вызывающий
    код (_settle_tournament) это гарантирует, оборачивая вызов в try/except.
    """
    import random
    total = round(payout * winner_count, 2)
    if total == int(total):
        total = int(total)
    taunt = random.choice(TOURNAMENT_VICTORY_TAUNTS)
    tail = {'ru': "\n\n🛡️ Собери свой клан и брось вызов — вкладка «Клан»!",
            'en': "\n\n🛡️ Gather your clan and throw down a challenge — Clan tab!"}
    try:
        async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
            data = await resp.json()
    except Exception:
        return
    if not data:
        return
    keyboard = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
    ]])
    for pid_p, v in data.items():
        uid = v.get('userId') if isinstance(v, dict) else None
        if not uid:
            continue
        lang = await _player_lang(session, base, pid_p)
        text = taunt[lang].format(clan=winner_name, total=total, count=winner_count) + tail[lang]
        try:
            await bot.send_message(uid, text, reply_markup=keyboard)
        except Exception:
            pass
        await asyncio.sleep(0.05)


async def _settle_tournament(session, base, tournament_id):
    """
    Переводит турнир running -> settled по истечении 48-часового окна гонки: сравнивает
    суммарный улов команд (тот же способ подсчёта, что и у live-счёта на экране «Турниры»)
    и считает выплату по формуле «банк минус 10% комиссии, делённое на число победителей»,
    которая при равных составах и ставках алгебраически сворачивается в 1.8×ставка на
    человека (см. документацию). Рассылает участникам обеих команд итог (победа/поражение),
    а админу и в SUPPORT_GROUP_ID — список «ник — сумма» для ручной отправки звёзд
    победителям (выплаты в этом боте всегда ручные, как и вывод USDT/джекпот).
    Ничьей по правилам не бывает (капитан подтвердил — составы и ставки одинаковые, но
    улов у команд разный практически всегда), однако на случай статистического совпадения
    гонка всё равно закрывается (иначе она бы висела в running вечно), просто без выплаты —
    админу уходит алерт на ручное решение по банку.
    """
    url = f"{base}/clan_tournaments/{tournament_id}.json{FB_AUTH}"
    for _ in range(6):
        async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
            etag = resp.headers.get("ETag")
            tdata = await resp.json()
        if not isinstance(tdata, dict) or tdata.get('status') != 'running':
            return None
        participants_a = tdata.get('participantsA') or {}
        participants_b = tdata.get('participantsB') or {}
        try:
            live = await _tournament_live_catches(session, base, tdata)
        except Exception:
            live = {}
        score_a = sum(live.get(p, 0) for p in participants_a.keys())
        score_b = sum(live.get(p, 0) for p in participants_b.keys())
        amount = tdata.get('amountPerPerson', 0)
        payout = round(amount * 1.8 * 100) / 100
        is_tie = score_a == score_b
        winner_clan_id = None
        winner_participants = {}
        if not is_tie:
            winner_clan_id = tdata.get('initiatorClanId') if score_a > score_b else tdata.get('acceptedByClanId')
            winner_participants = participants_a if score_a > score_b else participants_b

        now_ms = int(time_module.time() * 1000)
        tdata['status'] = 'settled'
        tdata['settledAt'] = now_ms
        tdata['finalScoreA'] = score_a
        tdata['finalScoreB'] = score_b
        tdata['finalCatches'] = live  # замороженный улов каждого участника — для построчного отображения на экране
        tdata['winnerClanId'] = winner_clan_id
        tdata['payout'] = 0 if is_tie else payout
        tdata['tie'] = is_tie
        headers = {"If-Match": etag} if etag else {}
        async with session.put(url, json=tdata, headers=headers) as put_resp:
            if put_resp.status == 412:
                continue
            if put_resp.status not in (200, 204):
                return None

            if winner_clan_id:
                try:
                    await clan_add_xp(session, base, winner_clan_id, flat=CLAN_TOUR_WIN_XP)
                except Exception as e:
                    print(f"clan win xp {winner_clan_id}: {e}")
            # Завершённая битва засчитывается обоим кланам — открывает уровни 3+ (CLAN_BATTLE_GATE_FROM_LEVEL)
            for bcid in {tdata.get('initiatorClanId'), tdata.get('acceptedByClanId')} - {None}:
                try:
                    await clan_add_battle(session, base, bcid)
                except Exception as e:
                    print(f"clan battle count {bcid}: {e}")

            init_name = tdata.get('initiatorClanName', '')
            acc_name = tdata.get('acceptedByClanName', '')
            number = tdata.get('number')

            if is_tie:
                bank = (len(participants_a) + len(participants_b)) * amount
                if ADMIN_ID:
                    try:
                        await bot.send_message(ADMIN_ID,
                            f"⚖️ Турнир #{number} («{init_name}» vs «{acc_name}») завершился НИЧЬЕЙ ({score_a}:{score_b}) — по правилам такого быть не должно, выплата не посчитана. Реши вручную, что делать с банком {bank}⭐ (tournament_id: {tournament_id}).")
                    except Exception:
                        pass
                return tdata

            # Нет живого Telegram-апдейта ОТ каждого получателя в этот момент (фоновая
            # задача) — язык берём из кэша (_player_lang), как и в остальных пушах
            # «третьим лицам».
            for p, v in participants_a.items():
                uid = v.get('userId') if isinstance(v, dict) else None
                if not uid:
                    continue
                won = winner_clan_id == tdata.get('initiatorClanId')
                lang = await _player_lang(session, base, p)
                if lang == 'ru':
                    text = (f"🏆 Турнир #{number} завершён — победа! «{init_name}» {score_a}:{score_b} «{acc_name}». Тебе начислят {payout}⭐ — жди звёзды от администратора."
                            if won else
                            f"😔 Турнир #{number} завершён — поражение. «{init_name}» {score_a}:{score_b} «{acc_name}». В следующий раз повезёт!")
                else:
                    text = (f"🏆 Tournament #{number} is over — victory! «{init_name}» {score_a}:{score_b} «{acc_name}». You'll get {payout}⭐ — wait for the stars from the admin."
                            if won else
                            f"😔 Tournament #{number} is over — defeat. «{init_name}» {score_a}:{score_b} «{acc_name}». Better luck next time!")
                try:
                    await bot.send_message(uid, text)
                except Exception:
                    pass
                try:
                    _cf_pid = f"tg_{uid}"
                    _cf_counts = await bump_badge_stats(_cf_pid, {'clanBattlesPlayed': 1})
                    await check_counter_badges(_cf_pid, _cf_counts, now_ms)
                except Exception as e:
                    print(f"[badges] clanfight {uid}: {e}")
            for p, v in participants_b.items():
                uid = v.get('userId') if isinstance(v, dict) else None
                if not uid:
                    continue
                won = winner_clan_id == tdata.get('acceptedByClanId')
                lang = await _player_lang(session, base, p)
                if lang == 'ru':
                    text = (f"🏆 Турнир #{number} завершён — победа! «{acc_name}» {score_b}:{score_a} «{init_name}». Тебе начислят {payout}⭐ — жди звёзды от администратора."
                            if won else
                            f"😔 Турнир #{number} завершён — поражение. «{acc_name}» {score_b}:{score_a} «{init_name}». В следующий раз повезёт!")
                else:
                    text = (f"🏆 Tournament #{number} is over — victory! «{acc_name}» {score_b}:{score_a} «{init_name}». You'll get {payout}⭐ — wait for the stars from the admin."
                            if won else
                            f"😔 Tournament #{number} is over — defeat. «{acc_name}» {score_b}:{score_a} «{init_name}». Better luck next time!")
                try:
                    await bot.send_message(uid, text)
                except Exception:
                    pass
                try:
                    _cf_pid = f"tg_{uid}"
                    _cf_counts = await bump_badge_stats(_cf_pid, {'clanBattlesPlayed': 1})
                    await check_counter_badges(_cf_pid, _cf_counts, now_ms)
                except Exception as e:
                    print(f"[badges] clanfight {uid}: {e}")

            winner_name = init_name if winner_clan_id == tdata.get('initiatorClanId') else acc_name
            lines = [f"— {_tour_payer_label(v)} — {payout}⭐" for v in winner_participants.values()]
            text = (f"🏆 Турнир #{number} завершён! Победил клан «{winner_name}» ({max(score_a, score_b)}:{min(score_a, score_b)}). "
                    f"Нужно вручную отправить звёзды победителям:\n" + "\n".join(lines))
            if ADMIN_ID:
                try:
                    await bot.send_message(ADMIN_ID, text)
                except Exception:
                    pass
            for wp, wv in winner_participants.items():
                await notify_star_payout(_uid_of(wv, wp), _tour_payer_label(wv), payout,
                                         f"клановая битва #{number}, победа «{winner_name}»")
                try:
                    _wu = _uid_of(wv, wp)
                    if _wu:
                        await award_named_badge(f"tg_{_wu}", 'clanwin_1', tournament_id,
                                                 {'number': number, 'clan': winner_name}, now_ms)
                except Exception as e:
                    print(f"[badges] clanwin {wp}: {e}")
            total_payout_stars = payout * len(winner_participants)
            if total_payout_stars > 0:
                await log_finance('expense', 'clan_tournament', total_payout_stars * STAR_TO_USD,
                                   note=f"турнир #{number}, победил «{winner_name}» ({len(winner_participants)} чел. × {payout}⭐)",
                                   stars=total_payout_stars, session=session)
            try:
                await _broadcast_tournament_victory(session, base, winner_name, payout, len(winner_participants))
            except Exception:
                pass
            return tdata
    return None


async def _expire_open_tournament(session, base, tournament_id):
    """
    Переводит турнир open -> expired, если за 7 дней публикации в общем списке никто не
    принял вызов. Банк клана-инициатора нужно вернуть вручную — список «ник — сумма» уходит
    админу и в SUPPORT_GROUP_ID, тем же способом, что и остальные ручные выплаты/возвраты
    в этом боте.
    """
    url = f"{base}/clan_tournaments/{tournament_id}.json{FB_AUTH}"
    for _ in range(6):
        async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
            etag = resp.headers.get("ETag")
            tdata = await resp.json()
        if not isinstance(tdata, dict) or tdata.get('status') != 'open':
            return None
        participants_a = tdata.get('participantsA') or {}
        now_ms = int(time_module.time() * 1000)
        tdata['status'] = 'expired'
        tdata['settledAt'] = now_ms
        headers = {"If-Match": etag} if etag else {}
        async with session.put(url, json=tdata, headers=headers) as put_resp:
            if put_resp.status == 412:
                continue
            if put_resp.status not in (200, 204):
                return None
            lines = [f"— {_tour_payer_label(v)} — {v.get('amount', tdata.get('amountPerPerson', 0))}⭐" for v in participants_a.values()]
            text = (f"⏳ Турнир #{tdata.get('number')} («{tdata.get('initiatorClanName','')}») истёк — за 7 дней его никто не принял. "
                    f"Нужен ручной возврат звёзд:\n" + "\n".join(lines))
            if ADMIN_ID:
                try:
                    await bot.send_message(ADMIN_ID, text)
                except Exception:
                    pass
            for rp, rv in participants_a.items():
                await notify_star_payout(_uid_of(rv, rp), _tour_payer_label(rv),
                                         rv.get('amount', tdata.get('amountPerPerson', 0)) if isinstance(rv, dict) else 0,
                                         f"ВОЗВРАТ — битва #{tdata.get('number')} истекла, никто не принял")
            total_refund_stars = sum(v.get('amount', tdata.get('amountPerPerson', 0)) for v in participants_a.values())
            if total_refund_stars > 0:
                await log_finance('expense', 'clan_tournament_refund', total_refund_stars * STAR_TO_USD,
                                   note=f"турнир #{tdata.get('number')} истёк, возврат «{tdata.get('initiatorClanName','')}»",
                                   stars=total_refund_stars, session=session)
            return tdata
    return None


async def _remove_banned_from_clan(session, base, pid, uid, clan_id):
    """Убирает забаненного из clans/{clanId}/members. Капитана не трогает — возвращает текст для админа."""
    async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as r:
        clan = await r.json()
    if not isinstance(clan, dict):
        return ''
    name = clan.get('name', clan_id)
    if str(clan.get('captainId')) == str(uid):
        return (f"\n⚠️ Был КАПИТАНОМ клана «{name}» ({clan_id}) — клан не тронут. "
                f"Распустить: /clandisband {clan_id}")
    if pid not in (clan.get('members') or {}):
        return ''
    res = await _mutate_clan_members(session, base, clan_id, lambda m: m.pop(pid, None))
    if res is None:
        return f"\n⚠️ Не удалось убрать из клана «{name}» ({clan_id})."
    return f"\n👥 Убран из клана «{name}»."


@dp.message(Command('bancleanup'))
async def bancleanup_command(message: types.Message):
    """Разовая чистка: убирает из кланов всех уже забаненных (до 08.10 /ban кланы не трогал).
    Капитанов не трогает — перечисляет. Читает clans и banned целиком — запускать вручную, не часто."""
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time_module.time() * 1000)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/banned.json{FB_AUTH}") as r:
                banned = await r.json() or {}
            async with session.get(f"{base}/clans.json{FB_AUTH}") as r:
                clans = await r.json() or {}
            banned_ids = {str(k) for k, v in banned.items() if is_ban_active(v, now_ms)}
            lines = []
            for cid, clan in clans.items():
                if not isinstance(clan, dict):
                    continue
                for mpid, m in list((clan.get('members') or {}).items()):
                    muid = str((m or {}).get('userId') or mpid.replace('tg_', ''))
                    if muid in banned_ids:
                        who = f"@{m.get('username')}" if isinstance(m, dict) and m.get('username') else f"ID {muid}"
                        note = await _remove_banned_from_clan(session, base, mpid, muid, cid)
                        lines.append(f"{who}:{note.strip() or ' уже не в клане'}")
        await message.answer("🧹 Чистка кланов от забаненных\n"
                             f"Забаненных: {len(banned_ids)}, кланов: {len(clans)}\n\n"
                             + ("\n".join(lines) if lines else "Никого из забаненных в кланах нет ✅"))
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


async def _mutate_clan_members(session, base, clan_id, mutate_fn):
    """
    Читает clans/{clanId} с ETag, даёт mutate_fn изменить словарь members на месте (добавить
    или убрать участника), пересчитывает membersCount = len(members) и пишет обратно с retry
    при конфликте (412) — тот же приём оптимистичной блокировки, что уже используется для
    saves/{pid} в /actions и /sync. Возвращает свежий clan_data после успешной записи, либо
    None, если клана не существует или запись не удалась после всех попыток.
    """
    clan_url = f"{base}/clans/{clan_id}.json{FB_AUTH}"
    for _ in range(5):
        async with session.get(clan_url, headers={"X-Firebase-ETag": "true"}) as resp:
            etag = resp.headers.get("ETag")
            clan_data = await resp.json()
        if not isinstance(clan_data, dict):
            return None
        members = dict(clan_data.get('members') or {})
        mutate_fn(members)
        clan_data['members'] = members
        clan_data['membersCount'] = len(members)
        headers = {"If-Match": etag} if etag else {}
        async with session.put(clan_url, json=clan_data, headers=headers) as put_resp:
            if put_resp.status == 412:
                continue
            if put_resp.status in (200, 204):
                return clan_data
            return None
    return None


# ── Уровни кланов (решение Саши, октябрь 2026) ─────────────────────────────────
# Опыт клана живёт отдельно от clans/{id} — в clan_xp/{clanId}: {xp, months:{YYYY-MM},
# members:{pid:{total, months, day, dayFish, newbieDone}}}. Так частые начисления за
# улов (каждый /actions) не переписывают весь документ клана с составом и не дерутся
# с вступлениями/исключениями за один ETag. Счётчики забранных бонусов — в
# clan_claims/{pid}, тоже серверный путь (как pond_withdrawn), а не saves/{pid}, куда
# клиент пишет сам.
CLAN_LEVEL_XP = [0, 600, 1800, 4000, 8000, 14000, 24000, 40000, 64000, 100000]  # порог уровней 1..10
CLAN_FISH_PER_XP = 100             # рыб на 1 XP — на всех локациях (решение Саши, 06.10.2026)
CLAN_FISH_FLUSH_SEC = 120          # опыт за улов копим в памяти и пишем в Firebase раз в 2 минуты
CLAN_FISH_XP_DAILY_CAP = 30        # максимум XP за улов от одного участника в сутки (МСК)
CLAN_BONUS_DELAY_MS = 3 * 24 * 3600 * 1000   # бонусы начинают действовать через 3 дня после вступления
CLAN_NEWBIE_XP = 100               # новичок принёс клану первые 100 XP ...
CLAN_NEWBIE_BONUS_XP = 50          # ... и клан получает +50 (один раз за всю жизнь игрока)
CLAN_TOUR_PARTICIPATION_XP = 100   # клановая битва стартовала — обоим кланам
CLAN_TOUR_WIN_XP = 300             # победа в клановой битве
# С 09.10.2026 (решение Саши): для 3-го уровня и выше, кроме опыта, нужна завершённая клановая
# битва — по одной на каждый уровень (победа не обязательна). Счётчик clan_xp/{id}/battles растёт
# при settled. Уровни, набранные до этого правила, сохранены: clan_xp/{id}/levelFloor.
CLAN_BATTLE_GATE_FROM_LEVEL = 3
# С 07.11.2026 (решение Саши): битвы на каждый уровень — НОВЫЕ, прошлые не в счёт, и с каждым уровнем на одну
# больше: 3-й — 1, 4-й — 2, 5-й — 3 … 10-й — 8 (всего 36). Раньше хватало одной новой битвы на уровень.
# battles в clan_xp — общий счётчик, поэтому сравниваем с суммой: clan_battles_total_for(level).
CLAN_BATTLES_FOR_LEVEL = {3: 1, 4: 2, 5: 3, 6: 4, 7: 5, 8: 6, 9: 7, 10: 8}
CLAN_MONTH_REWARD_STARS = 50       # «Клан месяца» — каждому подходящему участнику
CLAN_MONTH_MIN_XP = 200            # ... кто сам принёс клану за месяц не меньше
CLAN_MONTH_MIN_DAYS = 14           # ... и в клане с начала месяца или не меньше 14 дней
CLAN_FREE_BOOSTS = ('doubleTap', 'turboDry', 'luckyRod', 'turboSpeed', 'turboPack', 'instantDelivery')
# Покупки, за которые XP за звёзды НЕ начисляется в момент оплаты: комиссия за вывод
# не считается вообще, а взносы в клановые битвы — только при старте гонки (см.
# clan_award_tournament_start), чтобы за отменённую битву с возвратом опыт не остался.
CLAN_STARS_XP_EXCLUDED_PREFIXES = ('ex:', 'ctc:', 'ctp:', 'cta:')
MSK_OFFSET_MS = 3 * 3600 * 1000

_BG_TASKS = set()


def _spawn_bg(coro):
    """Фоновая задача без ожидания. Держим ссылку, иначе asyncio может собрать её сборщиком
    мусора до завершения (известная особенность create_task)."""
    task = asyncio.create_task(coro)
    _BG_TASKS.add(task)
    task.add_done_callback(_BG_TASKS.discard)


def _msk_dt(now_ms):
    from datetime import datetime, timezone
    return datetime.fromtimestamp((now_ms + MSK_OFFSET_MS) / 1000, tz=timezone.utc)


def _msk_day_key(now_ms):
    return _msk_dt(now_ms).strftime('%Y-%m-%d')


def _msk_week_key(now_ms):
    y, w, _ = _msk_dt(now_ms).isocalendar()
    return f"{y}-W{w:02d}"


def _msk_month_key(now_ms):
    return _msk_dt(now_ms).strftime('%Y-%m')


def _msk_next_day_ms(now_ms):
    """Сколько мс до следующей полуночи по Москве."""
    d = _msk_dt(now_ms)
    return int(((24 - d.hour) * 3600 - d.minute * 60 - d.second) * 1000 - d.microsecond / 1000)


def _msk_next_week_ms(now_ms):
    """Сколько мс до ближайшего понедельника 00:00 по Москве."""
    days_left = 7 - _msk_dt(now_ms).weekday()  # weekday(): пн=0
    return _msk_next_day_ms(now_ms) + (days_left - 1) * 24 * 3600 * 1000


def _msk_month_bounds_ms(month_key):
    """(начало, конец) календарного месяца по Москве в мс UTC."""
    from datetime import datetime, timezone
    y, m = (int(x) for x in month_key.split('-'))
    start = datetime(y, m, 1, tzinfo=timezone.utc)
    end = datetime(y + (m == 12), (m % 12) + 1, 1, tzinfo=timezone.utc)
    return int(start.timestamp() * 1000) - MSK_OFFSET_MS, int(end.timestamp() * 1000) - MSK_OFFSET_MS


def clan_level_for_xp(xp):
    level = 1
    for i, threshold in enumerate(CLAN_LEVEL_XP):
        if (xp or 0) >= threshold:
            level = i + 1
    return level


def clan_battles_total_for(level):
    """Сколько завершённых битв всего нужно, чтобы стоять на уровне level (см. CLAN_BATTLES_FOR_LEVEL)."""
    return sum(n for lv, n in CLAN_BATTLES_FOR_LEVEL.items() if lv <= level)


def clan_level_for_battles(battles):
    """Наивысший уровень, который разрешают завершённые битвы (без учёта опыта)."""
    level = CLAN_BATTLE_GATE_FROM_LEVEL - 1
    while level < len(CLAN_LEVEL_XP) and clan_battles_total_for(level + 1) <= int(battles or 0):
        level += 1
    return level


def _clan_effective_level_v1(xp, battles=0, floor=1):
    """Правило до 07.11.2026 (одна битва на уровень) — только для разового переноса уровней."""
    by_xp = clan_level_for_xp(xp)
    capped = min(by_xp, CLAN_BATTLE_GATE_FROM_LEVEL - 1 + int(battles or 0))
    return max(capped, min(int(floor or 1), by_xp))


def clan_effective_level(xp, battles=0, floor=1):
    """Уровень клана с учётом битв: по опыту, но не выше того, что разрешают битвы;
    уровень, сохранённый при вводе правила (floor), не отнимается (если опыта на него хватает)."""
    by_xp = clan_level_for_xp(xp)
    capped = min(by_xp, clan_level_for_battles(battles))
    return max(capped, min(int(floor or 1), by_xp))


def clan_effective_level_of(xd):
    xd = xd if isinstance(xd, dict) else {}
    return clan_effective_level(float(xd.get('xp') or 0), xd.get('battles') or 0, xd.get('levelFloor') or 1)


async def _clan_level_fields(session, base, clan_id):
    """xp, battles, levelFloor клана — тремя маленькими чтениями (не весь clan_xp/{id} с вкладами)."""
    out = {}
    for f in ('xp', 'battles', 'levelFloor'):
        async with session.get(f"{base}/clan_xp/{clan_id}/{f}.json{FB_AUTH}") as r:
            out[f] = await r.json()
    return out


async def _clan_gate_admin_note(clan_id, xp_level, level, battles, xp=None, unlocked=False):
    """Сообщение админу про правило битв: клан упёрся в условие / битва открыла уровень."""
    if not ADMIN_ID:
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/clans/{clan_id}/name.json{FB_AUTH}") as r:
                name = await r.json() or clan_id
        if unlocked:
            text = (f"⚔️✅ Клан «{name}» завершил битву и открыл {level} уровень "
                    f"(битв всего: {battles}).")
        else:
            need = max(0, clan_battles_total_for(level + 1) - int(battles or 0))
            text = (f"⚔️ Клан «{name}» набрал опыт на {xp_level} уровень ({xp:,.0f} XP), но остаётся на {level}-м — "
                    f"нужна завершённая клановая битва, ещё {need} (битв сейчас: {battles}). /clanxp {clan_id}")
        await bot.send_message(ADMIN_ID, text)
    except Exception as e:
        print(f"[_clan_gate_admin_note] {clan_id}: {e}")


async def clan_add_battle(session, base, clan_id):
    """+1 завершённая битва клану (ETag). Если это открыло новый уровень — как обычный рост уровня."""
    url = f"{base}/clan_xp/{clan_id}.json{FB_AUTH}"
    for _ in range(6):
        async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
            etag = resp.headers.get("ETag")
            data = await resp.json()
        data = dict(data) if isinstance(data, dict) else {}
        old_level = clan_effective_level_of(data)
        data['battles'] = int(data.get('battles') or 0) + 1
        async with session.put(url, json=data, headers={"If-Match": etag} if etag else {}) as w:
            if w.status == 412:
                continue
            if w.status not in (200, 204):
                return None
        new_level = clan_effective_level_of(data)
        _clan_ctx_invalidate(clan_id)
        if new_level != old_level:
            await _clan_on_level_change(session, base, clan_id, old_level, new_level)
            if new_level >= CLAN_BATTLE_GATE_FROM_LEVEL:
                _spawn_bg(_clan_gate_admin_note(clan_id, new_level, new_level, data['battles'], unlocked=True))
        return new_level
    return None


async def clan_battle_gate_migrate():
    """Один раз при вводе правила битв: каждому клану — levelFloor = текущий уровень по опыту
    (ничего не отнимаем) и battles = уже завершённые битвы. Флаг clan_migrations/battleGate."""
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/clan_migrations/battleGate.json{FB_AUTH}") as r:
                if await r.json():
                    return
            async with session.get(f"{base}/clan_xp.json{FB_AUTH}") as r:
                all_xp = await r.json() or {}
            async with session.get(f"{base}/clan_tournaments.json{FB_AUTH}") as r:
                all_t = await r.json() or {}
            done = {}
            for t in all_t.values():
                if isinstance(t, dict) and t.get('status') == 'settled':
                    for cid in (t.get('initiatorClanId'), t.get('acceptedByClanId')):
                        if cid:
                            done[cid] = done.get(cid, 0) + 1
            sem = asyncio.Semaphore(10)

            async def one(cid, xd):
                async with sem:
                    async with session.patch(f"{base}/clan_xp/{cid}.json{FB_AUTH}", json={
                            'levelFloor': clan_level_for_xp(float(xd.get('xp') or 0)),
                            'battles': int(xd.get('battles') or 0) + done.get(cid, 0)}) as w:
                        if w.status != 200:
                            raise RuntimeError(f"{cid}: HTTP {w.status}")
            await asyncio.gather(*(one(cid, xd) for cid, xd in all_xp.items() if isinstance(xd, dict)))
            await session.put(f"{base}/clan_migrations/battleGate.json{FB_AUTH}", json=int(time_module.time() * 1000))
            print(f"[clan_battle_gate_migrate] кланов: {len(all_xp)}, битв учтено: {sum(done.values())}")
    except Exception as e:
        print(f"[clan_battle_gate_migrate] ошибка: {e}")


async def clan_battle_gate_v2_migrate():
    """Один раз при смене правила битв (07.11.2026): кланам, которые по новому правилу опустились бы,
    levelFloor = их уровень по старому правилу (Саша: «оставить уровни»). Флаг clan_migrations/battleGateV2."""
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/clan_migrations/battleGateV2.json{FB_AUTH}") as r:
                if await r.json():
                    return
            async with session.get(f"{base}/clan_xp.json{FB_AUTH}") as r:
                all_xp = await r.json() or {}
            kept = []
            for cid, xd in all_xp.items():
                if not isinstance(xd, dict):
                    continue
                xp, battles, floor = float(xd.get('xp') or 0), xd.get('battles') or 0, xd.get('levelFloor') or 1
                old = _clan_effective_level_v1(xp, battles, floor)
                if clan_effective_level(xp, battles, floor) < old:
                    async with session.patch(f"{base}/clan_xp/{cid}.json{FB_AUTH}", json={'levelFloor': old}) as w:
                        if w.status != 200:
                            raise RuntimeError(f"{cid}: HTTP {w.status}")
                    kept.append(f"{cid}→{old}")
            await session.put(f"{base}/clan_migrations/battleGateV2.json{FB_AUTH}", json=int(time_module.time() * 1000))
            print(f"[clan_battle_gate_v2_migrate] кланов: {len(all_xp)}, уровень сохранён: {kept or 'никому не нужно'}")
    except Exception as e:
        print(f"[clan_battle_gate_v2_migrate] ошибка: {e}")


def clan_level_bonuses(level):
    """
    Действующие бонусы клана на уровне level (накопительно). Уровень 0 — «нет
    бонусов» (не в клане / бонусы ещё не действуют). spinMode: 'day' — spinLimit
    круток в сутки, 'week' — spinLimit в неделю, '12h' — одна крутка раз в 12 часов.
    Таблица продублирована в index.html (CLAN_LEVEL_TABLE) только для показа.
    """
    b = {'energyPerDay': 0, 'ticketsPerWeek': 0, 'autoPct': 0, 'fishLifeH': 1,
         'spinMode': None, 'spinLimit': 0, 'boostsPerWeek': 0, 'maxEnergy': 0,
         'deliveryPct': 0, 'suppliesPct': 0, 'legend': False}
    if level >= 2:
        b.update(energyPerDay=1, ticketsPerWeek=1)
    if level >= 3:
        b.update(autoPct=5, fishLifeH=2)
    if level >= 4:
        b.update(spinMode='day', spinLimit=1, boostsPerWeek=1)
    if level >= 5:
        b.update(autoPct=10, energyPerDay=2, maxEnergy=10)
    if level >= 6:
        b.update(ticketsPerWeek=2, fishLifeH=2.5, deliveryPct=10)
    if level >= 7:
        b.update(autoPct=15, spinMode='week', spinLimit=10, maxEnergy=20)
    if level >= 8:
        b.update(energyPerDay=3, deliveryPct=20, suppliesPct=20)
    if level >= 9:
        b.update(autoPct=20, ticketsPerWeek=3, spinMode='12h', spinLimit=1, fishLifeH=3)
    if level >= 10:
        b.update(autoPct=25, energyPerDay=4, maxEnergy=30, boostsPerWeek=2, legend=True)
    return b


_CLAN_CTX_CACHE = {}  # (clan_id, pid) -> (ts_ms, xp, joinedAt|None)
_CLAN_CTX_TTL_MS = 60000


def _clan_ctx_invalidate(clan_id):
    for key in [k for k in _CLAN_CTX_CACHE if k[0] == clan_id]:
        _CLAN_CTX_CACHE.pop(key, None)


async def clan_bonus_ctx(session, base, pid, sv, now_ms=None):
    """
    Состояние игрока в клане для начисления опыта и бонусов. Возвращает dict:
    clanId (None, если не в клане), member, xp, level, eligible (бонусы со 2 уровня
    действуют: открыта Река И прошло CLAN_BONUS_DELAY_MS с вступления), reason
    ('pond' | 'new' | None) и bonuses — то, что реально действует сейчас. Сбой чтения
    Firebase = «бонусов нет» (безопасно для экономики), а не исключение.
    """
    if now_ms is None:
        now_ms = int(time_module.time() * 1000)
    ctx = {'clanId': None, 'member': False, 'xp': 0.0, 'level': 0, 'eligible': False,
           'reason': None, 'joinedAt': None, 'bonuses': clan_level_bonuses(0)}
    clan_id = (sv or {}).get('clanId')
    if not clan_id:
        return ctx
    key = (clan_id, pid)
    cached = _CLAN_CTX_CACHE.get(key)
    if cached and now_ms - cached[0] < _CLAN_CTX_TTL_MS:
        xp, joined_at, eff_level = cached[1], cached[2], cached[3]
    else:
        try:
            lf = await _clan_level_fields(session, base, clan_id)
            xp = float(lf.get('xp') or 0)
            eff_level = clan_effective_level_of(lf)
            async with session.get(f"{base}/clans/{clan_id}/members/{pid}/joinedAt.json{FB_AUTH}") as r2:
                joined_at = await r2.json()
        except Exception:
            return ctx
        _CLAN_CTX_CACHE[key] = (now_ms, xp, joined_at, eff_level)
    if joined_at is None:
        return ctx  # clanId в сейве устарел — игрок уже не в этом клане
    ulocs = (sv or {}).get('ulocs') or ['pond']
    river_open = any(l != 'pond' for l in ulocs if l in LOCATION_MULT)
    level = eff_level
    ctx.update(clanId=clan_id, member=True, xp=xp, level=level, joinedAt=joined_at)
    if not river_open:
        ctx['reason'] = 'pond'
    elif now_ms - int(joined_at or 0) < CLAN_BONUS_DELAY_MS:
        ctx['reason'] = 'new'
    else:
        ctx['eligible'] = True
        ctx['bonuses'] = clan_level_bonuses(level)
    return ctx


async def clan_add_xp(session, base, clan_id, pid=None, fish_xp=0.0, stars=0.0, flat=0.0, now_ms=None):
    """
    Атомарно (ETag + retry) начисляет опыт клану. fish_xp — опыт за улов участника pid,
    режется дневным потолком CLAN_FISH_XP_DAILY_CAP; stars — опыт за звёзды участника
    pid (без потолка); flat — опыт клану целиком, без участника (битвы, бонус за
    новичка, ручная поправка /clanxp — может быть отрицательным). Возвращает dict
    {gained, oldLevel, newLevel} или None при сбое записи.
    """
    if now_ms is None:
        now_ms = int(time_module.time() * 1000)
    day, month = _msk_day_key(now_ms), _msk_month_key(now_ms)
    url = f"{base}/clan_xp/{clan_id}.json{FB_AUTH}"
    newbie_crossed = False
    for _ in range(6):
        async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
            etag = resp.headers.get("ETag")
            data = await resp.json()
        data = dict(data) if isinstance(data, dict) else {}
        old_xp = float(data.get('xp') or 0)
        months = dict(data.get('months') or {})
        members = dict(data.get('members') or {})
        member_gain = 0.0
        newbie_crossed = False
        if pid:
            m = dict(members.get(pid) or {})
            if fish_xp > 0:
                if m.get('day') != day:
                    m['day'], m['dayFish'] = day, 0.0
                room = max(0.0, CLAN_FISH_XP_DAILY_CAP - float(m.get('dayFish') or 0))
                add = min(float(fish_xp), room)
                m['dayFish'] = round(float(m.get('dayFish') or 0) + add, 4)
                member_gain += add
            member_gain += max(0.0, float(stars or 0))
            if member_gain > 0:
                before = float(m.get('total') or 0)
                m['total'] = round(before + member_gain, 4)
                m_months = dict(m.get('months') or {})
                m_months[month] = round(float(m_months.get(month) or 0) + member_gain, 4)
                m['months'] = m_months
                if not m.get('newbieDone') and before < CLAN_NEWBIE_XP <= m['total']:
                    m['newbieDone'] = True
                    newbie_crossed = True
            members[pid] = m
        gain = member_gain + float(flat or 0)
        member_day_fish = float(members[pid].get('dayFish') or 0) if pid and members.get(pid, {}).get('day') == day else 0.0
        if gain == 0:
            lv0 = clan_effective_level(old_xp, data.get('battles') or 0, data.get('levelFloor') or 1)
            return {'gained': 0.0, 'oldLevel': lv0, 'newLevel': lv0, 'memberDayFish': member_day_fish}
        new_xp = max(0.0, round(old_xp + gain, 4))
        months[month] = round(float(months.get(month) or 0) + gain, 4)
        data.update(xp=new_xp, months=months, members=members)
        headers = {"If-Match": etag} if etag else {}
        async with session.put(url, json=data, headers=headers) as put_resp:
            if put_resp.status == 412:
                continue
            if put_resp.status not in (200, 204):
                return None
            break
    else:
        return None
    _clan_ctx_invalidate(clan_id)
    old_level = clan_effective_level(old_xp, data.get('battles') or 0, data.get('levelFloor') or 1)
    new_level = clan_effective_level(new_xp, data.get('battles') or 0, data.get('levelFloor') or 1)
    xp_level_new = clan_level_for_xp(new_xp)
    if xp_level_new > clan_level_for_xp(old_xp) and xp_level_new > new_level:
        # Опыт перешагнул порог, но уровень держит правило битв — сообщаем админу (раз на порог)
        _spawn_bg(_clan_gate_admin_note(clan_id, xp_level_new, new_level, int(data.get('battles') or 0), new_xp))
    if newbie_crossed and pid:
        await _clan_newbie_bonus(session, base, clan_id, pid, now_ms)
    if new_level != old_level:
        await _clan_on_level_change(session, base, clan_id, old_level, new_level)
    return {'gained': gain, 'oldLevel': old_level, 'newLevel': new_level, 'memberDayFish': member_day_fish}


# Буфер опыта за улов: (clan_id, pid) -> накопленный XP. Раньше каждый /actions участника
# клана читал и писал clan_xp/{id} в Firebase (раз в несколько секунд у каждого игрока).
_CLAN_FISH_PENDING = {}
# (clan_id, pid) -> день (МСК), в который участник уже упёрся в CLAN_FISH_XP_DAILY_CAP —
# до следующего дня его улов вообще не копим и в Firebase не ходим.
_CLAN_FISH_CAPPED = {}


def queue_clan_fish_xp(clan_id, pid, fish_xp, now_ms):
    key = (clan_id, pid)
    if _CLAN_FISH_CAPPED.get(key) == _msk_day_key(now_ms):
        return
    _CLAN_FISH_PENDING[key] = _CLAN_FISH_PENDING.get(key, 0.0) + fish_xp


async def flush_clan_fish_xp():
    """Записывает накопленный опыт за улов в Firebase (clan_add_xp режет дневным потолком)."""
    if not _CLAN_FISH_PENDING:
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    batch = dict(_CLAN_FISH_PENDING)
    _CLAN_FISH_PENDING.clear()
    now_ms = int(time_module.time() * 1000)
    day = _msk_day_key(now_ms)
    sem = asyncio.Semaphore(8)
    async with aiohttp.ClientSession() as session:
        async def one(key, xp):
            clan_id, pid = key
            async with sem:
                try:
                    res = await clan_add_xp(session, base, clan_id, pid=pid, fish_xp=xp, now_ms=now_ms)
                except Exception as e:
                    res = None
                    print(f"flush_clan_fish_xp {pid}: {e}")
            if res is None:
                # не записалось — вернём в буфер до следующего раза
                _CLAN_FISH_PENDING[key] = _CLAN_FISH_PENDING.get(key, 0.0) + xp
            elif res.get('memberDayFish', 0) >= CLAN_FISH_XP_DAILY_CAP - 1e-6:
                _CLAN_FISH_CAPPED[key] = day
        await asyncio.gather(*[one(k, v) for k, v in batch.items()])
    for k in [k for k, d in _CLAN_FISH_CAPPED.items() if d != day]:
        _CLAN_FISH_CAPPED.pop(k, None)


async def clan_fish_flush_loop():
    while True:
        await asyncio.sleep(CLAN_FISH_FLUSH_SEC)
        try:
            await flush_clan_fish_xp()
        except Exception as e:
            print(f"Ошибка clan_fish_flush_loop: {e}")


async def _clan_newbie_bonus(session, base, clan_id, pid, now_ms):
    """+50 XP клану, когда новичок сам принёс первые 100 XP — один раз за ВСЮ жизнь
    игрока (флаг clan_newbie_done/{pid}), чтобы капитан не крутил приём-исключение."""
    flag_url = f"{base}/clan_newbie_done/{pid}.json{FB_AUTH}"
    try:
        for _ in range(4):
            async with session.get(flag_url, headers={"X-Firebase-ETag": "true"}) as resp:
                etag = resp.headers.get("ETag")
                done = await resp.json()
            if done:
                return
            headers = {"If-Match": etag} if etag else {}
            async with session.put(flag_url, json={'clanId': clan_id, 'ts': now_ms}, headers=headers) as put_resp:
                if put_resp.status == 412:
                    continue
                if put_resp.status not in (200, 204):
                    return
                break
        else:
            return
        await clan_add_xp(session, base, clan_id, flat=CLAN_NEWBIE_BONUS_XP, now_ms=now_ms)
    except Exception as e:
        print(f"_clan_newbie_bonus: {e}")


async def _clan_on_level_change(session, base, clan_id, old_level, new_level):
    """Новый уровень: пишем его в clans/{id}/level и в leaderboard каждого участника
    (значок в таблице лидеров), а при росте — поздравляем участников."""
    try:
        await session.patch(f"{base}/clans/{clan_id}.json{FB_AUTH}", json={'level': new_level})
        async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as resp:
            clan_data = await resp.json()
        if not isinstance(clan_data, dict):
            return
        name = clan_data.get('name', '')
        captain_id = clan_data.get('captainId')
        if captain_id and new_level > old_level:
            try:
                await award_badge(f"tg_{captain_id}", 'captain', _badge_tier_for(new_level, BADGE_DEFS['captain']['thresholds']),
                                   int(time_module.time() * 1000))
            except Exception as e:
                print(f"[badges] captain {captain_id}: {e}")
        for mpid, m in (clan_data.get('members') or {}).items():
            try:
                await session.patch(f"{base}/leaderboard/{mpid}.json{FB_AUTH}", json={'clanLevel': new_level})
            except Exception:
                pass
            if new_level <= old_level or not isinstance(m, dict) or not m.get('userId'):
                continue
            try:
                if await _player_lang(session, base, mpid) == 'en':
                    text = f"🛡 Your clan «{name}» reached level {new_level}! Open the Clan tab to see the new bonuses."
                else:
                    text = f"🛡 Твой клан «{name}» достиг {new_level} уровня! Загляни во вкладку «Клан» — там новые бонусы."
                await bot.send_message(int(m['userId']), text)
            except Exception:
                pass
    except Exception as e:
        print(f"_clan_on_level_change: {e}")


async def _clan_level_value(session, base, clan_id):
    """Текущий уровень клана для значка в leaderboard при вступлении."""
    try:
        return clan_effective_level_of(await _clan_level_fields(session, base, clan_id))
    except Exception:
        return 1


async def clan_award_stars_xp(user_id, stars, payload):
    """XP клану за покупку за звёзды (1 XP за 1⭐) — вызывается из successful_payment.
    Не для комиссии за вывод и взносов в битвы (см. CLAN_STARS_XP_EXCLUDED_PREFIXES)."""
    if not stars or payload.startswith(CLAN_STARS_XP_EXCLUDED_PREFIXES):
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                clan_id = await resp.json()
            if not clan_id:
                return
            async with session.get(f"{base}/clans/{clan_id}/members/{pid}/joinedAt.json{FB_AUTH}") as resp2:
                if await resp2.json() is None:
                    return
            await clan_add_xp(session, base, clan_id, pid=pid, stars=float(stars))
    except Exception as e:
        print(f"clan_award_stars_xp: {e}")


async def clan_award_tournament_start(session, base, tdata):
    """Гонка клановой битвы стартовала: обоим кланам +100 XP за участие и каждому
    оплатившему участнику — XP за его взнос (1 XP за 1⭐)."""
    amount_default = tdata.get('amountPerPerson', 0)
    for clan_key, part_key in (('initiatorClanId', 'participantsA'), ('acceptedByClanId', 'participantsB')):
        clan_id = tdata.get(clan_key)
        if not clan_id:
            continue
        try:
            await clan_add_xp(session, base, clan_id, flat=CLAN_TOUR_PARTICIPATION_XP)
            for ppid, v in (tdata.get(part_key) or {}).items():
                paid = (v.get('amount') if isinstance(v, dict) else None) or amount_default
                async with session.get(f"{base}/clans/{clan_id}/members/{ppid}/joinedAt.json{FB_AUTH}") as resp:
                    in_clan = await resp.json() is not None
                if in_clan and paid:
                    await clan_add_xp(session, base, clan_id, pid=ppid, stars=float(paid))
        except Exception as e:
            print(f"clan_award_tournament_start {clan_id}: {e}")


def _clan_claim_period(kind, bonuses):
    """(period, limit) для бонуса kind при текущих бонусах. period: 'day'|'week'|'12h'."""
    if kind == 'energy':
        return 'day', bonuses['energyPerDay']
    if kind == 'ticket':
        return 'week', bonuses['ticketsPerWeek']
    if kind == 'boost':
        return 'week', bonuses['boostsPerWeek']
    if kind == 'spin':
        return bonuses['spinMode'], bonuses['spinLimit']
    return None, 0


def _clan_claim_left(cur, period, limit, now_ms):
    """(сколько ещё можно забрать сейчас, через сколько мс появится следующий)."""
    cur = cur if isinstance(cur, dict) else {}
    if not period or limit <= 0:
        return 0, None
    if period == '12h':
        wait = 12 * 3600 * 1000 - (now_ms - int(cur.get('last') or 0))
        return (1, None) if wait <= 0 else (0, wait)
    key = _msk_day_key(now_ms) if period == 'day' else _msk_week_key(now_ms)
    used = int(cur.get('n') or 0) if cur.get('k') == key else 0
    left = max(0, limit - used)
    if left:
        return left, None
    return 0, _msk_next_day_ms(now_ms) if period == 'day' else _msk_next_week_ms(now_ms)


async def clan_claim_reserve(session, base, pid, kind, period, limit, now_ms):
    """Атомарно занимает одно использование бонуса kind. Возвращает (ok, retry_after_ms)."""
    url = f"{base}/clan_claims/{pid}/{kind}.json{FB_AUTH}"
    for _ in range(6):
        async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
            etag = resp.headers.get("ETag")
            cur = await resp.json()
        left, wait = _clan_claim_left(cur, period, limit, now_ms)
        if left <= 0:
            return False, wait
        if period == '12h':
            new = {'last': now_ms, 'prev': (cur or {}).get('last') if isinstance(cur, dict) else None}
        else:
            key = _msk_day_key(now_ms) if period == 'day' else _msk_week_key(now_ms)
            used = int(cur.get('n') or 0) if isinstance(cur, dict) and cur.get('k') == key else 0
            new = {'k': key, 'n': used + 1, 'last': now_ms}
        headers = {"If-Match": etag} if etag else {}
        async with session.put(url, json=new, headers=headers) as put_resp:
            if put_resp.status == 412:
                continue
            return put_resp.status in (200, 204), None
    return False, None


async def clan_claim_release(session, base, pid, kind, period):
    """Возвращает занятое использование, если выдача бонуса сорвалась."""
    url = f"{base}/clan_claims/{pid}/{kind}.json{FB_AUTH}"
    try:
        for _ in range(6):
            async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
                etag = resp.headers.get("ETag")
                cur = await resp.json()
            if not isinstance(cur, dict):
                return
            new = dict(cur)
            if period == '12h':
                new['last'] = cur.get('prev') or 0
            else:
                new['n'] = max(0, int(cur.get('n') or 0) - 1)
            headers = {"If-Match": etag} if etag else {}
            async with session.put(url, json=new, headers=headers) as put_resp:
                if put_resp.status == 412:
                    continue
                return
    except Exception:
        pass


_CLAN_MONTH_CACHE = {'ts': 0, 'month': None, 'rows': []}


async def _clan_month_standings(session, base, month_key, now_ms):
    """[(clanId, xp за месяц)] по убыванию — для «Клана месяца» в /clan_status, кэш 60с."""
    c = _CLAN_MONTH_CACHE
    if c['month'] == month_key and now_ms - c['ts'] < 60000:
        return c['rows']
    async with session.get(f"{base}/clan_xp.json{FB_AUTH}") as resp:
        all_xp = await resp.json()
    rows = []
    if isinstance(all_xp, dict):
        for cid, d in all_xp.items():
            if isinstance(d, dict):
                v = float((d.get('months') or {}).get(month_key) or 0)
                if v > 0:
                    rows.append((cid, v))
    rows.sort(key=lambda x: x[1], reverse=True)
    c.update(ts=now_ms, month=month_key, rows=rows)
    return rows


def _clan_month_time_ok(joined_at, month_key):
    """Проходит ли участник по сроку для «Клана месяца»: в клане с начала месяца или
    наберёт в нём не меньше CLAN_MONTH_MIN_DAYS к концу месяца."""
    start, end = _msk_month_bounds_ms(month_key)
    joined_at = int(joined_at or 0)
    return joined_at <= start or end - joined_at >= CLAN_MONTH_MIN_DAYS * 24 * 3600 * 1000


async def _clan_progress_view(session, base, clan_id, clan_data, pid):
    """Всё про уровень клана для вкладки «Клан»: опыт, вклад каждого участника, место
    в «Клане месяца» и бонусы самого игрока (что действует и что можно забрать)."""
    now_ms = int(time_module.time() * 1000)
    day, month = _msk_day_key(now_ms), _msk_month_key(now_ms)
    async with session.get(f"{base}/clan_xp/{clan_id}.json{FB_AUTH}") as resp:
        xd = await resp.json()
    xd = xd if isinstance(xd, dict) else {}
    xp = float(xd.get('xp') or 0)
    level = clan_effective_level_of(xd)
    battles = int(xd.get('battles') or 0)
    xstats = xd.get('members') or {}
    contrib = []
    for mpid, m in (clan_data.get('members') or {}).items():
        if not isinstance(m, dict):
            continue
        st = xstats.get(mpid) if isinstance(xstats.get(mpid), dict) else {}
        month_xp = float((st.get('months') or {}).get(month) or 0)
        time_ok = _clan_month_time_ok(m.get('joinedAt'), month)
        contrib.append({
            'pid': mpid, 'name': m.get('name', ''), 'username': m.get('username', ''),
            'today': round(float(st.get('dayFish') or 0) if st.get('day') == day else 0.0, 1),
            'month': round(month_xp, 1), 'total': round(float(st.get('total') or 0), 1),
            'monthTimeOk': time_ok, 'monthQualifies': time_ok and month_xp >= CLAN_MONTH_MIN_XP,
            'joinedAt': m.get('joinedAt', 0),
        })
    contrib.sort(key=lambda r: r['month'], reverse=True)

    rows = await _clan_month_standings(session, base, month, now_ms)
    month_xp_clan = float((xd.get('months') or {}).get(month) or 0)
    rank = next((i + 1 for i, (cid, _) in enumerate(rows) if cid == clan_id), None)
    leader = None
    if rows:
        async with session.get(f"{base}/clans/{rows[0][0]}/name.json{FB_AUTH}") as resp:
            leader = {'name': await resp.json() or '', 'xp': round(rows[0][1], 1), 'isMine': rows[0][0] == clan_id}

    async with session.get(f"{base}/saves/{pid}/ulocs.json{FB_AUTH}") as resp:
        ulocs = await resp.json() or ['pond']
    ctx = await clan_bonus_ctx(session, base, pid, {'clanId': clan_id, 'ulocs': ulocs}, now_ms)
    async with session.get(f"{base}/clan_claims/{pid}.json{FB_AUTH}") as resp:
        claims_raw = await resp.json()
    claims_raw = claims_raw if isinstance(claims_raw, dict) else {}
    claims = {}
    for kind in ('energy', 'ticket', 'boost', 'spin'):
        period, limit = _clan_claim_period(kind, ctx['bonuses'])
        left, wait = _clan_claim_left(claims_raw.get(kind), period, limit, now_ms)
        claims[kind] = {'left': left, 'limit': limit, 'period': period, 'waitMs': wait}
    return {
        'xp': round(xp, 1), 'level': level,
        'levelXp': CLAN_LEVEL_XP[level - 1],
        'nextXp': CLAN_LEVEL_XP[level] if level < len(CLAN_LEVEL_XP) else None,
        'legend': level >= 10,
        # Опыта на следующий уровень хватает, но нужна завершённая битва (правило с 09.10.2026)
        'battles': battles,
        'needBattle': level < len(CLAN_LEVEL_XP) and level + 1 >= CLAN_BATTLE_GATE_FROM_LEVEL
                      and xp >= CLAN_LEVEL_XP[level] and clan_level_for_battles(battles) < level + 1,
        # сколько ещё завершённых битв нужно на следующий уровень (с 07.11 — новые на каждый уровень)
        'battlesNeeded': (max(0, clan_battles_total_for(level + 1) - battles) if level < len(CLAN_LEVEL_XP) else 0),
        'contrib': contrib, 'fishXpDailyCap': CLAN_FISH_XP_DAILY_CAP,
        'month': {'key': month, 'xp': round(month_xp_clan, 1), 'rank': rank, 'clans': len(rows),
                  'leader': leader, 'rewardStars': CLAN_MONTH_REWARD_STARS, 'minXp': CLAN_MONTH_MIN_XP},
        'me': {'eligible': ctx['eligible'], 'reason': ctx['reason'],
               'bonusFromMs': int(ctx['joinedAt'] or 0) + CLAN_BONUS_DELAY_MS if ctx['joinedAt'] else None,
               'bonuses': ctx['bonuses'], 'claims': claims,
               'premium': await is_premium(int(pid[3:]))},
    }


async def badges_list(request):
    """Все значки игрока (badges/{pid}) — опрашивается, только когда игрок САМ открывает
    экран значков в профиле, не в тике. Узел маленький (десятки полей максимум), в отличие
    от saves/leaderboard дорогим чтением не является."""
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/badges/{pid}.json{FB_AUTH}") as r:
                badges = await r.json()
            async with session.get(f"{base}/badge_stats/{pid}.json{FB_AUTH}") as r2:
                stats = await r2.json()
            async with session.get(f"{base}/saves/{pid}/lotteryStats.json{FB_AUTH}") as r3:
                lottery_stats = await r3.json()
            async with session.get(f"{base}/saves/{pid}/peakCoins.json{FB_AUTH}") as r4:
                peak_coins = await r4.json()
            async with session.get(f"{base}/stars_payments/{pid}.json{FB_AUTH}") as r5:
                stars_payments = await r5.json()
            gta6_caught = gta6_baseline = None
            if EVENT_GTA6_START_MS <= int(time_module.time() * 1000) < EVENT_GTA6_END_MS:
                async with session.get(f"{base}/saves/{pid}/caught.json{FB_AUTH}") as r6:
                    gta6_caught = await r6.json()
                async with session.get(f"{base}/saves/{pid}/gta6Baseline.json{FB_AUTH}") as r7:
                    gta6_baseline = await r7.json()
            halfyear_caught = halfyear_baseline = None
            if EVENT_HALFYEAR_START_MS <= int(time_module.time() * 1000) < EVENT_HALFYEAR_END_MS:
                async with session.get(f"{base}/saves/{pid}/caught.json{FB_AUTH}") as r8:
                    halfyear_caught = await r8.json()
                async with session.get(f"{base}/saves/{pid}/halfyearBaseline.json{FB_AUTH}") as r9:
                    halfyear_baseline = await r9.json()
            newyear2027_caught = newyear2027_baseline = None
            if EVENT_NEWYEAR2027_START_MS <= int(time_module.time() * 1000) < EVENT_NEWYEAR2027_END_MS:
                async with session.get(f"{base}/saves/{pid}/caught.json{FB_AUTH}") as r10:
                    newyear2027_caught = await r10.json()
                async with session.get(f"{base}/saves/{pid}/newyear2027Baseline.json{FB_AUTH}") as r11:
                    newyear2027_baseline = await r11.json()
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)
    # Текущие значения "счётных" серий — чтобы игра могла показать "сейчас X из нужных Y",
    # а не только сам факт получения значка. Ключи — id значка (а не название поля в
    # badge_stats), чтобы клиенту не пришлось знать внутреннюю структуру badge_stats.
    stats = stats if isinstance(stats, dict) else {}
    values = {}
    for field, badge_id in _BADGE_COUNTER_TO_SERIES.items():
        v = stats.get(field)
        if isinstance(v, (int, float)):
            values[badge_id] = v
    values['gambler'] = _lottery_total_spins(lottery_stats)
    values['boot'] = _lottery_boot_count(lottery_stats)
    if isinstance(peak_coins, (int, float)):
        values['millionaire'] = peak_coins
    # patron/premium — показываем ПОЛНУЮ историю из stars_payments/{pid}, не badge_stats
    # (starsSpent/premiumMonths там растут только живыми платежами с 13.11, когда эти
    # счётчики появились — платежи ДО этой даты в них никогда не попадали, из-за чего
    # уровень значка мог быть верно досчитан через /badgesmigrate, а прогресс на экране
    # всё равно показывал "0" или заниженную сумму. Повод — @mapitom, 18.11).
    if isinstance(stars_payments, dict) and stars_payments:
        entries = [p for p in stars_payments.values() if isinstance(p, dict)]
        values['patron'] = sum(float(p.get('amount') or 0) for p in entries)
        values['premium'] = sum(1 for p in entries if p.get('label') == 'Premium подписка')
    # Именная медаль "1000 рыб за день GTA 6" — у именных медалей (в отличие от обычных
    # значков) своего прогресс-бара вообще нет, экран детали показывал только "не
    # получено" без цифры (поймано вживую 19.11). gta6Baseline отсутствует, если игрок
    # ещё не действовал сегодня — тогда честно 0, а не весь caught.
    if isinstance(gta6_caught, (int, float)):
        base_val = gta6_baseline if isinstance(gta6_baseline, (int, float)) else gta6_caught
        values['event_gta6'] = max(0, gta6_caught - base_val)
    if isinstance(halfyear_caught, (int, float)):
        base_val = halfyear_baseline if isinstance(halfyear_baseline, (int, float)) else halfyear_caught
        values['event_halfyear'] = max(0, halfyear_caught - base_val)
    if isinstance(newyear2027_caught, (int, float)):
        base_val = newyear2027_baseline if isinstance(newyear2027_baseline, (int, float)) else newyear2027_caught
        values['event_newyear2027'] = max(0, newyear2027_caught - base_val)
    return web.json_response({'ok': True, 'badges': badges or {}, 'values': values}, headers=CORS)


async def link_wallet(request):
    """Привязка TON-кошелька через TonConnect (16.11) — закрытый узел linked_wallets/{pid}
    = {wallet, linkedAt}. Нужен для будущего автодохода от NFT нашей коллекции на кошельке
    (отдельная, ещё не реализованная часть) и позже — для вывода строго на привязанный
    адрес (решение Саши 16.11). Само подключение кошелька через TonConnect уже требует,
    чтобы игрок подтвердил его в СВОЁМ приложении кошелька — в отличие от текстового поля
    при выводе, адрес нельзя подделать, просто вписав чужой.
    Правило «один кошелёк — один игрок» действует и здесь — тот же узел wallet_owner, что
    и при выводе (wallet_owner_other/wallet_claim), иначе один кошелёк можно было бы
    привязать к нескольким аккаунтам и задвоить будущий NFT-доход."""
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    user_id = real_user.get('id')
    if not user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    wallet = normalize_ton_address(data.get('wallet', ''))
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{user_id}"
    if not wallet:
        # Без wallet — просто узнать текущую привязку (открыли экран Настроек), ничего не пишем.
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/linked_wallets/{pid}.json{FB_AUTH}") as r:
                    cur = await r.json()
        except Exception as e:
            return web.json_response({'error': str(e)}, status=500, headers=CORS)
        # normalize_ton_address тут тоже на случай, если кошелёк сохранился в "сыром" виде
        # до этого фикса (17.11) — чинит отображение задним числом, без отдельной миграции.
        return web.json_response({'ok': True, 'wallet': normalize_ton_address((cur or {}).get('wallet'))}, headers=CORS)

    other = await wallet_owner_other(user_id, wallet)
    if other:
        is_ru = str(real_user.get('language_code') or '').startswith('ru')
        msg = ('Этот кошелёк уже привязан к другому аккаунту. Правило: один кошелёк — один игрок.'
               if is_ru else
               'This wallet is already linked to another account. Rule: one wallet — one player.')
        return web.json_response({'error': msg, 'code': 'wallet_taken'}, status=400, headers=CORS)

    await wallet_claim(user_id, wallet)
    try:
        async with aiohttp.ClientSession() as session:
            await session.put(f"{base}/linked_wallets/{pid}.json{FB_AUTH}",
                               json={'wallet': wallet, 'linkedAt': int(time_module.time() * 1000)})
            # Сбрасываем nftCheckedAt, чтобы доход от NFT (см. NFT_INCOME_RATE_PER_SEC)
            # проверился на СЛЕДУЮЩЕМ /actions, а не ждал до NFT_HOLDINGS_CHECK_INTERVAL_MS.
            await session.patch(f"{base}/saves/{pid}.json{FB_AUTH}", json={'nftCheckedAt': 0})
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)
    return web.json_response({'ok': True, 'wallet': wallet}, headers=CORS)


async def clan_status(request):
    """
    Статус клановой фичи для игрока. Поле isTester всегда True — оставлено ради
    закэшированных в Telegram старых версий index.html, которые без него показывали
    заглушку «в разработке». Новый фронт его не читает.
    Если у игрока уже есть клан — сразу отдаёт его данные, чтобы вкладка не мигала
    пустым состоянием при открытии. Если клана нет — вместо этого отдаёт список
    активных входящих приглашений (см. /clan_invite и /clan_invite_respond).
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"

    # Этот эндпоинт опрашивается фронтом раз в 60 секунд у ЛЮБОГО игрока — удобная точка, чтобы кэшировать его язык для пушей «третьим
    # лицам» (см. _cache_player_lang). Best-effort, не должно мешать основному ответу.
    try:
        async with aiohttp.ClientSession() as lang_session:
            await _cache_player_lang(lang_session, base, pid, real_user.get('language_code'))
    except Exception:
        pass


    clan = None
    invites = []
    my_join_request = None
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                clan_id = await resp.json()
            if clan_id:
                async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as resp2:
                    clan_data = await resp2.json()
                if isinstance(clan_data, dict):
                    clan = _clan_public(clan_id, clan_data, real_user_id)
                    # Флаг для фронта — блокировать/подсвечивать кнопку «Распустить клан» и
                    # «Удалить» у конкретных участников заранее, а не только по ошибке сервера.
                    has_unresolved, paid_pids, tour_summary = await _clan_unresolved_tournament_info(session, base, clan_id, cached=True)
                    clan['hasUnresolvedTournament'] = has_unresolved
                    clan['tournamentLockedPids'] = list(paid_pids)
                    clan['iAmLocked'] = pid in paid_pids
                    clan['activeTournament'] = tour_summary
                    cb = clan_data.get('boost') if isinstance(clan_data.get('boost'), dict) else None
                    clan['boost'] = cb if cb and int(cb.get('until') or 0) > int(time_module.time() * 1000) else None
                    try:
                        clan['progress'] = await _clan_progress_view(session, base, clan_id, clan_data, pid)
                    except Exception as e:
                        print(f"_clan_progress_view {clan_id}: {e}")
                        clan['progress'] = None
                    if clan['isCaptain']:
                        # Заявки от чужих игроков, которые "постучались" в этот клан
                        # (см. clan_join_request) — капитан принимает/отклоняет их прямо
                        # с главного экрана клана, отдельного перехода никуда не нужно.
                        async with session.get(f"{base}/clan_join_requests/{clan_id}.json{FB_AUTH}") as jresp:
                            raw_join_reqs = await jresp.json()
                        join_reqs = []
                        if isinstance(raw_join_reqs, dict):
                            for jpid, jr in raw_join_reqs.items():
                                if not isinstance(jr, dict):
                                    continue
                                join_reqs.append({
                                    'userId': jr.get('userId'),
                                    'name': jr.get('name', ''),
                                    'username': jr.get('username', ''),
                                    'sentAt': jr.get('sentAt', 0),
                                })
                            join_reqs.sort(key=lambda x: x['sentAt'], reverse=True)
                        clan['joinRequests'] = join_reqs
            else:
                async with session.get(f"{base}/pending_clan_invites/{pid}.json{FB_AUTH}") as iresp:
                    raw_invites = await iresp.json()
                if isinstance(raw_invites, dict):
                    for cid, inv in raw_invites.items():
                        if not isinstance(inv, dict):
                            continue
                        invites.append({
                            'clanId': cid,
                            'clanName': inv.get('clanName', ''),
                            'fromCaptainId': inv.get('fromCaptainId'),
                            'fromUsername': inv.get('fromUsername', ''),
                            'sentAt': inv.get('sentAt', 0),
                        })
                    invites.sort(key=lambda x: x['sentAt'], reverse=True)
                async with session.get(f"{base}/saves/{pid}/clanJoinRequest.json{FB_AUTH}") as jrresp:
                    jr_data = await jrresp.json()
                if isinstance(jr_data, dict) and jr_data.get('clanId'):
                    if int(time_module.time() * 1000) - int(jr_data.get('sentAt') or 0) >= CLAN_JOIN_REQUEST_TTL_MS:
                        await _drop_clan_join_request(session, base, pid, jr_data)  # устарела — игрок снова может стучаться
                    else:
                        my_join_request = {'clanId': jr_data.get('clanId'), 'clanName': jr_data.get('clanName', ''), 'sentAt': jr_data.get('sentAt', 0)}
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    return web.json_response({'ok': True, 'isTester': True, 'clan': clan, 'invites': invites, 'myJoinRequest': my_join_request}, headers=CORS)


def _req_lang_ru(tg_user):
    return str((tg_user or {}).get('language_code') or 'ru').startswith('ru')


async def _read_verified_user(request):
    """(data, tg_user, real_user_id) из тела запроса с проверенным initData или
    (None, None, web.Response) с готовой ошибкой."""
    try:
        data = await request.json()
    except Exception:
        return None, None, web.json_response({'error': 'bad json'}, status=400, headers=CORS)
    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return None, None, web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        tg_user = json.loads(verified.get('user', '{}'))
    except Exception:
        tg_user = {}
    if not tg_user.get('id'):
        return None, None, web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    return data, tg_user, tg_user['id']


async def clan_claim(request):
    """
    Игрок забирает бонус уровня клана: kind = energy | ticket | boost (+ boost — какой
    бустер из CLAN_FREE_BOOSTS). Крутки лотереи идут через /lottery_spin с via='clan'.
    Сначала атомарно занимаем использование (clan_claims/{pid}), потом выдаём; если
    выдача сорвалась — возвращаем использование обратно.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    data, tg_user, real_user_id = await _read_verified_user(request)
    if data is None:
        return real_user_id
    if await user_is_banned(real_user_id):
        return banned_response()
    ru = _req_lang_ru(tg_user)
    kind = str(data.get('kind', ''))
    boost_id = str(data.get('boost', ''))
    if kind not in ('energy', 'ticket', 'boost') or (kind == 'boost' and boost_id not in CLAN_FREE_BOOSTS):
        return web.json_response({'error': 'invalid request'}, status=400, headers=CORS)
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    saves_url = f"{base}/saves/{pid}.json{FB_AUTH}"
    now_ms = int(time_module.time() * 1000)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(saves_url) as resp:
                sv = await resp.json() or {}
            ctx = await clan_bonus_ctx(session, base, pid, sv, now_ms)
            if not ctx['member']:
                return web.json_response({'error': 'ты не в клане' if ru else "you're not in a clan"}, status=400, headers=CORS)
            if not ctx['eligible']:
                if ctx['reason'] == 'pond':
                    msg = 'Бонусы клана работают на Реке и дальше 🏞' if ru else 'Clan bonuses work on the River and beyond 🏞'
                else:
                    msg = 'Бонусы начнут действовать через 3 дня после вступления' if ru else 'Bonuses start 3 days after joining'
                return web.json_response({'error': msg, 'code': ctx['reason']}, status=403, headers=CORS)
            period, limit = _clan_claim_period(kind, ctx['bonuses'])
            if limit <= 0:
                return web.json_response({'error': 'откроется на более высоком уровне клана' if ru else 'unlocks at a higher clan level'}, status=403, headers=CORS)
            ok, wait = await clan_claim_reserve(session, base, pid, kind, period, limit, now_ms)
            if not ok:
                return web.json_response({'error': 'cooldown', 'retry_after_ms': wait}, status=429, headers=CORS)

            result = {'ok': True, 'kind': kind}
            granted = False
            try:
                if kind == 'boost':
                    async with session.put(f"{base}/pending_boosts/{pid}/{boost_id}.json{FB_AUTH}", json=now_ms) as presp:
                        granted = presp.status in (200, 204)
                    result['boost'] = boost_id
                else:
                    is_prem = await is_premium(real_user_id)
                    max_energy = (150 if is_prem else 100) + ctx['bonuses']['maxEnergy']
                    for _ in range(6):
                        async with session.get(saves_url, headers={"X-Firebase-ETag": "true"}) as resp:
                            etag = resp.headers.get("ETag")
                            sv = await resp.json() or {}
                        merged = dict(sv)
                        if kind == 'energy':
                            last_upd = sv.get('lastEnergyUpdate') or now_ms
                            prev = float(sv.get('energy', max_energy) if sv.get('energy') is not None else max_energy)
                            cur = energy_now(prev, (now_ms - last_upd) / 1000, max_energy)
                            final = round(max(cur, min(max_energy, cur + (50 if is_prem else 25))) * 100) / 100
                            merged.update({'energy': final, 'lastEnergyUpdate': now_ms})
                            result.update(energy=final, maxEnergy=max_energy)
                        else:
                            merged['truckTickets'] = (sv.get('truckTickets') or 0) + 1
                            result['truckTickets'] = merged['truckTickets']
                        headers = {"If-Match": etag} if etag else {}
                        async with session.put(saves_url, json=merged, headers=headers) as put_resp:
                            if put_resp.status == 412:
                                continue
                            granted = put_resp.status in (200, 204)
                            break
            finally:
                if not granted:
                    await clan_claim_release(session, base, pid, kind, period)
            if not granted:
                return web.json_response({'error': 'не удалось выдать бонус, попробуй ещё раз' if ru else "couldn't grant the bonus, try again"}, status=500, headers=CORS)
            return web.json_response(result, headers=CORS)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)


async def clan_transfer_captain(request):
    """Капитан передаёт капитанство другому участнику. Нельзя, пока у клана идёт
    клановая битва (те же правила, что для выхода/исключения/роспуска)."""
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    data, tg_user, real_user_id = await _read_verified_user(request)
    if data is None:
        return real_user_id
    ru = _req_lang_ru(tg_user)
    target_user_id = str(data.get('target_user_id', '')).strip()
    if not target_user_id.isdigit() or int(target_user_id) == real_user_id:
        return web.json_response({'error': 'invalid target'}, status=400, headers=CORS)
    target_pid = f"tg_{target_user_id}"
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                clan_id = await resp.json()
            if not clan_id:
                return web.json_response({'error': 'у тебя нет клана' if ru else 'you have no clan'}, status=400, headers=CORS)
            has_unresolved, _, _ = await _clan_unresolved_tournament_info(session, base, clan_id)
            if has_unresolved:
                return web.json_response({'error': 'пока идёт клановая битва, передать капитанство нельзя' if ru else "can't transfer captaincy during a clan battle"}, status=400, headers=CORS)
            url = f"{base}/clans/{clan_id}.json{FB_AUTH}"
            for _ in range(6):
                async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
                    etag = resp.headers.get("ETag")
                    clan_data = await resp.json()
                if not isinstance(clan_data, dict):
                    return web.json_response({'error': 'клан не найден' if ru else 'clan not found'}, status=400, headers=CORS)
                if clan_data.get('captainId') != real_user_id:
                    return web.json_response({'error': 'передать капитанство может только капитан' if ru else 'only the captain can transfer captaincy'}, status=403, headers=CORS)
                members = dict(clan_data.get('members') or {})
                if target_pid not in members or not isinstance(members[target_pid], dict):
                    return web.json_response({'error': 'этот игрок не в твоём клане' if ru else "this player isn't in your clan"}, status=400, headers=CORS)
                if isinstance(members.get(pid), dict):
                    members[pid] = {**members[pid], 'role': 'member'}
                members[target_pid] = {**members[target_pid], 'role': 'captain'}
                clan_data['members'] = members
                clan_data['captainId'] = int(target_user_id)
                headers = {"If-Match": etag} if etag else {}
                async with session.put(url, json=clan_data, headers=headers) as put_resp:
                    if put_resp.status == 412:
                        continue
                    if put_resp.status not in (200, 204):
                        return web.json_response({'error': f'clan PUT failed: {put_resp.status}'}, status=500, headers=CORS)
                    break
            else:
                return web.json_response({'error': 'internal: too many conflicts'}, status=500, headers=CORS)
            try:
                name = clan_data.get('name', '')
                if await _player_lang(session, base, target_pid) == 'en':
                    text = f"👑 You are now the captain of the clan «{name}»!"
                else:
                    text = f"👑 Теперь ты капитан клана «{name}»!"
                await bot.send_message(int(target_user_id), text)
            except Exception:
                pass
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)
    return web.json_response({'ok': True}, headers=CORS)


async def clan_create(request):
    """
    Создание клана — создатель сразу становится капитаном и единственным участником.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)


    name = str(data.get('name', '')).strip()
    # Только латинские буквы и цифры — без пробелов, кириллицы и спецсимволов.
    # isascii()+isalnum() вместе дают ровно A-Z/a-z/0-9 (isalnum() один пропустил бы
    # и юникодные буквы/цифры, поэтому нужны обе проверки).
    if not name.isascii() or not name.isalnum():
        return web.json_response(
            {'error': 'название — только латинские буквы и цифры, без пробелов'},
            status=400, headers=CORS
        )
    if len(name) < CLAN_NAME_MIN or len(name) > CLAN_NAME_MAX:
        return web.json_response(
            {'error': f'название должно быть от {CLAN_NAME_MIN} до {CLAN_NAME_MAX} символов'},
            status=400, headers=CORS
        )

    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    now_ms = int(time.time() * 1000)

    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/banned/{real_user_id}.json{FB_AUTH}") as bresp:
                ban_val = await bresp.json()
                if is_ban_active(ban_val, now_ms):
                    ban_until_out = ban_val if isinstance(ban_val, (int, float)) else None
                    return web.json_response({'error': 'account banned', 'banned_until': ban_until_out}, status=403, headers=CORS)
            saves_url = f"{base}/saves/{pid}.json{FB_AUTH}"
            async with session.get(saves_url, headers={"X-Firebase-ETag": "true"}) as resp:
                etag = resp.headers.get("ETag")
                sv = await resp.json()
            sv = sv or {}
            if sv.get('clanId'):
                return web.json_response({'error': 'ты уже состоишь в клане'}, status=400, headers=CORS)

            async with session.get(f"{base}/clans.json{FB_AUTH}") as cresp:
                existing_clans = await cresp.json()
            existing_clans = existing_clans or {}
            name_lower = name.lower()
            for _cid, _cdata in existing_clans.items():
                if isinstance(_cdata, dict) and str(_cdata.get('name', '')).lower() == name_lower:
                    return web.json_response({'error': 'клан с таким названием уже есть'}, status=400, headers=CORS)

            player_name = sv.get('playerName') or real_user.get('username') or real_user.get('first_name') or f"Игрок {real_user_id}"
            player_username = real_user.get('username', '')
            if not player_username:
                # initData не всегда содержит username (например, если игрок открыл
                # мини-апп способом, где Telegram его не передаёт) — подстраховываемся
                # тем же полем leaderboard/{pid}/username, которым уже пользуется
                # /clan_referrals и которое туда пишет обычный игровой /sync.
                try:
                    async with session.get(f"{base}/leaderboard/{pid}/username.json{FB_AUTH}") as uresp:
                        player_username = (await uresp.json()) or ''
                except Exception:
                    pass
            clan_payload = {
                'name': name,
                'captainId': real_user_id,
                'captainPid': pid,
                'membersCount': 1,
                'maxMembers': 2,
                'members': {
                    pid: {'userId': real_user_id, 'name': player_name, 'username': player_username, 'role': 'captain', 'joinedAt': now_ms}
                },
                'createdAt': now_ms,
            }
            async with session.post(f"{base}/clans.json{FB_AUTH}", json=clan_payload) as presp:
                if presp.status not in (200, 201):
                    return web.json_response({'error': f'clan create failed: {presp.status}'}, status=500, headers=CORS)
                push_result = await presp.json()
            clan_id = push_result.get('name') if isinstance(push_result, dict) else None
            if not clan_id:
                return web.json_response({'error': 'internal: no clan id'}, status=500, headers=CORS)

            # Firebase REST API поддерживает If-Match ТОЛЬКО с PUT, не с PATCH (PATCH с
            # If-Match всегда возвращает 400) — поэтому мёржим изменения поверх уже
            # прочитанного sv на стороне Python и пишем целиком через PUT.
            save_headers = {"If-Match": etag} if etag else {}
            merged_sv = dict(sv)
            merged_sv['clanId'] = clan_id
            merged_sv['clanName'] = name
            async with session.put(saves_url, json=merged_sv, headers=save_headers) as presp2:
                if presp2.status == 412:
                    # Кто-то параллельно успел вступить/создать клан между чтением и записью —
                    # откатываем только что созданный клан, чтобы не плодить клан-сироту без игроков.
                    await session.delete(f"{base}/clans/{clan_id}.json{FB_AUTH}")
                    return web.json_response({'error': 'не удалось создать — попробуй ещё раз'}, status=409, headers=CORS)
                if presp2.status not in (200, 204):
                    await session.delete(f"{base}/clans/{clan_id}.json{FB_AUTH}")
                    return web.json_response({'error': f'saves PUT failed: {presp2.status}'}, status=500, headers=CORS)

            # Зеркалим clanId в публичный leaderboard — по нему строится список рефералов
            # для приглашения (там нельзя ходить в приватные saves/ на каждого реферала).
            # Лучшая попытка: если не получилось, сам процесс создания клана уже не откатываем.
            try:
                await session.patch(f"{base}/leaderboard/{pid}.json{FB_AUTH}", json={'clanId': clan_id, 'clanLevel': await _clan_level_value(session, base, clan_id)})
            except Exception:
                pass
            # Очищаем входящие приглашения — капитан своего только что созданного клана
            # больше не может принять чьё-то чужое приглашение.
            try:
                await session.delete(f"{base}/pending_clan_invites/{pid}.json{FB_AUTH}")
            except Exception:
                pass
            # И свою собственную заявку на вступление в чужой клан (если успел постучаться
            # куда-то, а потом передумал и создал свой) — иначе она повиснет у чужого
            # капитана в списке заявок на игрока, который уже никогда не примет их клан.
            try:
                async with session.get(f"{base}/saves/{pid}/clanJoinRequest.json{FB_AUTH}") as jr_resp:
                    stale_jr = await jr_resp.json()
                if isinstance(stale_jr, dict) and stale_jr.get('clanId'):
                    await session.delete(f"{base}/clan_join_requests/{stale_jr['clanId']}/{pid}.json{FB_AUTH}")
                await session.delete(f"{base}/saves/{pid}/clanJoinRequest.json{FB_AUTH}")
            except Exception:
                pass
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    return web.json_response({'ok': True, 'clan': {
        'id': clan_id, 'name': name, 'membersCount': 1, 'maxMembers': 2,
        'captainId': real_user_id, 'isCaptain': True, 'createdAt': now_ms,
        'members': [{'pid': pid, 'userId': real_user_id, 'name': player_name, 'username': player_username, 'role': 'captain', 'joinedAt': now_ms}],
    }}, headers=CORS)


async def clan_referrals(request):
    """
    Список рефералов капитана для приглашения в клан — сводит referrals/by/{captainId}
    (кого капитан привёл) с публичным leaderboard (ник, улов, последняя активность) и
    отфильтровывает тех, кто уже состоит в каком-либо клане. Только капитан своего клана
    может звать — рядовым участникам кнопка на фронте не показывается, но и здесь проверяем.
    Пагинация — по 50 штук на страницу через offset.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    try:
        offset = max(0, int(data.get('offset', 0)))
    except (TypeError, ValueError):
        offset = 0
    limit = 50

    import aiohttp, asyncio
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                clan_id = await resp.json()
            if not clan_id:
                return web.json_response({'error': 'у тебя нет клана'}, status=400, headers=CORS)
            async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as resp2:
                clan_data = await resp2.json()
            if not isinstance(clan_data, dict) or clan_data.get('captainId') != real_user_id:
                return web.json_response({'error': 'приглашать может только капитан'}, status=403, headers=CORS)

            async with session.get(f"{base}/referrals/by/{real_user_id}.json{FB_AUTH}") as rresp:
                referred = await rresp.json()
            referred = referred or {}
            target_ids = [str(t) for t in referred.keys() if str(t) != str(real_user_id)]

            async def fetch_one(target_id):
                t_pid = f"tg_{target_id}"
                async with session.get(f"{base}/leaderboard/{t_pid}.json{FB_AUTH}") as lresp:
                    lb = await lresp.json()
                # Игровой ник (тот, что игрок сам задал в настройках) — отдельно от
                # телеграм-юзернейма, тем же способом, что и участники турниров
                # (_tournament_player_name) и список участников клана. Раньше сюда шёл
                # только username/firstName, из-за чего имя и @ник совпадали один в один.
                player_name = None
                try:
                    async with session.get(f"{base}/saves/{t_pid}/playerName.json{FB_AUTH}") as presp:
                        player_name = await presp.json()
                except Exception:
                    player_name = None
                return target_id, lb, player_name

            results = await asyncio.gather(*[fetch_one(t) for t in target_ids]) if target_ids else []
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    entries = []
    for target_id, lb, player_name in results:
        if not isinstance(lb, dict):
            continue
        if lb.get('clanId'):  # уже состоит в каком-то клане — не показываем в списке приглашения
            continue
        username = lb.get('username') or ''
        name = None
        if isinstance(player_name, str) and player_name.strip():
            name = player_name.strip()
        name = name or username or lb.get('firstName') or f"ID:{target_id}"
        entries.append({
            'pid': f"tg_{target_id}",
            'userId': int(target_id) if str(target_id).isdigit() else target_id,
            'username': username,
            'name': name,
            'caught': lb.get('caught', 0),
            'ts': lb.get('ts', 0),
        })
    entries.sort(key=lambda e: e['ts'], reverse=True)

    total = len(entries)
    page = entries[offset:offset + limit]
    return web.json_response({
        'ok': True, 'referrals': page, 'offset': offset, 'limit': limit,
        'total': total, 'hasMore': offset + limit < total,
    }, headers=CORS)


async def clan_search_players(request):
    """
    Поиск игрока по нику/юзернейму СРЕДИ ВСЕХ игроков, не только рефералов капитана —
    по просьбе расширили приглашение в клан за пределы реферальной цепочки. Ищем
    подстроку в username/firstName прямо в публичном leaderboard (эти поля там уже
    есть, отдельный fetch на каждого не нужен — leaderboard может быть большим, поэтому
    важно не тянуть playerName для всех подряд). Игровой ник (playerName) подтягиваем
    отдельно только для уже отфильтрованных и урезанных до limit кандидатов — так же,
    как это делает /clan_referrals.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    query = str(data.get('query', '')).strip().lstrip('@').lower()
    if len(query) < 2:
        return web.json_response({'error': 'минимум 2 символа для поиска'}, status=400, headers=CORS)

    import aiohttp, asyncio
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    limit = 20
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                clan_id = await resp.json()
            if not clan_id:
                return web.json_response({'error': 'у тебя нет клана'}, status=400, headers=CORS)
            async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as resp2:
                clan_data = await resp2.json()
            if not isinstance(clan_data, dict) or clan_data.get('captainId') != real_user_id:
                return web.json_response({'error': 'приглашать может только капитан'}, status=403, headers=CORS)

            all_lb = await get_leaderboard_cached(session, base)

            starts, contains = [], []
            for t_pid, lb in all_lb.items():
                if not isinstance(lb, dict) or t_pid == pid or lb.get('clanId'):
                    continue
                target_user_id = lb.get('userId')
                if not target_user_id:
                    continue
                username = str(lb.get('username') or '')
                first_name = str(lb.get('firstName') or '')
                hay_u, hay_f = username.lower(), first_name.lower()
                if query not in hay_u and query not in hay_f:
                    continue
                row = {'pid': t_pid, 'userId': target_user_id, 'username': username,
                       'firstName': first_name, 'caught': lb.get('caught', 0), 'ts': lb.get('ts', 0)}
                if hay_u.startswith(query) or hay_f.startswith(query):
                    starts.append(row)
                else:
                    contains.append(row)
            starts.sort(key=lambda e: e['ts'], reverse=True)
            contains.sort(key=lambda e: e['ts'], reverse=True)
            candidates = (starts + contains)[:limit]

            async def fetch_name(row):
                try:
                    async with session.get(f"{base}/saves/{row['pid']}/playerName.json{FB_AUTH}") as presp:
                        player_name = await presp.json()
                except Exception:
                    player_name = None
                return player_name

            names = await asyncio.gather(*[fetch_name(row) for row in candidates]) if candidates else []
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    results = []
    for row, player_name in zip(candidates, names):
        name = (player_name.strip() if isinstance(player_name, str) and player_name.strip() else None) \
            or row['username'] or row['firstName'] or f"ID:{row['userId']}"
        results.append({
            'userId': row['userId'], 'username': row['username'], 'name': name,
            'caught': row['caught'], 'ts': row['ts'],
        })
    return web.json_response({'ok': True, 'players': results}, headers=CORS)


async def clan_invite(request):
    """
    Капитан приглашает конкретного игрока в свой клан — создаёт запись в pending_clan_invites.
    Раньше можно было звать только рефералов (тех, кто зашёл по ссылке капитана), теперь —
    любого игрока (найденного через /clan_search_players или всё того же списка рефералов),
    проверка на referrals/by убрана. Ограничения остались те же: только капитан, есть
    свободное место, цель существует и ещё не в клане, нельзя пригласить самого себя.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    target_user_id = str(data.get('target_user_id', '')).strip()
    if not target_user_id or not target_user_id.isdigit():
        return web.json_response({'error': 'invalid target'}, status=400, headers=CORS)
    if int(target_user_id) == real_user_id:
        return web.json_response({'error': 'нельзя пригласить самого себя'}, status=400, headers=CORS)
    target_pid = f"tg_{target_user_id}"

    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    now_ms = int(time.time() * 1000)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                clan_id = await resp.json()
            if not clan_id:
                return web.json_response({'error': 'у тебя нет клана'}, status=400, headers=CORS)
            async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as resp2:
                clan_data = await resp2.json()
            if not isinstance(clan_data, dict) or clan_data.get('captainId') != real_user_id:
                return web.json_response({'error': 'приглашать может только капитан'}, status=403, headers=CORS)

            members_count = clan_data.get('membersCount', len(clan_data.get('members') or {}))
            max_members = clan_data.get('maxMembers', 2)
            if members_count >= max_members:
                return web.json_response({'error': 'в клане нет свободных мест'}, status=400, headers=CORS)

            # Раньше существование цели неявно подтверждалось тем, что она есть в списке
            # рефералов капитана. Теперь звать можно кого угодно по ID — проверяем, что
            # это вообще реальный игрок (есть запись в leaderboard), а не случайное число.
            async with session.get(f"{base}/leaderboard/{target_pid}/userId.json{FB_AUTH}") as eresp:
                target_exists = await eresp.json()
            if not target_exists:
                return web.json_response({'error': 'игрок не найден'}, status=400, headers=CORS)

            async with session.get(f"{base}/saves/{target_pid}/clanId.json{FB_AUTH}") as tresp:
                target_clan_id = await tresp.json()
            if target_clan_id:
                return web.json_response({'error': 'игрок уже состоит в клане'}, status=400, headers=CORS)

            invite_payload = {
                'fromCaptainId': real_user_id,
                'fromUsername': _display_handle(real_user),
                'clanName': clan_data.get('name', ''),
                'sentAt': now_ms,
            }
            await session.put(f"{base}/pending_clan_invites/{target_pid}/{clan_id}.json{FB_AUTH}", json=invite_payload)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    # Пуш приглашённому в Telegram — нет живого апдейта ОТ него самого в этот момент,
    # поэтому язык берём из кэша (_player_lang), а не из t().
    try:
        keyboard = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
        ]])
        async with aiohttp.ClientSession() as lang_session:
            lang = await _player_lang(lang_session, base, target_pid)
        text = (f"🛡️ Капитан {invite_payload['fromUsername']} зовёт тебя в клан «{clan_data.get('name', '')}»! Открой вкладку «Клан», чтобы принять или отклонить приглашение."
                if lang == 'ru' else
                f"🛡️ Captain {invite_payload['fromUsername']} is inviting you to join clan «{clan_data.get('name', '')}»! Open the Clan tab to accept or decline.")
        await bot.send_message(int(target_user_id), text, reply_markup=keyboard)
    except Exception:
        pass

    return web.json_response({'ok': True}, headers=CORS)


async def clan_invite_respond(request):
    """Приглашённый принимает или отклоняет конкретное входящее приглашение в клан."""
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    clan_id = str(data.get('clan_id', '')).strip()
    action = str(data.get('action', '')).strip()
    if not clan_id or action not in ('accept', 'decline'):
        return web.json_response({'error': 'invalid request'}, status=400, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    now_ms = int(time_module.time() * 1000)
    try:
        async with aiohttp.ClientSession() as session:
            invite_url = f"{base}/pending_clan_invites/{pid}/{clan_id}.json{FB_AUTH}"
            async with session.get(invite_url) as iresp:
                invite = await iresp.json()
            if not isinstance(invite, dict):
                return web.json_response({'error': 'приглашение не найдено'}, status=404, headers=CORS)

            if action == 'decline':
                await session.delete(invite_url)
                return web.json_response({'ok': True}, headers=CORS)

            # accept
            saves_url = f"{base}/saves/{pid}.json{FB_AUTH}"
            async with session.get(saves_url, headers={"X-Firebase-ETag": "true"}) as resp:
                etag = resp.headers.get("ETag")
                sv = await resp.json()
            sv = sv or {}
            if sv.get('clanId'):
                return web.json_response({'error': 'ты уже состоишь в клане'}, status=400, headers=CORS)

            async with session.get(f"{base}/banned/{real_user_id}.json{FB_AUTH}") as bresp:
                ban_val = await bresp.json()
                if is_ban_active(ban_val, now_ms):
                    ban_until_out = ban_val if isinstance(ban_val, (int, float)) else None
                    return web.json_response({'error': 'account banned', 'banned_until': ban_until_out}, status=403, headers=CORS)

            async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as cresp:
                clan_data_check = await cresp.json()
            if not isinstance(clan_data_check, dict):
                await session.delete(invite_url)
                return web.json_response({'error': 'этого клана больше не существует'}, status=400, headers=CORS)
            if clan_data_check.get('membersCount', 0) >= clan_data_check.get('maxMembers', 2):
                return web.json_response({'error': 'в клане уже нет свободных мест'}, status=400, headers=CORS)

            player_name = sv.get('playerName') or real_user.get('username') or real_user.get('first_name') or f"Игрок {real_user_id}"
            player_username = real_user.get('username', '')
            if not player_username:
                # См. аналогичную подстраховку в clan_create — initData не всегда
                # содержит username, подтягиваем его из leaderboard/{pid}/username.
                try:
                    async with session.get(f"{base}/leaderboard/{pid}/username.json{FB_AUTH}") as uresp:
                        player_username = (await uresp.json()) or ''
                except Exception:
                    pass

            def _add_member(members):
                members[pid] = {'userId': real_user_id, 'name': player_name, 'username': player_username, 'role': 'member', 'joinedAt': int(time_module.time() * 1000)}

            clan_data = await _mutate_clan_members(session, base, clan_id, _add_member)
            if clan_data is None:
                return web.json_response({'error': 'не удалось вступить — попробуй ещё раз'}, status=409, headers=CORS)

            # If-Match работает только с PUT, не с PATCH (PATCH+If-Match всегда 400) —
            # мёржим поверх уже прочитанного sv и пишем целиком.
            save_headers = {"If-Match": etag} if etag else {}
            merged_sv = dict(sv)
            merged_sv['clanId'] = clan_id
            merged_sv['clanName'] = clan_data.get('name', '')
            async with session.put(saves_url, json=merged_sv, headers=save_headers) as presp:
                if presp.status not in (200, 204):
                    # 412 (гонка) или любая другая ошибка — откатываем добавление в
                    # участники клана, вступление не подтвердилось.
                    def _remove_member(members):
                        members.pop(pid, None)
                    await _mutate_clan_members(session, base, clan_id, _remove_member)
                    return web.json_response({'error': 'не удалось вступить — попробуй ещё раз'}, status=409, headers=CORS)

            try:
                await session.patch(f"{base}/leaderboard/{pid}.json{FB_AUTH}", json={'clanId': clan_id, 'clanLevel': await _clan_level_value(session, base, clan_id)})
            except Exception:
                pass

            await session.delete(f"{base}/pending_clan_invites/{pid}.json{FB_AUTH}")
            # Так же чистим собственную заявку на вступление в другой клан, если она
            # была отправлена раньше, а потом игрок принял приглашение сюда — иначе
            # заявка повиснет у чужого капитана (см. тот же приём в clan_create).
            try:
                async with session.get(f"{base}/saves/{pid}/clanJoinRequest.json{FB_AUTH}") as jr_resp:
                    stale_jr = await jr_resp.json()
                if isinstance(stale_jr, dict) and stale_jr.get('clanId'):
                    await session.delete(f"{base}/clan_join_requests/{stale_jr['clanId']}/{pid}.json{FB_AUTH}")
                await session.delete(f"{base}/saves/{pid}/clanJoinRequest.json{FB_AUTH}")
            except Exception:
                pass
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    return web.json_response({'ok': True, 'clan': _clan_public(clan_id, clan_data, real_user_id)}, headers=CORS)


async def clan_top(request):
    """
    Топ-5 кланов со свободными местами для экрана "Вступить в клан" — игрок без клана
    видит их и может "постучаться" (см. clan_join_request ниже). Активность считаем по
    сумме totalEarned участников (решение Саши) — берём его прямо из leaderboard/{pid},
    группируя по полю clanId, которое туда пишется при вступлении/создании клана (см.
    clan_invite_respond/clan_create) — отдельно обходить clans/{id}/members и делать
    N лишних запросов не нужно, у leaderboard уже есть всё за один фетч.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user_top = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user_top = {}
    real_user_id = real_user_top.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/clans.json{FB_AUTH}") as cresp:
                all_clans = await cresp.json()
            all_players = await get_leaderboard_cached(session, base)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    all_clans = all_clans or {}
    all_players = all_players or {}

    earned_by_clan = {}
    for v in all_players.values():
        if not isinstance(v, dict):
            continue
        cid = v.get('clanId')
        if not cid:
            continue
        earned_by_clan[cid] = earned_by_clan.get(cid, 0) + (v.get('totalEarned', 0) or 0)

    result = []
    for cid, c in all_clans.items():
        if not isinstance(c, dict):
            continue
        members_count = c.get('membersCount', len(c.get('members') or {}))
        max_members = c.get('maxMembers', 2)
        if members_count >= max_members:
            continue  # мест нет — стучаться некуда
        result.append({
            'id': cid,
            'name': c.get('name', ''),
            'membersCount': members_count,
            'maxMembers': max_members,
            'totalEarned': round(earned_by_clan.get(cid, 0)),
            'level': c.get('level', 1),  # пишется в _clan_on_level_change; нет поля = 1 уровень
        })

    result.sort(key=lambda x: x['totalEarned'], reverse=True)
    return web.json_response({'ok': True, 'clans': result[:5]}, headers=CORS)


# 27.10.2026: заявка в клан одна, а капитан мог забросить игру — раньше игрок застревал навсегда
# («дождись ответа или она устареет», но ничего не устаревало). Теперь: кнопка «Отменить» (/clan_join_cancel)
# и устаревание через сутки.
CLAN_JOIN_REQUEST_TTL_MS = 24 * 3600 * 1000


async def _drop_clan_join_request(session, base, pid, req):
    """Убирает заявку игрока в обоих местах: у капитана (clan_join_requests) и у себя (saves/{pid}/clanJoinRequest)."""
    try:
        if isinstance(req, dict) and req.get('clanId'):
            await session.delete(f"{base}/clan_join_requests/{req['clanId']}/{pid}.json{FB_AUTH}")
        await session.delete(f"{base}/saves/{pid}/clanJoinRequest.json{FB_AUTH}")
    except Exception as e:
        print(f"[_drop_clan_join_request] {pid}: {e}")


async def clan_join_cancel(request):
    """Игрок отменяет свою заявку в клан (кнопка «Отменить заявку»)."""
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)
    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        uid = json.loads(verified.get('user', '{}')).get('id')
    except Exception:
        uid = None
    if not uid:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{uid}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanJoinRequest.json{FB_AUTH}") as r:
                req = await r.json()
            await _drop_clan_join_request(session, base, pid, req)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)
    return web.json_response({'ok': True}, headers=CORS)


async def clan_join_request(request):
    """
    Игрок без клана "стучится" в конкретный клан — зеркалит clan_invite, только в обратную
    сторону (не капитан зовёт игрока, а игрок просится сам). Запрос кладём в ДВА места:
    clan_join_requests/{clanId}/{pid} — чтобы капитан видел список стучащихся в свой клан
    (см. clan_status/_clan_public), и saves/{pid}/clanJoinRequest — чтобы сам игрок видел,
    что заявка уже отправлена (и не мог наштамповать заявки сразу во все кланы).
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    clan_id = str(data.get('clan_id', '')).strip()
    if not clan_id:
        return web.json_response({'error': 'invalid clan'}, status=400, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    now_ms = int(time_module.time() * 1000)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                my_clan_id = await resp.json()
            if my_clan_id:
                return web.json_response({'error': 'ты уже состоишь в клане'}, status=400, headers=CORS)

            async with session.get(f"{base}/saves/{pid}/clanJoinRequest.json{FB_AUTH}") as resp2:
                existing_req = await resp2.json()
            if isinstance(existing_req, dict) and existing_req.get('clanId'):
                age = now_ms - int(existing_req.get('sentAt') or 0)
                if age < CLAN_JOIN_REQUEST_TTL_MS:
                    hours_left = max(1, int((CLAN_JOIN_REQUEST_TTL_MS - age) / 3600000 + 0.999))
                    return web.json_response({'error': f'у тебя уже есть заявка в клан «{existing_req.get("clanName", "")}» — '
                                                       f'отмени её или подожди: она устареет через {hours_left} ч'}, status=400, headers=CORS)
                await _drop_clan_join_request(session, base, pid, existing_req)  # устарела — убираем и шлём новую

            async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as cresp:
                clan_data = await cresp.json()
            if not isinstance(clan_data, dict):
                return web.json_response({'error': 'клан не найден'}, status=404, headers=CORS)
            members_count = clan_data.get('membersCount', len(clan_data.get('members') or {}))
            max_members = clan_data.get('maxMembers', 2)
            if members_count >= max_members:
                return web.json_response({'error': 'в клане уже нет свободных мест'}, status=400, headers=CORS)

            player_name = real_user.get('first_name') or f"Игрок {real_user_id}"
            player_username = real_user.get('username', '')
            if not player_username:
                try:
                    async with session.get(f"{base}/leaderboard/{pid}/username.json{FB_AUTH}") as uresp:
                        player_username = (await uresp.json()) or ''
                except Exception:
                    pass

            request_payload = {
                'userId': real_user_id,
                'name': player_name,
                'username': player_username,
                'sentAt': now_ms,
            }
            await session.put(f"{base}/clan_join_requests/{clan_id}/{pid}.json{FB_AUTH}", json=request_payload)
            await session.put(f"{base}/saves/{pid}/clanJoinRequest.json{FB_AUTH}", json={'clanId': clan_id, 'clanName': clan_data.get('name', ''), 'sentAt': now_ms})

            captain_id = clan_data.get('captainId')
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    if captain_id:
        try:
            keyboard = InlineKeyboardMarkup(inline_keyboard=[[
                InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
            ]])
            async with aiohttp.ClientSession() as lang_session:
                lang = await _player_lang(lang_session, base, f"tg_{captain_id}")
            display = _display_handle(real_user)
            text = (f"🚪 Игрок {display} просится в твой клан «{clan_data.get('name', '')}»! Открой вкладку «Клан», чтобы принять или отклонить заявку."
                    if lang == 'ru' else
                    f"🚪 Player {display} wants to join your clan «{clan_data.get('name', '')}»! Open the Clan tab to accept or decline.")
            await bot.send_message(int(captain_id), text, reply_markup=keyboard)
        except Exception:
            pass

    return web.json_response({'ok': True}, headers=CORS)


async def clan_join_request_respond(request):
    """Капитан принимает или отклоняет одну конкретную заявку на вступление в свой клан."""
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user_jrr = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user_jrr = {}
    real_user_id = real_user_jrr.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    target_user_id = str(data.get('target_user_id', '')).strip()
    action = str(data.get('action', '')).strip()
    if not target_user_id or not target_user_id.isdigit() or action not in ('accept', 'decline'):
        return web.json_response({'error': 'invalid request'}, status=400, headers=CORS)
    target_pid = f"tg_{target_user_id}"

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                clan_id = await resp.json()
            if not clan_id:
                return web.json_response({'error': 'у тебя нет клана'}, status=400, headers=CORS)
            async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as resp2:
                clan_data = await resp2.json()
            if not isinstance(clan_data, dict) or clan_data.get('captainId') != real_user_id:
                return web.json_response({'error': 'принимать заявки может только капитан'}, status=403, headers=CORS)

            request_url = f"{base}/clan_join_requests/{clan_id}/{target_pid}.json{FB_AUTH}"
            async with session.get(request_url) as rresp:
                req = await rresp.json()
            if not isinstance(req, dict):
                return web.json_response({'error': 'заявка не найдена — возможно, уже обработана'}, status=404, headers=CORS)

            if action == 'decline':
                await session.delete(request_url)
                await session.delete(f"{base}/saves/{target_pid}/clanJoinRequest.json{FB_AUTH}")
                return web.json_response({'ok': True}, headers=CORS)

            # accept
            async with session.get(f"{base}/saves/{target_pid}.json{FB_AUTH}", headers={"X-Firebase-ETag": "true"}) as tresp:
                tetag = tresp.headers.get("ETag")
                tsv = await tresp.json()
            tsv = tsv or {}
            if tsv.get('clanId'):
                await session.delete(request_url)
                await session.delete(f"{base}/saves/{target_pid}/clanJoinRequest.json{FB_AUTH}")
                return web.json_response({'error': 'игрок уже состоит в другом клане'}, status=400, headers=CORS)

            async with session.get(f"{base}/banned/{target_user_id}.json{FB_AUTH}") as bresp:
                ban_val = await bresp.json()
                if is_ban_active(ban_val, int(time_module.time() * 1000)):
                    await session.delete(request_url)
                    await session.delete(f"{base}/saves/{target_pid}/clanJoinRequest.json{FB_AUTH}")
                    return web.json_response({'error': 'игрок забанен'}, status=403, headers=CORS)

            members_count = clan_data.get('membersCount', len(clan_data.get('members') or {}))
            max_members = clan_data.get('maxMembers', 2)
            if members_count >= max_members:
                return web.json_response({'error': 'в клане уже нет свободных мест'}, status=400, headers=CORS)

            player_name = tsv.get('playerName') or req.get('name') or f"Игрок {target_user_id}"
            player_username = req.get('username', '')

            def _add_member(members):
                members[target_pid] = {'userId': int(target_user_id), 'name': player_name, 'username': player_username, 'role': 'member', 'joinedAt': int(time_module.time() * 1000)}

            new_clan_data = await _mutate_clan_members(session, base, clan_id, _add_member)
            if new_clan_data is None:
                return web.json_response({'error': 'не удалось принять — попробуй ещё раз'}, status=409, headers=CORS)

            save_headers = {"If-Match": tetag} if tetag else {}
            merged_tsv = dict(tsv)
            merged_tsv['clanId'] = clan_id
            merged_tsv['clanName'] = new_clan_data.get('name', '')
            async with session.put(f"{base}/saves/{target_pid}.json{FB_AUTH}", json=merged_tsv, headers=save_headers) as presp:
                if presp.status not in (200, 204):
                    def _remove_member(members):
                        members.pop(target_pid, None)
                    await _mutate_clan_members(session, base, clan_id, _remove_member)
                    return web.json_response({'error': 'не удалось принять — попробуй ещё раз'}, status=409, headers=CORS)

            try:
                await session.patch(f"{base}/leaderboard/{target_pid}.json{FB_AUTH}", json={'clanId': clan_id, 'clanLevel': await _clan_level_value(session, base, clan_id)})
            except Exception:
                pass

            await session.delete(request_url)
            await session.delete(f"{base}/saves/{target_pid}/clanJoinRequest.json{FB_AUTH}")
            # Заявка удовлетворена — остальные заявки этого игрока в другие кланы (если
            # успел настучаться в несколько до этого фикса) тут не чистим: их не может
            # быть больше одной, т.к. clan_join_request не даёт отправить вторую, пока
            # первая не обработана.
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    try:
        keyboard = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
        ]])
        async with aiohttp.ClientSession() as lang_session:
            lang = await _player_lang(lang_session, base, target_pid)
        text = (f"✅ Капитан клана «{new_clan_data.get('name', '')}» принял твою заявку! Открой вкладку «Клан»."
                if lang == 'ru' else
                f"✅ The captain of clan «{new_clan_data.get('name', '')}» accepted your join request! Open the Clan tab.")
        await bot.send_message(int(target_user_id), text, reply_markup=keyboard)
    except Exception:
        pass

    return web.json_response({'ok': True, 'clan': _clan_public(clan_id, new_clan_data, real_user_id)}, headers=CORS)


async def clan_kick(request):
    """Капитан удаляет участника из своего клана — освобождённый слот остаётся оплаченным (maxMembers не меняется)."""
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    target_user_id = str(data.get('target_user_id', '')).strip()
    if not target_user_id or not target_user_id.isdigit():
        return web.json_response({'error': 'invalid target'}, status=400, headers=CORS)
    if target_user_id == str(real_user_id):
        return web.json_response({'error': 'нельзя удалить самого себя'}, status=400, headers=CORS)
    target_pid = f"tg_{target_user_id}"

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                clan_id = await resp.json()
            if not clan_id:
                return web.json_response({'error': 'у тебя нет клана'}, status=400, headers=CORS)
            async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as resp2:
                clan_data = await resp2.json()
            if not isinstance(clan_data, dict) or clan_data.get('captainId') != real_user_id:
                return web.json_response({'error': 'удалять участников может только капитан'}, status=403, headers=CORS)

            members = clan_data.get('members') or {}
            if target_pid not in members:
                return web.json_response({'error': 'этот игрок не состоит в клане'}, status=400, headers=CORS)

            _, paid_pids, _ = await _clan_unresolved_tournament_info(session, base, clan_id)
            if target_pid in paid_pids:
                return web.json_response(
                    {'error': 'у этого игрока есть оплаченный взнос в незавершённом турнире — дождись его завершения'},
                    status=400, headers=CORS
                )

            def _remove_member(m):
                m.pop(target_pid, None)

            new_clan_data = await _mutate_clan_members(session, base, clan_id, _remove_member)
            if new_clan_data is None:
                return web.json_response({'error': 'не удалось удалить — попробуй ещё раз'}, status=409, headers=CORS)

            async with session.get(f"{base}/saves/{target_pid}.json{FB_AUTH}", headers={"X-Firebase-ETag": "true"}) as tresp:
                tetag = tresp.headers.get("ETag")
                target_sv = await tresp.json()
            target_sv = dict(target_sv or {})
            target_sv['clanId'] = None
            target_sv['clanName'] = None
            # If-Match работает только с PUT, не с PATCH (PATCH+If-Match всегда 400) —
            # мёржим поверх прочитанного target_sv и пишем целиком; при 412 (гонка —
            # игрок сам успел что-то сохранить) не ретраим — не критично, next /sync
            # игрока подтянет актуальное состояние клана через отдельные проверки.
            theaders = {"If-Match": tetag} if tetag else {}
            await session.put(f"{base}/saves/{target_pid}.json{FB_AUTH}", json=target_sv, headers=theaders)
            try:
                await session.patch(f"{base}/leaderboard/{target_pid}.json{FB_AUTH}", json={'clanId': None, 'clanLevel': None})
            except Exception:
                pass
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    return web.json_response({'ok': True}, headers=CORS)


async def clan_leave(request):
    """
    Обычный участник (не капитан) сам покидает клан — та же механика очистки, что и в
    clan_kick, только целью выступает сам вызывающий. Капитан выйти так не может — у клана
    не может остаться без капитана, ему остаётся только /clan_disband. Та же защита ставки,
    что и в clan_kick: если у игрока есть оплаченный взнос в незавершённом турнире, выйти
    нельзя, пока турнир не завершится (см. _clan_unresolved_tournament_info).
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                clan_id = await resp.json()
            if not clan_id:
                return web.json_response({'error': 'у тебя нет клана'}, status=400, headers=CORS)
            async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as resp2:
                clan_data = await resp2.json()
            if not isinstance(clan_data, dict):
                return web.json_response({'error': 'клан не найден'}, status=400, headers=CORS)
            if clan_data.get('captainId') == real_user_id:
                return web.json_response(
                    {'error': 'капитан не может покинуть свой клан — вместо этого распусти его'},
                    status=400, headers=CORS
                )

            members = clan_data.get('members') or {}
            if pid not in members:
                return web.json_response({'error': 'ты не состоишь в этом клане'}, status=400, headers=CORS)

            _, paid_pids, _ = await _clan_unresolved_tournament_info(session, base, clan_id)
            if pid in paid_pids:
                return web.json_response(
                    {'error': 'нельзя покинуть клан — у тебя есть оплаченный взнос в незавершённом турнире, дождись его завершения'},
                    status=400, headers=CORS
                )

            def _remove_member(m):
                m.pop(pid, None)

            new_clan_data = await _mutate_clan_members(session, base, clan_id, _remove_member)
            if new_clan_data is None:
                return web.json_response({'error': 'не удалось выйти — попробуй ещё раз'}, status=409, headers=CORS)

            async with session.get(f"{base}/saves/{pid}.json{FB_AUTH}", headers={"X-Firebase-ETag": "true"}) as tresp:
                tetag = tresp.headers.get("ETag")
                target_sv = await tresp.json()
            target_sv = dict(target_sv or {})
            target_sv['clanId'] = None
            target_sv['clanName'] = None
            theaders = {"If-Match": tetag} if tetag else {}
            await session.put(f"{base}/saves/{pid}.json{FB_AUTH}", json=target_sv, headers=theaders)
            try:
                await session.patch(f"{base}/leaderboard/{pid}.json{FB_AUTH}", json={'clanId': None, 'clanLevel': None})
            except Exception:
                pass
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    return web.json_response({'ok': True}, headers=CORS)


async def clan_disband(request):
    """
    Капитан распускает клан целиком — можно в любой момент, независимо от того, сколько
    оплаченных слотов уже куплено (это расходы капитана, он вправе ими не пользоваться).
    Все участники (включая самого капитана) автоматически освобождаются — их
    saves/{pid}.clanId/clanName очищаются, клан удаляется.
    Исключение — незавершённый турнир (funding/open/matching/running): пока в клан-турнирах
    есть чьи-то оплаченные звёздами взносы, роспуск заблокирован (см. _clan_unresolved_
    tournament_info) — иначе банк было бы некому вернуть. После settled/expired роспуск
    снова свободен.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                clan_id = await resp.json()
            if not clan_id:
                return web.json_response({'error': 'у тебя нет клана'}, status=400, headers=CORS)
            async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as resp2:
                clan_data = await resp2.json()
            if not isinstance(clan_data, dict) or clan_data.get('captainId') != real_user_id:
                return web.json_response({'error': 'распустить клан может только капитан'}, status=403, headers=CORS)

            has_unresolved, _, _ = await _clan_unresolved_tournament_info(session, base, clan_id)
            if has_unresolved:
                return web.json_response(
                    {'error': 'нельзя распустить клан — есть незавершённый турнир с оплаченными взносами, дождись его завершения'},
                    status=400, headers=CORS
                )

            members = clan_data.get('members') or {}
            for member_pid in members.keys():
                # Best effort по каждому участнику — одна неудачная запись (например,
                # конфликт версии с параллельным /sync игрока) не должна блокировать
                # ни остальных участников, ни сам роспуск клана.
                try:
                    async with session.get(f"{base}/saves/{member_pid}.json{FB_AUTH}", headers={"X-Firebase-ETag": "true"}) as mresp:
                        metag = mresp.headers.get("ETag")
                        msv = await mresp.json()
                    msv = dict(msv or {})
                    msv['clanId'] = None
                    msv['clanName'] = None
                    mheaders = {"If-Match": metag} if metag else {}
                    await session.put(f"{base}/saves/{member_pid}.json{FB_AUTH}", json=msv, headers=mheaders)
                except Exception:
                    pass
                try:
                    await session.patch(f"{base}/leaderboard/{member_pid}.json{FB_AUTH}", json={'clanId': None, 'clanLevel': None})
                except Exception:
                    pass

            await session.delete(f"{base}/clans/{clan_id}.json{FB_AUTH}")
            # Вместе с кланом пропадает и его опыт (правило уровней: роспуск = опыт сгорает).
            await session.delete(f"{base}/clan_xp/{clan_id}.json{FB_AUTH}")
            _clan_ctx_invalidate(clan_id)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    return web.json_response({'ok': True}, headers=CORS)


async def clan_tournament_fix(request):
    """
    Капитан-инициатор вручную фиксирует свой турнир раньше 6-часового окна сбора — в
    команду войдут только те, кто успел оплатить к этому моменту (вплоть до соло-состава
    из одного капитана). Автоматическая фиксация по истечении окна делает то же самое
    через clan_tournament_loop — оба пути используют общий хелпер _fixate_tournament.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    tournament_id = str(data.get('tournament_id', '')).strip()
    if not tournament_id:
        return web.json_response({'error': 'invalid tournament'}, status=400, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/clan_tournaments/{tournament_id}.json{FB_AUTH}") as tresp:
                t = await tresp.json()
            if not isinstance(t, dict):
                return web.json_response({'error': 'турнир не найден'}, status=404, headers=CORS)
            if t.get('captainId') != real_user_id:
                return web.json_response({'error': 'фиксировать турнир может только капитан-инициатор'}, status=403, headers=CORS)
            if t.get('status') != 'funding':
                return web.json_response({'error': 'турнир уже зафиксирован'}, status=400, headers=CORS)
            result = await _fixate_tournament(session, base, tournament_id)
            if result is None:
                return web.json_response({'error': 'не удалось зафиксировать — попробуй ещё раз'}, status=409, headers=CORS)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    return web.json_response({'ok': True}, headers=CORS)


async def clan_tournaments_mine(request):
    """
    Список турниров своего клана — и как инициатора, и как принявшей стороны (любой статус) —
    экран «Клан-Турниры».
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                clan_id = await resp.json()
            if not clan_id:
                return web.json_response({'error': 'у тебя нет клана'}, status=400, headers=CORS)
            async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as cresp:
                clan_data = await cresp.json()
            is_captain = isinstance(clan_data, dict) and clan_data.get('captainId') == real_user_id
            async with session.get(f"{base}/clan_tournaments.json{FB_AUTH}") as tresp:
                all_t = await tresp.json()
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    all_t = all_t or {}
    out = []
    try:
        async with aiohttp.ClientSession() as session:
            for tid, t in all_t.items():
                if not isinstance(t, dict):
                    continue
                is_initiator = t.get('initiatorClanId') == clan_id
                is_acceptor = t.get('acceptedByClanId') == clan_id
                if not is_initiator and not is_acceptor:
                    continue
                role = 'initiator' if is_initiator else 'acceptor'
                my_side = 'A' if is_initiator else 'B'
                participants_a = t.get('participantsA') or {}
                participants_b = t.get('participantsB') or {}
                my_participants = participants_a if is_initiator else participants_b

                # Живой счёт запрашиваем только для реально идущей гонки — не тратим лишние
                # запросы к leaderboard на турниры в funding/open/matching, где считать нечего.
                # Для settled счёт и построчный улов уже заморожены в finalScoreA/B и
                # finalCatches самим _settle_tournament — пересчитывать не нужно (и не совсем
                # корректно: улов после финиша мог продолжить расти в личном зачёте игрока).
                live_catches = {}
                if t.get('status') == 'running':
                    try:
                        live_catches = await _tournament_live_catches(session, base, t)
                    except Exception:
                        live_catches = {}
                    score_a = sum(live_catches.get(p, 0) for p in participants_a.keys())
                    score_b = sum(live_catches.get(p, 0) for p in participants_b.keys())
                elif t.get('status') == 'settled':
                    live_catches = t.get('finalCatches') or {}
                    score_a = t.get('finalScoreA', 0)
                    score_b = t.get('finalScoreB', 0)
                else:
                    score_a = 0
                    score_b = 0

                out.append({
                    'id': tid,
                    'number': t.get('number'),
                    'status': t.get('status'),
                    'role': role,
                    'mySide': my_side,
                    'amountPerPerson': t.get('amountPerPerson', 0),
                    'initiatorClanId': t.get('initiatorClanId'),
                    'initiatorClanName': t.get('initiatorClanName', ''),
                    'acceptedByClanId': t.get('acceptedByClanId'),
                    'acceptedByClanName': t.get('acceptedByClanName', ''),
                    'participantsA': [
                        {'pid': p, 'userId': v.get('userId'), 'name': v.get('name', ''), 'username': v.get('username', ''), 'caught': live_catches.get(p, 0)}
                        for p, v in participants_a.items() if isinstance(v, dict)
                    ],
                    'participantsB': [
                        {'pid': p, 'userId': v.get('userId'), 'name': v.get('name', ''), 'username': v.get('username', ''), 'caught': live_catches.get(p, 0)}
                        for p, v in participants_b.items() if isinstance(v, dict)
                    ],
                    'scoreA': score_a,
                    'scoreB': score_b,
                    'iPaid': pid in my_participants,
                    'requiredCount': t.get('requiredCount'),
                    'fundingDeadline': t.get('fundingDeadline'),
                    'publishedAt': t.get('publishedAt'),
                    'listExpiresAt': t.get('listExpiresAt'),
                    'matchingDeadline': t.get('matchingDeadline'),
                    'matchStartedAt': t.get('matchStartedAt'),
                    'matchEndsAt': t.get('matchEndsAt'),
                    'winnerClanId': t.get('winnerClanId'),
                    'payout': t.get('payout'),
                    'tie': t.get('tie', False),
                    'settledAt': t.get('settledAt'),
                    'createdAt': t.get('createdAt', 0),
                })
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)
    out.sort(key=lambda x: x['createdAt'], reverse=True)
    return web.json_response({'ok': True, 'isCaptain': is_captain, 'tournaments': out}, headers=CORS)


async def clan_tournaments_open(request):
    """
    Публичный список турниров в статусе open — доступных для приёма другими кланами.
    Возвращает isMine/isCaptain/myClanId, чтобы фронт мог решить, показывать ли кнопку «Принять».
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as resp:
                clan_id = await resp.json()
            is_captain = False
            if clan_id:
                async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as cresp:
                    clan_data = await cresp.json()
                is_captain = isinstance(clan_data, dict) and clan_data.get('captainId') == real_user_id
            async with session.get(f"{base}/clan_tournaments.json{FB_AUTH}") as tresp:
                all_t = await tresp.json()
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    all_t = all_t or {}
    now = int(time.time() * 1000)
    out = []
    for tid, t in all_t.items():
        if not isinstance(t, dict) or t.get('status') != 'open':
            continue
        if t.get('listExpiresAt') and now >= t.get('listExpiresAt'):
            continue
        participants_a = t.get('participantsA') or {}
        out.append({
            'id': tid,
            'number': t.get('number'),
            'amountPerPerson': t.get('amountPerPerson', 0),
            'requiredCount': t.get('requiredCount'),
            'initiatorClanId': t.get('initiatorClanId'),
            'initiatorClanName': t.get('initiatorClanName', ''),
            'participantsCount': len(participants_a),
            'publishedAt': t.get('publishedAt'),
            'listExpiresAt': t.get('listExpiresAt'),
            'isMine': t.get('initiatorClanId') == clan_id,
            'createdAt': t.get('createdAt', 0),
        })
    out.sort(key=lambda x: x['createdAt'], reverse=True)
    return web.json_response({'ok': True, 'isCaptain': is_captain, 'myClanId': clan_id, 'tournaments': out}, headers=CORS)


async def partner_check(request):
    """
    Кросс-промо-задание: партнёр спрашивает, поймал ли игрок 20 рыб.
    GET /api/check?apiKey=...&telegramId=12345
    """
    api_key = request.query.get('apiKey', '')
    telegram_id = request.query.get('telegramId', '')

    if not PARTNER_API_KEY or api_key != PARTNER_API_KEY:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    if not telegram_id or not telegram_id.isdigit():
        return web.json_response({'error': 'invalid telegramId'}, status=400, headers=CORS)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/tg_{telegram_id}/caught.json{FB_AUTH}") as resp:
                caught = await resp.json()
        caught = caught or 0
        completed = caught >= 20
        return web.json_response({'completed': completed, 'caught': caught}, headers=CORS)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)


# 26.10.2026 (решение Саши): все базовые цены рыбы −20 процентов (было Карась 0.5 … Звезда 250). Держать в синхроне
# с BASE_PRICES в index.html. Цены по погоде — множитель к базовой, пересчитываются сами.
BASE_PRICES = {
    'Карась': 0.4, 'Красноперка': 0.96, 'Лещ': 2, 'Щука': 4.8,
    'Окунь': 0.64, 'Выдра': 1.6, 'Крокодил': 4, 'Гиппо': 10.4,
    'Тропик': 1.2, 'Попугай': 3.2, 'Змея': 8, 'Бабочка': 22.4,
    'Кальмар': 2.4, 'Осьминог': 6.4, 'Акула': 16, 'Кит': 48,
    'Пришелец': 8, 'НЛО': 24, 'Галактика': 64, 'Звезда': 200,
}
# Какие виды рыбы водятся в какой локации (FISH в index.html) — продавать можно только
# рыбу той локации, где идёт продажа. Раньше сервер проверял лишь, что вид вообще
# существует, и карася с Пруда можно было продать как «Звезду» из Космоса.
FISH_BY_LOC = {
    'pond':    ('Карась', 'Красноперка', 'Лещ', 'Щука'),
    'river':   ('Окунь', 'Выдра', 'Крокодил', 'Гиппо'),
    'tropics': ('Тропик', 'Попугай', 'Змея', 'Бабочка'),
    'deep':    ('Кальмар', 'Осьминог', 'Акула', 'Кит'),
    'space':   ('Пришелец', 'НЛО', 'Галактика', 'Звезда'),
}
# Шансы видов (rate из FISH в index.html, тот же порядок). Вид рыбы при улове выбирает игра, а сервер
# знает только общее число непроданной рыбы — поэтому раньше ВСЮ рыбу можно было продать как самый
# дорогой вид локации (Щука вместо Карася ×5, Гиппо ×7, Звезда ×25). С 08.10.2026 сервер считает,
# сколько рыбы поймано в каждой локации (fish_stats/{pid}/{loc}/c) и сколько продано каждого вида
# (…/s/{вид}), и не даёт продать вида больше, чем ему могло выпасть: доля вида × улов × запас + 30.
# Доля берётся максимальная — когда открыты только виды до него (они открываются по порядку),
# так что честному игроку лимит не мешает. Поле base — непроданная рыба на момент первой продажи
# после выкладки (улов, пойманный до появления счётчика).
FISH_RATES = {
    'pond':    (1.0, 0.5, 0.2, 0.08),
    'river':   (1.0, 0.4, 0.15, 0.05),
    'tropics': (1.0, 0.4, 0.15, 0.05),
    'deep':    (1.0, 0.4, 0.15, 0.04),
    'space':   (1.0, 0.3, 0.1, 0.03),
}
FISH_MAX_SHARE = {
    loc: {name: FISH_RATES[loc][i] / sum(FISH_RATES[loc][:i + 1]) for i, name in enumerate(names)}
    for loc, names in FISH_BY_LOC.items()
}
FISH_SHARE_SLACK = 1.5   # запас на удачу честного игрока
FISH_SHARE_FREE = 30     # сверх доли — столько рыб вида можно продать всегда


def fish_species_cap(stats_loc, loc, name, extra_caught=0):
    """Сколько рыб вида name в локации loc игрок мог поймать (с запасом)."""
    st = stats_loc or {}
    total = float(st.get('c', 0) or 0) + float(st.get('base', 0) or 0) + extra_caught
    return total * FISH_MAX_SHARE[loc][name] * FISH_SHARE_SLACK + FISH_SHARE_FREE


async def bump_fish_stats(pid, updates):
    """Атомарные приращения в fish_stats/{pid} (ServerValue.increment) — без чтения и без гонок.
    updates: {'pond/c': 5, 'river/s/Окунь': 20, ...}. Счётчик потерять плохо — повторяем."""
    import aiohttp
    body = {k: {".sv": {"increment": v}} for k, v in updates.items() if v}
    if not body:
        return
    url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/fish_stats/{pid}.json{FB_AUTH}"
    for attempt in range(3):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.patch(url, json=body) as r:
                    if r.status == 200:
                        return
                    print(f"[fish_stats] {pid} HTTP {r.status}")
        except Exception as e:
            print(f"[fish_stats] {pid} attempt {attempt}: {e}")
        await asyncio.sleep(1 + attempt)


# Значки за достижения (12.11.2026, без наград — см. память/CLAUDE.md). thresholds — пороги
# по возрастанию, индекс+1 = уровень (1 бронза...5 алмаз). Этап 1 (13.11): fisher/rich/
# traveler считаются от уже существующих полей сейва, sturgeon/boot/deposit/logist/worker —
# от closed-узла badge_stats/{pid}. Этап 2 (13.11): patron/premium/gambler/earner/payout/
# jackpot/friends/prize/clanfight/captain/bigfish/storm + именные (named) значки —
# tour_place/bigfish_place/clanwin, см. award_named_badge.
BADGE_DEFS = {
    'fisher':    {'thresholds': [125000, 1000000, 2500000, 5000000, 10000000]},
    'rich':      {'thresholds': [1000000, 2500000, 5000000, 10000000, 25000000]},
    'traveler':  {'thresholds': [1, 2, 3, 4]},  # число открытых локаций сверх Пруда
    'sturgeon':  {'thresholds': [2500, 10000, 50000]},
    'worker':    {'thresholds': [50, 150, 365]},
    'boot':      {'thresholds': [250, 1000, 5000]},       # выпало "👢 Дырявый сапог" в лотерее (не ремонт транспорта)
    'deposit':   {'thresholds': [5, 25, 100]},
    'logist':    {'thresholds': [5000, 50000, 250000]},
    'pioneer':   {'thresholds': []},  # особая логика (номер игрока), см. award_pioneer_badge
    'patron':    {'thresholds': [500, 5000, 25000]},       # ⭐ потрачено всего (любые платежи, пороги подняты 22.11)
    'premium':   {'thresholds': [1, 6, 12]},              # месяцев Premium куплено (1 оплата = 1 месяц)
    'gambler':   {'thresholds': [1000, 10000, 25000]},    # круток лотереи всего
    'earner':    {'thresholds': [25, 100, 250]},          # $ выведено (USDT, по курсу на момент вывода)
    'payout':    {'thresholds': [1]},                     # первая успешная выплата
    'jackpot':   {'thresholds': [1]},                     # выигран джекпот лотереи
    'friends':   {'thresholds': [100, 250, 500]},         # рефералов с 500+ рыб (считается рефереру)
    'prize':     {'thresholds': [5, 15, 50]},             # мест в турнире недели (1-3 место)
    'clanfight': {'thresholds': [10, 50, 250]},           # участий в клановых битвах
    'captain':   {'thresholds': [3, 5, 10]},              # уровень клана, достигнутый будучи капитаном
    'bigfish':   {'thresholds': [1, 2]},                  # 1=участие, 2=приз (топ-3)
    'storm':     {'thresholds': [1000, 5000, 25000]},     # рыб продано в шторм (было: продаж-действий,
    # 20.11 — продажа по 1 рыбке вместо одной пачки давала +1 за действие вне зависимости от
    # количества, игрок сообщил об эксплойте; теперь считается сама рыба, пороги подняты ×10)
    # 10.12 — раньше засчитывался ещё и дождь (решение Саши: оставить только настоящий шторм,
    # он заметно реже — вес погоды 10% против 25% у дождя), см. storm_weather_id == 'storm'
    'millionaire': {'thresholds': [1000000, 3000000, 7000000, 15000000, 30000000]},  # ПИКОВЫЙ баланс
    # монет НА РУКАХ (не "Заработано") — см. peakCoins в process_actions. 5 уровней (18.11).
    'wholesale': {'thresholds': [10000, 25000, 50000, 100000, 250000]},   # рыб продано ОПТОМ
    # (bulk_sell), решение Саши 21.11 — 5 уровней: бронза/серебро/золото/платина/алмаз
}

# Поле в badge_stats/{pid} -> id серии значков, которую оно двигает.
_BADGE_COUNTER_TO_SERIES = {
    'sturgeon': 'sturgeon', 'deposits': 'deposit',
    'deliveries': 'logist', 'dailyAll5': 'worker', 'starsSpent': 'patron',
    'premiumMonths': 'premium', 'usdWithdrawn': 'earner', 'friendsActive': 'friends',
    'clanBattlesPlayed': 'clanfight', 'stormSales': 'storm', 'prizeCount': 'prize',
    'bulkSold': 'wholesale',
}


def _lottery_total_spins(stats):
    if not isinstance(stats, dict):
        return 0
    return sum(v for k, v in stats.items() if k.endswith('Spins') and isinstance(v, (int, float)))


def _lottery_boot_count(stats):
    """Сколько раз выпал пустой приз лотереи "👢 Дырявый сапог" — значок "Сапожник"
    (13.11: сначала перепутал с ремонтом транспорта, исправлено по просьбе Саши)."""
    if not isinstance(stats, dict):
        return 0
    wins = stats.get('wins')
    return int(wins.get('boot') or 0) if isinstance(wins, dict) else 0


def _badge_tier_for(value, thresholds):
    tier = 0
    for i, t in enumerate(thresholds, 1):
        if value >= t:
            tier = i
    return tier


def _badge_tier_crossed(before, after, thresholds):
    """Уровень, который впервые достигнут между before и after, или 0, если нового нет."""
    bt = _badge_tier_for(before, thresholds)
    at = _badge_tier_for(after, thresholds)
    return at if at > bt else 0


async def award_badge(pid, badge_id, tier, now_ms):
    """Выдаёт/повышает значок badge_id до tier, если игрок ещё не был на этом уровне.
    Значки не деньги — гонка здесь не страшна (худший случай — повторное уведомление),
    поэтому без ETag, просто читаем текущий уровень и пишем новый, если он выше."""
    import aiohttp
    if tier <= 0:
        return None
    url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/badges/{pid}/{badge_id}.json{FB_AUTH}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url) as r:
                cur = await r.json()
            cur_tier = int((cur or {}).get('tier', 0) or 0)
            if tier <= cur_tier:
                return None
            async with session.put(url, json={'tier': tier, 'earnedAt': now_ms}) as r2:
                if r2.status not in (200, 204):
                    print(f"[badges] {pid} {badge_id} PUT {r2.status}")
                    return None
        # NFT — на КАЖДЫЙ уровень (решение Саши 16.11: "все картинки должны быть NFT"),
        # включая те, что перепрыгнули молча между cur_tier и tier (например Первопроходец
        # сразу на 2-й уровень, минуя 1-й) — тоже помечаем, картинка всё равно "разблокирована".
        await mark_nft_eligible(pid, badge_id, list(range(cur_tier + 1, tier + 1)), now_ms)
        return {'id': badge_id, 'tier': tier}
    except Exception as e:
        print(f"[badges] {pid} {badge_id}: {e}")
        return None


def _lap_key(i):
    # Префикс, а не голое "1"/"2"/... — см. _nft_tier_key выше: объект с чисто числовыми
    # строковыми ключами Firebase Realtime Database молча хранит как МАССИВ, а не как
    # объект. update_badge_laps писал laps именно голыми числовыми ключами — из-за этого
    # cur.get('laps') на следующем чтении переставал быть dict (становился списком),
    # isinstance-проверка ниже тихо откатывала его к {} на КАЖДОМ вызове, старый круг
    # читался как 0, и значок "новый" выскакивал заново на любое следующее действие —
    # даже когда сам счётчик вообще не менялся (поймано вживую 10.12, @mapitom:
    # "Штормовой торговец" на каждую продажу подряд при неизменных 1517 проданных).
    return f"l{i}"


def _read_laps_compat(cur):
    """Читает laps из уже сохранённых данных в ОБОИХ форматах: новый dict с префиксом
    (l1/l2/...) и старый, который Firebase мог отдать как список (из-за бага выше) или
    как dict с голыми числовыми ключами (если поймали версию до фикса, но ещё не
    успевшую превратиться в список). Список читаем по индексу = голому номеру уровня,
    как клиент его писал раньше (индекс 0 — всегда пусто, уровни с 1)."""
    raw = cur.get('laps')
    if isinstance(raw, dict):
        return dict(raw)
    if isinstance(raw, list):
        out = {}
        for idx, v in enumerate(raw):
            if idx and v:
                out[str(idx)] = v
        return out
    return {}


async def update_badge_laps(pid, badge_id, value, now_ms):
    """Для "накопительных" серий (13.11, по просьбе Саши) каждый уровень можно получить
    заново, когда счётчик проходит ещё один круг — ровно значение его порога (бронза
    каждые 125к рыб, серебро каждые 1М и т.д., независимо друг от друга). Хранит
    badges/{pid}/{badge_id} = {tier: лучший уровень когда-либо достигнутый (для списка/
    иконки — не меняется), earnedAt, laps: {"l1": N1, "l2": N2, ...}} — N_i = сколько раз
    пройден порог уровня i (ключи с 10.12 — с префиксом "l", см. _lap_key). Возвращает
    список новых событий [{id, tier, lap}] — одно значение может перескочить сразу
    несколько уровней/кругов за один раз.

    ETag + retry (10.12) — раньше было простое "прочитал-проверил-записал" без блокировки,
    и два параллельных /actions с одного устройства (например, обычный debounce-flush и
    отдельный мгновенный flush поимки Осетрины, см. queueRareFishCatch) оба читали
    laps ДО записи друг друга и оба решали, что круг пройден впервые. Это снижает шанс
    гонки, но НЕ было корнем проблемы — см. _lap_key."""
    thresholds = BADGE_DEFS.get(badge_id, {}).get('thresholds') or []
    if not thresholds:
        return []
    import aiohttp
    url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/badges/{pid}/{badge_id}.json{FB_AUTH}"
    events = []
    try:
        async with aiohttp.ClientSession() as session:
            for attempt in range(3):
                events = []
                try:
                    async with session.get(url, headers={"X-Firebase-ETag": "true"}) as r:
                        if r.status != 200:
                            print(f"[badges] laps {pid} {badge_id} GET {r.status}")
                            return []
                        etag = r.headers.get("ETag")
                        cur = await r.json()
                except Exception as e:
                    print(f"[badges] laps {pid} {badge_id}: чтение — {e}")
                    return []
                cur = cur if isinstance(cur, dict) else {}
                laps = _read_laps_compat(cur)
                new_laps = dict(laps)
                best_tier = int(cur.get('tier') or 0)
                changed = False
                for i, th in enumerate(thresholds, 1):
                    if not th or th <= 0:
                        continue
                    new_lap = int(value // th)
                    old_lap = int(laps.get(_lap_key(i), laps.get(str(i))) or 0)
                    if new_lap > old_lap:
                        new_laps.pop(str(i), None)  # чистим старый голый ключ, если был
                        new_laps[_lap_key(i)] = new_lap
                        changed = True
                        events.append({'id': badge_id, 'tier': i, 'lap': new_lap})
                        if i > best_tier:
                            best_tier = i
                if not changed:
                    return []
                body = {'tier': best_tier, 'earnedAt': now_ms, 'laps': new_laps}
                headers = {"If-Match": etag} if etag else {}
                async with session.put(url, json=body, headers=headers) as r2:
                    if r2.status in (200, 204):
                        break
                    if r2.status == 412:
                        # Параллельный запрос успел записать первым — перечитываем свежие
                        # laps и считаем заново: скорее всего, он уже учёл этот же круг.
                        continue
                    print(f"[badges] laps {pid} {badge_id} PUT {r2.status}")
                    return []
            else:
                return []  # 3 попытки подряд упёрлись в 412 — не навязываем, тихо пропускаем
    except Exception as e:
        print(f"[badges] laps {pid} {badge_id}: {e}")
        return []
    if events:
        # NFT на каждый уровень, который реально впервые пройден в этом вызове (не на каждый
        # круг — mark_nft_eligible сам не трогает уровни, где NFT уже стоит pending/minted).
        await mark_nft_eligible(pid, badge_id, sorted(set(e['tier'] for e in events)), now_ms)
    return events


def _any_lap_crossed(before, after, thresholds):
    """Дешёвая проверка в памяти (без похода в Firebase) — пересёк ли value хоть один
    новый круг хоть одного уровня между before и after. Вызывать update_badge_laps
    (который реально читает/пишет) только если тут True — иначе на каждый /actions
    пришлось бы лишний раз стучаться в badges/{pid}/{id}, что и пытались избежать."""
    for th in thresholds:
        if th and th > 0 and int(after // th) > int(before // th):
            return True
    return False


# NFT-план (16.11, решение Саши: "все картинки, которые у нас есть, должны быть NFT") —
# КАЖДЫЙ уровень КАЖДОЙ серии (включая Путешественника/Капитана/Большую рыбалку; Пионер/
# Первопроходец исключён отдельно — это не достижение) получает свой NFT, плюс разовые
# (Первая выплата, Везунчик) и именные медали (award_named_badge, отдельный путь, NFT на
# КАЖДОЕ событие). Статус хранится ПО УРОВНЮ: badges/{pid}/{badge_id}/nft/{tier} =
# 'pending' | 'minted' — так бронза/серебро/золото чеканятся независимо.
# Ключ уровня — "t1"/"t2"/... а НЕ голое "1"/"2": если ключи объекта в Firebase Realtime
# Database — просто числа, Firebase молча хранит такой узел как МАССИВ, а не объект, и
# тогда isinstance(..., dict) в коде перестаёт его видеть (поймано вживую 16.11 — /nftqueue
# показывал "пусто" после реально успешной записи). Префикс "t" убирает двусмысленность.


def _nft_tier_key(tier):
    return f"t{tier}"


def _nft_tier_from_key(key):
    return int(str(key).lstrip('t'))


async def mark_nft_eligible(pid, badge_id, tiers, now_ms):
    """tiers — уровни, впервые достигнутые в этом вызове (может быть несколько сразу,
    если значение перепрыгнуло через уровень). Ставит badges/{pid}/{id}/nft/{tier} =
    'pending' для тех из них, где ещё вообще ничего нет (PATCH на подузел nft — не трогает
    tier/laps/earnedAt и другие уровни nft, уже начеканенные/в очереди). Саму чеканку этот
    этап НЕ делает — только помечает, кому она положена (см. /nftqueue, /nftmint)."""
    if not tiers:
        return
    import aiohttp
    url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/badges/{pid}/{badge_id}/nft.json{FB_AUTH}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url) as r:
                cur = await r.json()
            cur = cur if isinstance(cur, dict) else {}
            patch = {_nft_tier_key(t): 'pending' for t in tiers if _nft_tier_key(t) not in cur}
            if not patch:
                return
            async with session.patch(url, json=patch) as r2:
                if r2.status not in (200, 204):
                    print(f"[badges] nft mark {pid} {badge_id} PATCH {r2.status}")
    except Exception as e:
        print(f"[badges] nft mark {pid} {badge_id}: {e}")


async def bump_badge_stats(pid, updates):
    """Атомарные приращения в badge_stats/{pid}, затем отдельное чтение свежих сумм —
    эти действия (ремонт/вклад/доставка/Осетрина/квест-бонус) редкие, лишнее чтение
    маленького узла не страшно, а полагаться на то, что именно вернёт PATCH с .sv
    increment, не хочется (это не проверено на реальном Firebase, только в тестовом
    фейке, где increment не резолвится)."""
    import aiohttp
    body = {k: {".sv": {"increment": v}} for k, v in updates.items() if v}
    if not body:
        return {}
    url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/badge_stats/{pid}.json{FB_AUTH}"
    for attempt in range(3):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.patch(url, json=body) as r:
                    if r.status != 200:
                        print(f"[badge_stats] {pid} HTTP {r.status}")
                        await asyncio.sleep(1 + attempt)
                        continue
                async with session.get(url) as r2:
                    fresh = await r2.json()
                return fresh if isinstance(fresh, dict) else {}
        except Exception as e:
            print(f"[badge_stats] {pid} attempt {attempt}: {e}")
            await asyncio.sleep(1 + attempt)
    return {}


async def check_counter_badges(pid, new_counts, now_ms):
    """По новым значениям badge_stats проверяет, не пройден ли новый круг какого-то
    уровня серии (см. update_badge_laps), и выдаёт значок. Возвращает список реально
    выданных (новых) значков. Эти счётчики сами по себе уже редкие события (ремонт,
    вклад, доставка и т.д.), поэтому доп. проверка "а был ли смысл стучаться в Firebase"
    тут не нужна — она уже произошла на уровне вызывающего кода."""
    earned = []
    for field, badge_id in _BADGE_COUNTER_TO_SERIES.items():
        val = new_counts.get(field)
        if not isinstance(val, (int, float)):
            continue  # сбой/нестандартный ответ Firebase на increment — пропускаем эту проверку, не падаем
        earned += await update_badge_laps(pid, badge_id, val, now_ms)
    return earned


async def award_pioneer_badge(pid, now_ms, player_num=None):
    """Пионер — по номеру игрока (чем меньше, тем раньше пришёл): ≤5000 → ур.1, ≤1000 → ур.2.
    Номер пишет клиент (player_numbers/{pid}), читаем один раз, только для новых игроков
    (на /actions) и в разовой ретроактивной миграции /badgesmigrate."""
    import aiohttp
    try:
        if player_num is None:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/player_numbers/{pid}.json{FB_AUTH}") as r:
                    player_num = await r.json()
        if not isinstance(player_num, (int, float)) or player_num <= 0:
            return None
        tier = 2 if player_num <= 1000 else (1 if player_num <= 5000 else 0)
        if tier:
            return await award_badge(pid, 'pioneer', tier, now_ms)
    except Exception as e:
        print(f"[badges] pioneer {pid}: {e}")
    return None


async def award_withdrawal_badges(user_id, usd_amount, now_ms):
    """Значки "Первая выплата" и "Добытчик" — вызывать из КАЖДОЙ точки, где реально
    записывается успешный вывод USDT (withdrawals_log), иначе часть игроков их не получит."""
    pid = f"tg_{user_id}"
    try:
        await award_badge(pid, 'payout', 1, now_ms)
    except Exception as e:
        print(f"[badges] payout {user_id}: {e}")
    try:
        counts = await bump_badge_stats(pid, {'usdWithdrawn': float(usd_amount or 0)})
        await check_counter_badges(pid, counts, now_ms)
    except Exception as e:
        print(f"[badges] earner {user_id}: {e}")


async def award_named_badge(pid, badge_id, occurrence_key, meta, now_ms):
    """Именные (повторяемые) значки — свой экземпляр за каждое событие (место в турнире,
    место в Большой рыбалке, победа в клановой битве), а не уровень от 1 до 5. Хранятся
    отдельно от обычных значков: badges/{pid}/named/{badge_id}/{occurrence_key}.
    occurrence_key должен быть уникален для события (неделя турнира, номер Большой рыбалки,
    id клановой битвы) — так повторный вызов (retry/повторный settle) не создаёт дубликат."""
    import aiohttp
    safe_key = str(occurrence_key).replace('.', '_').replace('#', '_').replace('$', '_').replace('[', '_').replace(']', '_').replace('/', '_')
    url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/badges/{pid}/named/{badge_id}/{safe_key}.json{FB_AUTH}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url) as r:
                existing = await r.json()
            if existing:
                return None  # уже выдан за это событие
            body = dict(meta or {})
            body['earnedAt'] = now_ms
            body['nft'] = 'pending'  # именные медали — NFT на КАЖДОЕ событие (решение Саши 14.11)
            async with session.put(url, json=body) as r2:
                if r2.status not in (200, 204):
                    print(f"[badges] named {pid} {badge_id} PUT {r2.status}")
                    return None
        return {'id': badge_id, 'named': True, 'key': occurrence_key}
    except Exception as e:
        print(f"[badges] named {pid} {badge_id}: {e}")
        return None


# Разовое событие на день выхода GTA 6 (19.11.2026, решение Саши): кто поймает 1000 рыб
# ИМЕННО за этот день — получает отдельную NFT "в стиле" (не копия брендинга Rockstar —
# своя тематическая картинка, без логотипов/персонажей чужой игры, во избежание прав).
# gta6Baseline — улов игрока на момент первого действия ПОСЛЕ начала события (бутстрап,
# как и везде, без задней даты); событие разовое, occurrence_key фиксирован — одна NFT
# на игрока максимум.
EVENT_GTA6_START_MS = 1795035600000  # 19.11.2026 00:00 МСК
EVENT_GTA6_END_MS = 1795122000000    # 20.11.2026 00:00 МСК (исключительно)
EVENT_GTA6_CATCH_GOAL = 1000

# Разовое событие "Полгода FishFarm" (16.12.2026, решение Саши 13.12): кто поймает 3000 рыб
# ИМЕННО за этот день — получает отдельную юбилейную NFT, той же схемой, что и event_gta6
# (halfyearBaseline — улов на момент первого действия ПОСЛЕ начала события, бутстрап без
# задней даты; событие разовое, occurrence_key фиксирован — одна NFT на игрока максимум).
EVENT_HALFYEAR_START_MS = 1797368400000  # 16.12.2026 00:00 МСК
EVENT_HALFYEAR_END_MS = 1797454800000    # 17.12.2026 00:00 МСК (исключительно)
EVENT_HALFYEAR_CATCH_GOAL = 3000

# Разовое новогоднее событие (31.12.2026, решение Саши 29.12): кто поймает 3000 рыб ИМЕННО
# за этот день — получает отдельную новогоднюю NFT, той же схемой, что и event_gta6/event_halfyear
# (newyear2027Baseline — улов на момент первого действия ПОСЛЕ начала события, бутстрап без
# задней даты; событие разовое, occurrence_key фиксирован — одна NFT на игрока максимум).
EVENT_NEWYEAR2027_START_MS = 1798664400000  # 31.12.2026 00:00 МСК
EVENT_NEWYEAR2027_END_MS = 1798750800000    # 01.01.2027 00:00 МСК (исключительно)
EVENT_NEWYEAR2027_CATCH_GOAL = 3000

REFERRAL_ACTIVE_CATCHES = 500  # реферальный бонус +100/+100 — когда друг поймал столько рыб
_REF_ACTIVE_CHECKED = set()    # pid, для которых в этом процессе уже проверяли бонус (без лишних запросов)
FISH_PER_PACK = 10  # пачка филе/сушёной делается из 10 рыб (startCutting/startDrying в index.html)
TRUCK_RENTAL_MS = 12 * 3600 * 1000
# До этого момента ещё верим старому клиентскому boosts.truckRental (не больше 12 ч вперёд) —
# чтобы аренды, начатые до перехода на серверный truckRentalUntil, не оборвались.
TRUCK_RENTAL_LEGACY_UNTIL_MS = 1791406800000  # 08.10.2026 00:00 МСК


def truck_rental_until(sv, now_ms):
    """До какого момента у игрока действует аренда грузовика — по серверному полю."""
    until = int((sv or {}).get('truckRentalUntil') or 0)
    if now_ms < TRUCK_RENTAL_LEGACY_UNTIL_MS:
        legacy = (sv.get('boosts') or {}).get('truckRental') if isinstance(sv.get('boosts'), dict) else 0
        if isinstance(legacy, (int, float)) and legacy <= now_ms + TRUCK_RENTAL_MS:
            until = max(until, int(legacy))
    return until


UPGRADE_COSTS = {
    'rod':   [200, 800, 3000, 10000, 30000],
    'net':   [500, 2000, 8000, 30000, 100000],
    'boat':  [1500, 10000, 25000, 80000, 250000],
    'sonar': [5000, 25000, 100000, 300000, 1000000],
}
MAX_UPGRADE_LEVEL = 5
TRANSPORT_COST = {'bike': 0, 'moped': 5000, 'car': 50000, 'truck': 300000}
TRANSPORT_CAPACITY = {'bike': 5, 'moped': 15, 'car': 40, 'truck': 100, 'rentalTruck': 200}
TRANSPORT_REPAIR_COST = {'bike': 50, 'moped': 500, 'car': 5000, 'truck': 30000}
# Срок жизни соц.задания (/addsocial, /addsocialbot, /addsociallink) — по истечении
# задание перестаёт отдаваться игроку (social_tasks_list) и приниматься в клейм
# (claim_social_task), даже если admin не удалил его вручную через /removesocial.
SOCIAL_TASK_LIFETIME_MS = 30 * 24 * 60 * 60 * 1000  # 30 суток
DAILY_REWARDS = [10, 25, 50, 100, 200, 400, 1000]
LOCATION_UNLOCK_COST = {'pond': 0, 'river': 100000, 'tropics': 3000000, 'deep': 9000000, 'space': 33000000}
LOCATION_ORDER_LIST = ['pond', 'river', 'tropics', 'deep', 'space']
QUEST_BONUS_BASE = 500
RARE_FISH_PRICE = 25
RARE_FISH_INTERVAL_MS = 3 * 60 * 60 * 1000  # одно окно на каждые 3 часа (20.10.2026; было 2 ч)
RARE_FISH_DURATION_MS = 10 * 60 * 1000      # живёт 10 минут
# 20.10.2026 (решение Саши): время окна внутри 3-часового блока СЛУЧАЙНОЕ — раньше было ровно
# НЕЧЁТНЫЙ_ЧАС:12 МСК каждые 2 ч, лидеры (@Ho3eiN_Moro) ловили окна по будильнику. Сдвиг считается
# из BOT_TOKEN (hmac) — угадать нельзя; игра узнаёт об окне только у сервера (GET /rare_fish и поле
# rare в ответе /actions), сама расписание больше не считает. Последняя минута блока свободна, чтобы
# 5 с запаса на опоздавший улов не перескакивали в следующий блок.
RARE_FISH_SLACK_MS = 60 * 1000


def rare_fish_status(now_ms=None):
    """Окно Осетрины текущего 3-часового блока: {'active', 'startAt', 'endsAt'}. Время следующего окна
    наружу не отдаём — его смысл как раз в том, что его никто не знает заранее."""
    if now_ms is None:
        now_ms = int(time_module.time() * 1000)
    block = now_ms // RARE_FISH_INTERVAL_MS
    span = RARE_FISH_INTERVAL_MS - RARE_FISH_DURATION_MS - RARE_FISH_SLACK_MS
    h = hmac.new(BOT_TOKEN.encode(), f"rare_fish|{block}".encode(), hashlib.sha256).hexdigest()
    start = block * RARE_FISH_INTERVAL_MS + int(h[:12], 16) % span
    ends_at = start + RARE_FISH_DURATION_MS
    return {'active': start <= now_ms < ends_at, 'startAt': start, 'endsAt': ends_at}


def rare_fish_public(now_ms=None):
    """То, что видит игра: идёт ли окно и когда кончится (без времени начала следующего)."""
    rf = rare_fish_status(now_ms)
    if now_ms is None:
        now_ms = int(time_module.time() * 1000)
    # leftMs, а не endsAt: часы телефона могут спешить/отставать, игре нужно «сколько осталось».
    return {'active': True, 'leftMs': rf['endsAt'] - now_ms} if rf['active'] else {'active': False}


async def rare_fish_handler(request):
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    return web.json_response({'ok': True, **rare_fish_public()}, headers=CORS)
DRIED_SELL_MULT = 3
FILET_SELL_MULT_EXACT = 5

# Кухня на сервере (31.12/01.01, решение Саши) — раньше засолка/разделка/сушка/упаковка были
# ЦЕЛИКОМ клиентской бухгалтерией: сервер знал только общий unsoldCaught и не видел, прошла ли
# рыба реальный путь через кухню и не протухла ли партия. Из-за этого продажу филе/сушёной
# (цена выше сырой) ничего не привязывало к тому, что кухня реально была пройдена — скрипт мог
# звать 'sell' с kind='filet'/'dried' по общему остатку без разделки/сушки и без риска порчи.
# Теперь партии (засолка/разделка → сушка/упаковка → готовый запас) и их тайминги ведёт сервер,
# 'sell' для филе/сушёной списывает только из РЕАЛЬНО готового запаса (driedStock/filetStock).
# Таймеры и эффекты бустеров — зеркало клиента (DRY_TIME, PACK_WAIT_MS, fridge/freezer) на момент
# введения, не трогать порознь — см. DRY_TIME в index.html, если измените один — меняйте оба.
KITCHEN_SALT_TIME_MS = 1800000    # 30 мин — startSalting
KITCHEN_CUT_TIME_MS = 7200000     # 2 ч — startCutting
KITCHEN_PACK_WAIT_MS = 5400000    # 1.5 ч на "Сушить"/"Упаковать" после готовности, иначе порча (без Морозильника)
KITCHEN_FILET_LIFE_MS = 10800000        # 3 ч хранения готового филе
KITCHEN_FILET_LIFE_FRIDGE_MS = 21600000  # 6 ч — с Холодильником
KITCHEN_DRIED_LIFE_MS = 21600000        # 6 ч хранения готовой сушёной
KITCHEN_DRIED_LIFE_FRIDGE_MS = 43200000  # 12 ч — с Холодильником
# Время сушки/упаковки в секундах (10 рыб → 1 пакет) — те же числа, что DRY_TIME в index.html.
DRY_TIME = {
    'Карась': 3600, 'Красноперка': 5400, 'Лещ': 7200, 'Щука': 10800,
    'Окунь': 4800, 'Выдра': 7200, 'Крокодил': 10800, 'Гиппо': 14400,
    'Тропик': 5400, 'Попугай': 9000, 'Змея': 12600, 'Бабочка': 18000,
    'Кальмар': 7200, 'Осьминог': 10800, 'Акула': 14400, 'Кит': 21600,
    'Пришелец': 10800, 'НЛО': 14400, 'Галактика': 21600, 'Звезда': 36000,
}


def kitchen_gen_id():
    return secrets.token_hex(8)
PRICE_INTERVAL_MS = 30000
# Цены рынка (13.10.2026, Саша задал сам): у каждой погоды 5 вариантов цены, каждые 30 с у КАЖДОЙ рыбы
# отдельно случайно выбирается один из них. Цифры — цена пачки филе щуки (база 30🪙); для остальных рыб
# пропорционально их базовой цене (вариант / 30 × базовая). Раньше был широкий коридор со случайным
# блужданием — в шторм рыба могла сидеть на «полу», погода не ощущалась.
WEATHER_PRICE_OPTIONS_PIKE_FILET = {
    'perfect': (16, 18, 20, 22, 24),
    'sunny':   (22, 26, 30, 34, 38),
    'cloudy':  (24, 28, 32, 36, 40),
    'rain':    (38, 46, 52, 60, 65),
    'storm':   (70, 75, 80, 85, 90),
}
WEATHER_PRICE_OPTIONS = {k: tuple(round(x / 30, 4) for x in v) for k, v in WEATHER_PRICE_OPTIONS_PIKE_FILET.items()}
# «Колода»: за одну погоду (60 смен по 30 с) каждый из 5 вариантов выпадает ровно 12 раз, порядок случайный
# и свой у каждой рыбы. Колода выводится из (погода, её endsAt, рыба) + секрет бота — хранить её не нужно
# (трафик не растёт), повторный расчёт даёт ту же карту, а игроки не могут заранее вычислить порядок.
WEATHER_PRICE_DECK_REPEAT = 12


def weather_price_deck(deck_key, fish_name, weather_id):
    import random as _r
    seed = hmac.new(BOT_TOKEN.encode(), f"{deck_key}|{fish_name}".encode(), hashlib.sha256).hexdigest()
    deck = list(WEATHER_PRICE_OPTIONS.get(weather_id, WEATHER_PRICE_OPTIONS['sunny'])) * WEATHER_PRICE_DECK_REPEAT
    _r.Random(seed).shuffle(deck)
    return deck
# (мин, макс, средний) множитель — для отчётов и проверок
WEATHER_PRICE_RANGE = {k: (min(v), max(v), round(sum(v) / len(v), 4)) for k, v in WEATHER_PRICE_OPTIONS.items()}
# Точная копия весов из WEATHER_TYPES в index.html — единственное место, где теперь
# решается смена погоды по истечении срока (раньше это делал ЛЮБОЙ клиент, у которого
# истекло по ЕГО собственным часам — если часы устройства спешили, погода могла
# смениться намного раньше положенных 30 минут без какой-либо оплаты; сама механика
# от этого не ломалась (выбор всё равно случайный), но источник истины был ненадёжным).
WEATHER_WEIGHTS = {'sunny': 25, 'cloudy': 30, 'rain': 25, 'storm': 10, 'perfect': 10}
WEATHER_DURATION_MS = 30 * 60 * 1000

def pick_random_weather():
    import random
    total = sum(WEATHER_WEIGHTS.values())
    r = random.random() * total
    acc = 0
    for wid, w in WEATHER_WEIGHTS.items():
        acc += w
        if r <= acc:
            return wid
    return 'sunny'


# Действия, которые раньше слал клиент после крутки лотереи, — теперь только признак
# подделки запроса (см. process_actions и report_legacy_prize_attempt).
LEGACY_CLIENT_PRIZE_ACTIONS = ('lottery_coins', 'grant_fish', 'grant_salt', 'grant_knife', 'grant_truck_ticket')
_LEGACY_PRIZE_ALERTED = set()  # кому уже писали админу в этом процессе — без спама


async def report_legacy_prize_attempt(pid, user_id, count, now_ms):
    """Пишет попытку в suspicious_actions/{pid} и один раз (на процесс) сообщает админу."""
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        url = f"{base}/suspicious_actions/{pid}.json{FB_AUTH}"
        async with aiohttp.ClientSession() as session:
            # patch с приращением, а не put — put затирал соседние счётчики (syncClaims и др.)
            await session.patch(url, json={'legacyPrize': {".sv": {"increment": count}}, 'lastTs': now_ms})
    except Exception as e:
        print(f"[report_legacy_prize_attempt] {pid}: {e}")
    if ADMIN_ID and pid not in _LEGACY_PRIZE_ALERTED:
        _LEGACY_PRIZE_ALERTED.add(pid)
        try:
            await bot.send_message(ADMIN_ID, f"🚨 Попытка накрутки: ID {user_id} прислал {count} старых команд призов лотереи "
                                             f"(lottery_coins/grant_*). Отклонено. Подробнее: /playerinfo {user_id}")
        except Exception:
            pass


_SPECIES_CAP_ALERTED = set()


# Осетрина (14.10.2026): раньше rare_fish_catch не тратила энергию и не ограничивалась по количеству —
# сервер проверял только, что окно открыто, и скрипт мог «поймать» тысячи Осетрин за окно. Теперь каждая
# тратит 1/3 энергии, как обычная рыба, а за одно окно принимается не больше
# RARE_FISH_MAX_SHARE × обычных уловов в этом же окне + RARE_FISH_FREE (честные — ~0.15–0.18).
RARE_FISH_MAX_SHARE = 0.3
RARE_FISH_FREE = 5
_RARE_WINDOW = {}          # pid -> {'w': начало окна, 'c': обычных уловов в окне, 'r': Осетрин}
_RARE_CAP_ALERTED = set()


async def report_rare_cap(pid, user_id, over, now_ms):
    import aiohttp
    try:
        async with aiohttp.ClientSession() as session:
            await session.patch(f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/suspicious_actions/{pid}.json{FB_AUTH}",
                                json={'rareCap': {".sv": {"increment": over}}, 'lastTs': now_ms})
    except Exception as e:
        print(f"[report_rare_cap] {pid}: {e}")
    if ADMIN_ID and pid not in _RARE_CAP_ALERTED:
        _RARE_CAP_ALERTED.add(pid)
        try:
            await bot.send_message(ADMIN_ID, f"🐟 Слишком много Осетрин: ID {user_id} — отклонено {over} сверх возможной доли "
                                             f"(честные ловят ~15% от улова). Подробнее: /actionlog {user_id}")
        except Exception:
            pass


async def report_species_cap(pid, user_id, hits, now_ms):
    """Продажа вида сверх возможной доли улова (FISH_MAX_SHARE) — в suspicious_actions и админу."""
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            await session.patch(f"{base}/suspicious_actions/{pid}.json{FB_AUTH}",
                                json={'speciesCap': {".sv": {"increment": len(hits)}}, 'lastTs': now_ms})
    except Exception as e:
        print(f"[report_species_cap] {pid}: {e}")
    if ADMIN_ID and pid not in _SPECIES_CAP_ALERTED:
        _SPECIES_CAP_ALERTED.add(pid)
        sample = ', '.join(f"{n}×{q} ({l})" for l, n, q in hits[:5])
        try:
            await bot.send_message(ADMIN_ID, f"⚠️ Продажа редкой рыбы сверх возможного улова: ID {user_id}\n"
                                             f"Отклонено: {sample}\nПроверь: /actionlog {user_id}")
        except Exception:
            pass


async def load_fish_stats(pid):
    """fish_stats/{pid} или None, если прочитать не удалось (тогда лимит видов не проверяем)."""
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/fish_stats/{pid}.json{FB_AUTH}") as r:
                if r.status != 200:
                    return None
                data = await r.json()
        return data if isinstance(data, dict) else {}
    except Exception as e:
        print(f"[load_fish_stats] {pid}: {e}")
        return None


BULK_SELL_RATE = {'fresh': 0.01, 'filet': 0.02, 'dried': 0.03}  # плоская ставка за штуку, * множитель локации


def pick_lottery_prize(mult, jackpot, include_jackpot=True, allow_nft=True):
    """
    Определяет приз лотереи — точная копия весов из index.html, но теперь единственное
    место, где это решается (сервер), а не клиент. Возвращает dict с полями:
    kind ('coins'|'fish'|'salt'|'knife'|'truck_ticket'|'jackpot'), amount, label.

    include_jackpot=False — джекпот растят только платные крутки за ⭐ и бесплатная
    Premium-крутка (см. grow_jackpot в lottery_spin/successful_payment), крутка за
    рекламу сама его не растит (решение Саши — реклама ничего не вкладывает в пул,
    только доступна раз в час без всякой платы). Но с 28.09.2026 реклама всё же МОЖЕТ
    выиграть уже накопленный джекпот — вызывающий код (lottery_spin) передаёт
    include_jackpot=True для рекламы, только когда jackpot>=AD_JACKPOT_WIN_THRESHOLD
    (150) — выше порога для платных/Premium-круток (JACKPOT_WIN_THRESHOLD, 125), так
    как реклама сама в пул ничего не вкладывает, и отдавать его бесплатно сразу после
    чужого выигрыша было бы слишком щедро по отношению к платящим игрокам, которые
    этот джекпот растили.
    """
    import random
    c1 = round(300 * mult)
    c2 = round(500 * mult)
    f1 = round(100 * mult)
    s1 = round(15 * mult)
    k1 = round(15 * mult)
    prizes = [
        {'kind': 'coins', 'amount': c1, 'label': f'🪙 {c1:,} монет', 'weight': 40},
        {'kind': 'coins', 'amount': c2, 'label': f'🪙 {c2:,} монет', 'weight': 25},
        {'kind': 'fish', 'amount': f1, 'label': f'🐟 {f1:,} рыб на склад', 'weight': 45},
        {'kind': 'salt', 'amount': s1, 'label': f'🧂 {s1:,} соли на склад', 'weight': 10},
        {'kind': 'knife', 'amount': k1, 'label': f'🔪 {k1:,} ножей на склад', 'weight': 7},
        # 14.12.2026 (решение Саши): билет на грузовик снижен с 3 до 2.43 (~1.85% → ~1.5%),
        # снятые 0.4 п.п. переданы дырявому сапогу (см. ниже, weight 10 → 10.65).
        {'kind': 'truck_ticket', 'amount': 1, 'label': '🚛 Билет на аренду грузовика (12ч)', 'weight': 2.43},
        # 11.11.2026 (решение Саши): новые призы без денег — энергия +25, Удачная рыбалка на 1 час.
        # Вес взят у сапога (30 → 10), сумма весов осталась 160 — доли старых призов и 1% джекпота
        # не изменились. 14.12.2026: третий приз этой пачки, «бесплатная крутка», заменён на билет
        # бесплатного ускорения доставки (решение Саши) — тот же вес 4, доли остальных призов
        # не изменились. Билет копится в saves/{pid}.deliveryTickets (см. use_delivery_ticket),
        # тратится игроком на кнопке "Бесплатно" рядом с платным 🚀 на Рынке — там, где обычно
        # ускоряют доставку за ⭐ (не влияет на экономику: деньги за рыбу уже лежат в эскроу
        # с момента продажи, билет просто пропускает ожидание таймера на клиенте).
        {'kind': 'energy', 'amount': LOTTERY_ENERGY_PRIZE, 'label': f'⚡ +{LOTTERY_ENERGY_PRIZE} энергии', 'weight': 10},
        {'kind': 'luck', 'amount': LOTTERY_LUCK_MIN, 'label': f'🎣 Удачная рыбалка на {LOTTERY_LUCK_MIN} мин', 'weight': 6},
        {'kind': 'delivery_ticket', 'amount': 1, 'label': '🎫 Билет быстрой доставки', 'weight': 4},
        {'kind': 'boot', 'amount': 0, 'label': '👢 Дырявый сапог... в следующий раз повезёт!', 'weight': 10.65},
    ]
    if allow_nft:
        # 19.11.2026 (решение Саши): отдельная настоящая NFT как приз лотереи — очень
        # редкий (вес 2 из общих ~162, без джекпота), в очередь на чеканку вручную, как и NFT за значки
        # (см. award_named_badge/lottery_nft_of, /nftqueue, /nftmint подхватывают сами).
        # С 24.11 недоступен бесплатным круткам (реклама/Premium) — чеканка стоит реальный
        # газ TON, а эти крутки ничем не ограничены по числу, так что иначе NFT можно
        # было бы фармить бесконечно и бесплатно (повод — разбор с Сашей по @Upasigospod,
        # у которого набралось 2 штуки в основном с рекламных круток).
        prizes.append({'kind': 'nft', 'amount': 1, 'label': '🖼 Редкая NFT! Жди личного сообщения.', 'weight': 2})
    # Пока накопленный джекпот меньше порога — его вообще не добавляем в пул призов,
    # то есть выиграть его физически нельзя (вес 0 и "weight: 0.0001" дали бы то же самое,
    # но явное условие понятнее). Выше порога — флэт 1% шанс (раньше было 0.1% в
    # промежуточном диапазоне и 1% только от 200+ — теперь полный 1% сразу от порога,
    # т.е. от JACKPOT_WIN_THRESHOLD=125 для ⭐/Premium и от AD_JACKPOT_WIN_THRESHOLD=150
    # для рекламы; проверено: 1.616162/(160+1.616162)≈0.01).
    if include_jackpot and jackpot >= JACKPOT_WIN_THRESHOLD:
        prizes.append({'kind': 'jackpot', 'amount': int(jackpot), 'label': f'⭐ ДЖЕКПОТ {int(jackpot)} Stars',
                        'weight': 1.616162})
    total = sum(p['weight'] for p in prizes)
    r = random.random() * total
    acc = 0
    for p in prizes:
        acc += p['weight']
        if r <= acc:
            return p
    return prizes[0]


async def claim_jackpot_prize(session, base, prize, mult):
    """Джекпот забирается атомарно (ETag): читаем пул и сбрасываем на 50 одной операцией.
    Раньше пул сбрасывался ПОСЛЕ начисления простым PUT — две выигрышные крутки почти
    одновременно (разные игроки) обе читали полный пул и обе получали весь джекпот.
    Не успел (пул уже сброшен кем-то) — вместо джекпота крупный приз монетами."""
    if prize.get('kind') != 'jackpot':
        return prize
    url = f"{base}/jackpot/amount.json{FB_AUTH}"
    for _ in range(6):
        async with session.get(url, headers={"X-Firebase-ETag": "true"}) as r:
            etag = r.headers.get("ETag")
            cur = await r.json()
        cur = cur if isinstance(cur, (int, float)) else 0
        if cur < JACKPOT_WIN_THRESHOLD:
            break
        async with session.put(url, json=50, headers={"If-Match": etag} if etag else {}) as w:
            if w.status == 412:
                continue
            if w.status not in (200, 204):
                raise RuntimeError(f"jackpot reset PUT {w.status}")
            amount = int(cur)
            return {'kind': 'jackpot', 'amount': amount, 'label': f'⭐ ДЖЕКПОТ {amount} Stars'}
    c2 = round(500 * mult)
    return {'kind': 'coins', 'amount': c2, 'label': f'🪙 {c2:,} монет'}


async def roll_lottery_prize(session, base, mult, jackpot, include_jackpot=True, allow_nft=True):
    """Выбирает приз и сразу забирает джекпот, если выпал. allow_nft=False — см. pick_lottery_prize
    (крутки за рекламу и бесплатная Premium-крутка NFT выдавать не должны, 24.11).
    «🎟 Бесплатная крутка» убрана из призов 14.12.2026 (решение Саши) — prize['bonus']
    (второй приз следующим броском) больше никогда не выставляется; lottery_prize_list
    это переживает штатно (bonus просто отсутствует)."""
    return await claim_jackpot_prize(session, base, pick_lottery_prize(mult, jackpot, include_jackpot, allow_nft=allow_nft), mult)


def lottery_prize_list(prize):
    """Сам приз + второй приз бесплатной крутки, если есть."""
    out = [prize]
    if isinstance(prize.get('bonus'), dict):
        out.append(prize['bonus'])
    return out


def lottery_jackpot_of(prize):
    for p in lottery_prize_list(prize):
        if p.get('kind') == 'jackpot':
            return p
    return None


def lottery_nft_of(prize):
    for p in lottery_prize_list(prize):
        if p.get('kind') == 'nft':
            return p
    return None


async def handle_lottery_nft_win(pid, username, user_id, now_ms, idx=None):
    """Выпала NFT в лотерее (kind='nft') — кладём в ту же очередь, что и NFT за значки
    (badges/{pid}/named/lottery_nft/{ts}, nft:'pending' выставляется самим
    award_named_badge), подхватывается существующими /nftqueue и /nftmint без доп. правок.
    Личное сообщение игроку не шлём отдельно — приз уже виден в результате крутки
    (label), только короткое уведомление вам, чтобы не забыть почеканить.
    idx — порядковый номер приза внутри ОДНОЙ оптовой покупки (apply_lottery_bulk_prizes
    зовёт это несколько раз с одним и тем же now_ms): без него две NFT в одной оптовой
    покупке получали одинаковый occurrence_key и award_named_badge тихо отбрасывал вторую
    как "уже выдана" (потеря NFT, повод — @mmmss567 16.12, 2 уведомления админу вместо 1 медали)."""
    key = str(now_ms) if idx is None else f"{now_ms}_{idx}"
    try:
        await award_named_badge(pid, 'lottery_nft', key, {}, now_ms)
    except Exception as e:
        print(f"[lottery] nft prize {pid}: {e}")
    if ADMIN_ID:
        try:
            await bot.send_message(ADMIN_ID, f"🖼 Выпала NFT в лотерее! 👤 @{username} (ID {user_id})\nДобавлено в очередь — /nftqueue, /nftmint.")
        except Exception:
            pass


async def lottery_max_energy(session, base, pid, sv, now_ms, user_id):
    """Потолок энергии для приза «⚡ +25» — как у энергии за рекламу: 100 (Premium 150) + бонус клана."""
    m = 150 if await is_premium(user_id) else 100
    try:
        m += (await clan_bonus_ctx(session, base, pid, sv, now_ms))['bonuses']['maxEnergy']
    except Exception as e:
        print(f"[lottery] clan maxEnergy for {pid} failed: {e}")
    return m


def lottery_apply_prizes(merged, prize, now_ms, max_energy=100):
    """Начисляет приз (и второй приз бесплатной крутки) в merged — копию saves. Каждый следующий приз
    считается от уже обновлённого merged. 'jackpot' здесь не начисляется (глобальный пул), 'luck' —
    бустер, его включает игра (boosts пишет клиент), 'boot' — ничего."""
    for p in lottery_prize_list(prize):
        kind = p.get('kind')
        if kind == 'coins':
            merged['coins'] = round((float(merged.get('coins', 0) or 0) + p['amount']) * 100) / 100
            merged['totalEarned'] = round((float(merged.get('totalEarned', 0) or 0) + p['amount']) * 100) / 100
        elif kind == 'fish':
            merged['caught'] = int(merged.get('caught', 0) or 0) + p['amount']
            merged['unsoldCaught'] = round((float(merged.get('unsoldCaught', 0) or 0) + p['amount']) * 100) / 100
        elif kind in ('salt', 'knife'):
            loc = merged.get('loc') or 'pond'
            field = 'saltByLoc' if kind == 'salt' else 'knifeByLoc'
            by_loc = merged.get(field) or {}
            by_loc = dict(by_loc) if isinstance(by_loc, dict) else {}
            by_loc[loc] = (by_loc.get(loc) or 0) + p['amount']
            merged[field] = by_loc
        elif kind == 'truck_ticket':
            merged['truckTickets'] = (merged.get('truckTickets') or 0) + 1
        elif kind == 'delivery_ticket':
            merged['deliveryTickets'] = (merged.get('deliveryTickets') or 0) + 1
        elif kind == 'energy':
            # +25 к текущей энергии (с регеном по времени) — даже сверх полного бака (energy_now).
            last_upd = merged.get('lastEnergyUpdate') or now_ms
            prev = float(merged.get('energy') if merged.get('energy') is not None else max_energy)
            cur = energy_now(prev, (now_ms - last_upd) / 1000, max_energy)
            merged['energy'] = round((cur + p['amount']) * 100) / 100  # сверх потолка тоже (решение Саши 11.11)
            merged['lastEnergyUpdate'] = now_ms
            p['energyNow'] = merged['energy']
    stats = merged.get('lotteryStats')
    stats = dict(stats) if isinstance(stats, dict) else {}
    wins = stats.get('wins') if isinstance(stats.get('wins'), dict) else {}
    wins = dict(wins)
    for p in lottery_prize_list(prize):
        wins[p['kind']] = (wins.get(p['kind']) or 0) + 1
    stats['wins'] = wins
    return stats


async def apply_lottery_prize(pid, prize, mult, grow_jackpot, username='Игрок', via='unknown'):
    """
    Применяет уже выбранный сервером приз лотереи к реальным данным игрока в Firebase.
    Используется только для платной прокрутки за Stars (successful_payment) — бесплатные
    прокрутки (за рекламу/Premium) теперь атомарны прямо внутри lottery_spin, см. там же
    подробный комментарий про гонку. Здесь та же защита: ETag-блокировка с retry на
    saves/{pid}, а не отдельные незащищённые PATCH — иначе оплаченный Stars приз мог бы
    так же тихо потеряться при гонке с обычным /actions, как терялись квест/доставка
    у других игроков.
    """
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    saves_url = f"{base}/saves/{pid}.json{FB_AUTH}"
    async with aiohttp.ClientSession() as session:
        for attempt in range(6):
            async with session.get(saves_url, headers={"X-Firebase-ETag": "true"}) as resp:
                etag = resp.headers.get("ETag")
                sv = await resp.json()
            sv = sv or {}

            merged = dict(sv)
            now_ms = int(time_module.time() * 1000)
            max_energy = (await lottery_max_energy(session, base, pid, sv, now_ms, pid[3:])
                          if any(p.get('kind') == 'energy' for p in lottery_prize_list(prize)) else 100)
            # Все виды призов (и второй приз бесплатной крутки) — lottery_apply_prizes; 'jackpot' начисляется
            # отдельно ниже (глобальный путь jackpot/amount, не per-player).
            stats = lottery_apply_prizes(merged, prize, now_ms, max_energy)
            spins_key = f"{via}Spins"
            stats[spins_key] = (stats.get(spins_key) or 0) + 1
            merged['lotteryStats'] = stats

            headers = {"If-Match": etag} if etag else {}
            try:
                async with session.put(saves_url, json=merged, headers=headers) as put_resp:
                    if put_resp.status == 412:
                        continue
                    break
            except Exception:
                break  # не смогли записать — лучше не начислить молча дважды, чем гадать

        # Значок "Азартный" — по общему числу круток (lotteryStats), без нового счётчика.
        try:
            if _any_lap_crossed(_lottery_total_spins(sv.get('lotteryStats')),
                                 _lottery_total_spins(stats), BADGE_DEFS['gambler']['thresholds']):
                await update_badge_laps(pid, 'gambler', _lottery_total_spins(stats), now_ms)
        except Exception as e:
            print(f"[badges] gambler {pid}: {e}")
        # Значок "Сапожник" — по числу выпавших "👢 Дырявый сапог" (тоже из lotteryStats.wins.boot).
        try:
            if _any_lap_crossed(_lottery_boot_count(sv.get('lotteryStats')),
                                 _lottery_boot_count(stats), BADGE_DEFS['boot']['thresholds']):
                await update_badge_laps(pid, 'boot', _lottery_boot_count(stats), now_ms)
        except Exception as e:
            print(f"[badges] boot {pid}: {e}")

        # Пишем результат клиенту СРАЗУ, как только приз реально начислен в saves — ДО
        # медленной админ-возни ниже (сброс джекпота, рассылка в личку и группу поддержки).
        # Раньше это писалось в вызывающем коде уже ПОСЛЕ всей этой функции целиком —
        # для обычных призов разница не была заметна, но для джекпота (пул + 2 сообщения
        # в Telegram) суммарное время легко вылезало за 8-секундное окно клиентского
        # опроса pollLotteryResult(), и игрок получал "результат придёт позже" фолбэк,
        # хотя приз уже был честно зачислен — просто клиент не дождался подтверждения.
        try:
            await session.put(f"{base}/pending_boosts/{pid}/lottery_result.json{FB_AUTH}", json=prize)
        except Exception:
            pass

        # Приз "рыба" меняет caught в saves, но leaderboard.caught (откуда берёт данные
        # live-счёт клановых турниров) обновляет только /actions при обычной ловле — эта
        # ветка писала мимо него, и улов из лотереи "не считался" в турнире, пока игрок не
        # поймает ещё хоть одну рыбу вручную. Дублируем caught в leaderboard тем же best-effort
        # PATCH, что и везде (clanId и т.п.) — не блокирует начисление приза при сбое.
        fish_won = sum(p['amount'] for p in lottery_prize_list(prize) if p.get('kind') == 'fish')
        if fish_won:
            try:
                await session.patch(f"{base}/leaderboard/{pid}.json{FB_AUTH}", json={'caught': merged.get('caught', 0)})
            except Exception:
                pass
            await _bf_track_catch(session, base, pid)
            # Рыба из лотереи тоже идёт в лимит видов при продаже (fish_stats, см. FISH_MAX_SHARE).
            _spawn_bg(bump_fish_stats(pid, {f"{sv.get('loc') if sv.get('loc') in FISH_BY_LOC else 'pond'}/c": fish_won}))

        # Диагностический лог — та же цель, что в lottery_spin: чтобы честные призы за
        # Stars не путались с подозрительными "скачками" при последующем аудите баланса.
        try:
            coins_before_log = round(float(sv.get('coins', 0) or 0) * 100) / 100
            coins_after_log = round(float(merged.get('coins', sv.get('coins', 0)) or 0) * 100) / 100
            await session.post(f"{base}/action_logs/{pid}.json{FB_AUTH}", json={
                "ts": int(time_module.time() * 1000),
                "coins_before": coins_before_log,
                "coins_after": coins_after_log,
                "n_actions": 1,
                "src": f"lottery_{via}",
                "prize": '+'.join(p.get('kind') or '?' for p in lottery_prize_list(prize))
            })
        except Exception:
            pass

        jp_won = lottery_jackpot_of(prize)
        if jp_won:
            # пул уже сброшен в claim_jackpot_prize
            await broadcast_jackpot_win(username, jp_won['amount'], _uid_of(None, pid))
            try:
                await award_badge(pid, 'jackpot', 1, now_ms)
            except Exception as e:
                print(f"[badges] jackpot {pid}: {e}")
        elif grow_jackpot:
            jackpot_url = f"{base}/jackpot/amount.json{FB_AUTH}"
            for j_attempt in range(6):
                async with session.get(jackpot_url, headers={"X-Firebase-ETag": "true"}) as jresp:
                    jetag = jresp.headers.get("ETag")
                    j = await jresp.json()
                j = j if (j and 50 <= j <= 1000) else 50
                jheaders = {"If-Match": jetag} if jetag else {}
                async with session.put(jackpot_url, json=round((j + 0.5) * 10) / 10, headers=jheaders) as jput:
                    if jput.status == 412:
                        continue
                    break
        if lottery_nft_of(prize):
            await handle_lottery_nft_win(pid, username, _uid_of(None, pid), now_ms)


async def apply_lottery_bulk_prizes(pid, mult, jackpot, username='Игрок', via='star', count=LOTTERY_BULK_SPINS, grow_jackpot=True):
    """
    Оптовая покупка круток лотереи (14.12.2026, решение Саши) — та же механика, что
    apply_lottery_prize, но `count` круток за ОДНУ запись в saves/{pid} (а не count
    отдельных PUT) — иначе трафик на самый дорогой узел (saves/{pid}, см. "Трафик
    Firebase") вырос бы в 12 раз на каждую такую покупку. Джекпот — отдельный маленький
    узел (jackpot/amount), его читаем/пишем за КАЖДУЮ крутку как обычно
    (claim_jackpot_prize внутри roll_lottery_prize, рост +0.5 ниже) — это дёшево по
    трафику в отличие от saves/{pid}.
    """
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    saves_url = f"{base}/saves/{pid}.json{FB_AUTH}"
    all_prizes = []
    sv = {}
    stats = {}
    async with aiohttp.ClientSession() as session:
        for attempt in range(6):
            async with session.get(saves_url, headers={"X-Firebase-ETag": "true"}) as resp:
                etag = resp.headers.get("ETag")
                sv = await resp.json()
            sv = sv or {}

            merged = dict(sv)
            now_ms = int(time_module.time() * 1000)
            max_energy = await lottery_max_energy(session, base, pid, sv, now_ms, pid[3:])
            all_prizes = []
            for _ in range(count):
                prize = await roll_lottery_prize(session, base, mult, jackpot)
                all_prizes.append(prize)
                stats = lottery_apply_prizes(merged, prize, now_ms, max_energy)
            spins_key = f"{via}Spins"
            stats[spins_key] = (stats.get(spins_key) or 0) + count
            merged['lotteryStats'] = stats

            headers = {"If-Match": etag} if etag else {}
            try:
                async with session.put(saves_url, json=merged, headers=headers) as put_resp:
                    if put_resp.status == 412:
                        continue
                    break
            except Exception:
                break  # не смогли записать — лучше не начислить молча дважды, чем гадать

        try:
            if _any_lap_crossed(_lottery_total_spins(sv.get('lotteryStats')),
                                 _lottery_total_spins(stats), BADGE_DEFS['gambler']['thresholds']):
                await update_badge_laps(pid, 'gambler', _lottery_total_spins(stats), now_ms)
        except Exception as e:
            print(f"[badges] gambler {pid}: {e}")
        try:
            if _any_lap_crossed(_lottery_boot_count(sv.get('lotteryStats')),
                                 _lottery_boot_count(stats), BADGE_DEFS['boot']['thresholds']):
                await update_badge_laps(pid, 'boot', _lottery_boot_count(stats), now_ms)
        except Exception as e:
            print(f"[badges] boot {pid}: {e}")

        # Результат клиенту — весь список призов одной записью с меткой bulk:True
        # (см. displayServerLotteryBulk в index.html), по той же схеме, что и для
        # одиночной крутки (pending_boosts/lottery_result).
        try:
            await session.put(f"{base}/pending_boosts/{pid}/lottery_result.json{FB_AUTH}",
                               json={"bulk": True, "count": count, "prizes": all_prizes})
        except Exception:
            pass

        fish_won = sum(p['amount'] for prize in all_prizes for p in lottery_prize_list(prize) if p.get('kind') == 'fish')
        if fish_won:
            try:
                await session.patch(f"{base}/leaderboard/{pid}.json{FB_AUTH}", json={'caught': merged.get('caught', 0)})
            except Exception:
                pass
            await _bf_track_catch(session, base, pid)
            _spawn_bg(bump_fish_stats(pid, {f"{sv.get('loc') if sv.get('loc') in FISH_BY_LOC else 'pond'}/c": fish_won}))

        try:
            coins_before_log = round(float(sv.get('coins', 0) or 0) * 100) / 100
            coins_after_log = round(float(merged.get('coins', sv.get('coins', 0)) or 0) * 100) / 100
            await session.post(f"{base}/action_logs/{pid}.json{FB_AUTH}", json={
                "ts": int(time_module.time() * 1000),
                "coins_before": coins_before_log,
                "coins_after": coins_after_log,
                "n_actions": count,
                "src": f"lottery_{via}_bulk",
                "prize": '+'.join(p.get('kind') or '?' for prize in all_prizes for p in lottery_prize_list(prize))
            })
        except Exception:
            pass

        for prize_idx, prize in enumerate(all_prizes):
            jp_won = lottery_jackpot_of(prize)
            if jp_won:
                # пул уже сброшен в claim_jackpot_prize (внутри roll_lottery_prize)
                await broadcast_jackpot_win(username, jp_won['amount'], _uid_of(None, pid))
                try:
                    await award_badge(pid, 'jackpot', 1, now_ms)
                except Exception as e:
                    print(f"[badges] jackpot {pid}: {e}")
            elif grow_jackpot:
                jackpot_url = f"{base}/jackpot/amount.json{FB_AUTH}"
                for j_attempt in range(6):
                    async with session.get(jackpot_url, headers={"X-Firebase-ETag": "true"}) as jresp:
                        jetag = jresp.headers.get("ETag")
                        j = await jresp.json()
                    j = j if (j and 50 <= j <= 1000) else 50
                    jheaders = {"If-Match": jetag} if jetag else {}
                    async with session.put(jackpot_url, json=round((j + 0.5) * 10) / 10, headers=jheaders) as jput:
                        if jput.status == 412:
                            continue
                        break
            if lottery_nft_of(prize):
                await handle_lottery_nft_win(pid, username, _uid_of(None, pid), now_ms, prize_idx)


async def get_market_prices():
    """
    Глобальные серверные цены рынка — общие для всех игроков, генерируются на сервере,
    поэтому их нельзя подделать записью в собственное сохранение.
    Обновляются раз в 30с (PRICE_INTERVAL_MS) фоновым циклом price_regeneration_loop.
    Каждые 30с у каждой рыбы берётся следующая «карта» её колоды текущей погоды (weather_price_deck):
    5 вариантов цены по 12 раз в случайном порядке. При смене погоды — новая колода (≤30с).
    """
    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{base}/market/prices.json{FB_AUTH}") as resp:
            data = await resp.json()
        now_ms = int(time.time() * 1000)
        if data and isinstance(data, dict) and data.get('ts') and data.get('cur') \
                and now_ms - data['ts'] < PRICE_INTERVAL_MS:
            return data['cur']

        # Чтение погоды — с ретраями. Раньше здесь был голый except: pass, и при любом сбое
        # Firebase погода молча превращалась в "ясно". Теперь 3 попытки, а если не вышло —
        # берём ПОСЛЕДНЮЮ известную погоду из предыдущей записи цен, а не "ясно".
        weather_id = None
        deck_key = None
        for w_attempt in range(3):
            try:
                async with session.get(f"{base}/weather.json{FB_AUTH}") as wresp:
                    w = await wresp.json()
                if w and isinstance(w, dict) and w.get('endsAt', 0) > now_ms:
                    weather_id = w.get('id')
                    deck_key = f"{weather_id}:{w.get('endsAt')}"
                else:
                    weather_id = 'sunny'  # погода истекла и ещё не обновлена — нейтральная
                    deck_key = f"sunny:expired:{(w or {}).get('endsAt') if isinstance(w, dict) else 0}"
                break
            except Exception as e:
                if w_attempt == 2:
                    print(f"get_market_prices: не удалось прочитать погоду после 3 попыток: {e}")
                else:
                    await asyncio.sleep(0.3)
        if weather_id is None:
            weather_id = (data.get('weather') if isinstance(data, dict) else None) or 'sunny'
            deck_key = (data.get('deck') if isinstance(data, dict) else None) or f"{weather_id}:fallback"
        # Номер карты в колоде: следующая после прошлой, если колода та же; новая погода — с начала.
        # Детерминированно: два одновременных пересчёта запишут одно и то же.
        prev_n = data.get('n') if isinstance(data, dict) and data.get('deck') == deck_key else None
        n = 0 if prev_n is None else (int(prev_n) + 1) % (len(WEATHER_PRICE_OPTIONS['sunny']) * WEATHER_PRICE_DECK_REPEAT)
        new_cur = {}
        for name, base_price in BASE_PRICES.items():
            new_cur[name] = round(base_price * weather_price_deck(deck_key, name, weather_id)[n] * 100) / 100
        await session.put(f"{base}/market/prices.json{FB_AUTH}",
                          json={'cur': new_cur, 'weather': weather_id, 'deck': deck_key, 'n': n, 'ts': now_ms})
        return new_cur


async def reset_progress(request):
    """
    Игрок нажал "Сбросить прогресс" в настройках. coins/caught/totalEarned/upgLevels/
    energy/unsoldCaught теперь пишет только сервер — клиент больше не может обнулить их
    напрямую в Firebase, поэтому нужен отдельный серверный сброс.

    deposits тоже обнуляем здесь: раньше открытый вклад (заморож. монеты) переживал сброс —
    игрок получал чистый профиль, но с фантомным вкладом, который потом закрывался и возвращал
    монеты, не согласующиеся с "чистым" состоянием после сброса.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user_id = json.loads(verified.get('user', '{}')).get('id')
    except Exception:
        real_user_id = None
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)

    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    now_ms = int(time.time() * 1000)

    try:
        async with aiohttp.ClientSession() as session:
            await session.patch(f"{base}/saves/{pid}.json{FB_AUTH}", json={
                "coins": 0,
                "caught": 0,
                "totalEarned": 0,
                "upgLevels": {},
                "energy": 100,
                "lastEnergyUpdate": now_ms,
                "unsoldCaught": 0,
                "ulocs": ["pond"],
                "unlockedTransports": ["bike"],
                "durability": {"bike": 100, "moped": 100, "car": 100, "truck": 100},
                "dailyDay": 0,
                # dailyLastClaim / comebackClaimedAt / questBonusDate / lastAdLotterySpin /
                # premiumFreeSpinDate НЕ сбрасываем (08.10.2026): это таймеры «раз в день/час».
                # Сброс их обнулял — новый аккаунт без монет мог крутить рекламную/премиум-лотерею
                # (с шансом на джекпот) и брать дневные бонусы без ограничений: сброс → крутка → сброс.
                "deliveryEscrow": 0,
                "deliveryEscrow2": 0,
                "deposits": [],
                "lastSeen": now_ms
            })
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    # Тот же фикс, что и для лотерейных призов "рыба" (см. apply_lottery_prize/lottery_spin):
    # saves/{pid}/caught обнулили, но leaderboard/{pid}/caught — отдельная копия, которую
    # читает живой счёт клановых турниров — сама по себе не пересчитывается. Без этого
    # patch'а игрок, сбросивший прогресс, ходил бы с "призрачным" высоким caught в
    # лидерборде/турнирах до своего следующего /actions. Best-effort — сам сброс уже
    # прошёл успешно, сбой здесь не должен превращаться в ошибку для игрока.
    try:
        async with aiohttp.ClientSession() as session:
            await session.patch(f"{base}/leaderboard/{pid}.json{FB_AUTH}", json={'caught': 0, 'coins': 0, 'totalEarned': 0})
    except Exception:
        pass

    return web.json_response({'ok': True}, headers=CORS)


# ── Подтверждение рекламы от AdsGram (Reward URL, с 14.10.2026) ─────────────────────────
# Раньше энергия/крутка за рекламу выдавались «на слово» игры. Теперь AdsGram после просмотра шлёт
# GET на /adsgram_reward/<секрет>?userid=<telegram id> (адрес выдаёт /adsgramurl, секрет — из BOT_TOKEN,
# Claude его не знает). Сервер копит «кредиты просмотров» в закрытом узле ad_credits/{uid} (до 3 шт.,
# живут 15 мин) и при награде за рекламу забирает один. Режим — config/ads_strict: выключен (мягкий) —
# награда как раньше, но неподтверждённые считаются (ad_unconfirmed/{uid}, /adsstats); включён
# (/adsstrict on) — без подтверждения награды нет. AdsGram шлёт подтверждение ПОСЛЕ награды в игре,
# поэтому в строгом режиме ждём его до ADS_WAIT_S секунд.
ADS_CREDIT_TTL_MS = 15 * 60 * 1000
ADS_CREDIT_CAP = 3
ADS_WAIT_S = 8
ADS_SOFT_WAIT_S = 3    # мягкий режим: короткая проверка, дальше ждём событие от AdsGram (_ADS_PENDING)
_ADS_STATS = {'since': 0, 'callbacks': 0, 'claims': 0, 'confirmed': 0, 'unconfirmed': 0, 'bad_secret': 0,
              'late': 0, 'delays': []}
# Замер задержки подтверждений (15.10.2026): в мягком режиме награды, для которых подтверждение ещё не
# пришло, ждут здесь до ADS_PENDING_MAX_MS; пришло позже — считаем «поздним» и запоминаем задержку,
# не пришло совсем — только тогда пишем в ad_unconfirmed. Без опроса Firebase — по событию от AdsGram.
ADS_PENDING_MAX_MS = 15 * 60 * 1000
_ADS_PENDING = {}   # uid -> [(ts заявки, вид награды)]


# Статистика рекламы переживает перезапуск бота (15.10.2026): раньше любая загрузка на GitHub обнуляла /adsstats.
# Раз в минуту сохраняем _ADS_STATS в закрытый узел ads_stats (только если изменилась), при старте — читаем.
ADS_STATS_URL = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/ads_stats.json{FB_AUTH}"
_ADS_STATS_SAVED = {'json': None}


async def ads_stats_load():
    import aiohttp
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(ADS_STATS_URL) as r:
                saved = await r.json()
        if isinstance(saved, dict):
            for k in ('since', 'callbacks', 'claims', 'confirmed', 'unconfirmed', 'bad_secret', 'late'):
                if isinstance(saved.get(k), (int, float)):
                    _ADS_STATS[k] = int(saved[k])
            if isinstance(saved.get('delays'), list):
                _ADS_STATS['delays'] = [int(x) for x in saved['delays'] if isinstance(x, (int, float))][-300:]
            _ADS_STATS_SAVED['json'] = json.dumps(_ADS_STATS, sort_keys=True)
    except Exception as e:
        print(f"[ads_stats_load] {e}")


async def ads_stats_saver_loop():
    import aiohttp
    while True:
        await asyncio.sleep(60)
        try:
            cur = json.dumps(_ADS_STATS, sort_keys=True)
            if cur != _ADS_STATS_SAVED['json']:
                async with aiohttp.ClientSession() as session:
                    await session.put(ADS_STATS_URL, json=_ADS_STATS)
                _ADS_STATS_SAVED['json'] = cur
        except Exception as e:
            print(f"[ads_stats_saver_loop] {e}")


def _ads_record_delay(ms):
    d = _ADS_STATS['delays']
    d.append(int(ms))
    if len(d) > 300:
        del d[:len(d) - 300]


def _ads_expire_pending(now_ms):
    """Заявки без подтверждения дольше ADS_PENDING_MAX_MS — окончательно неподтверждённые."""
    for uid in list(_ADS_PENDING):
        keep = []
        for ts, kind in _ADS_PENDING[uid]:
            if now_ms - ts > ADS_PENDING_MAX_MS:
                _spawn_bg(_ad_mark_unconfirmed(uid, kind))
            else:
                keep.append((ts, kind))
        if keep:
            _ADS_PENDING[uid] = keep
        else:
            _ADS_PENDING.pop(uid, None)
_ADS_STRICT = {'v': False, 'ts': 0}


def adsgram_secret():
    return hmac.new(BOT_TOKEN.encode(), b"adsgram-reward", hashlib.sha256).hexdigest()[:24]


async def ads_strict_mode():
    now = time_module.time()
    if now - _ADS_STRICT['ts'] > 60:
        import aiohttp
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/config/ads_strict.json{FB_AUTH}") as r:
                    _ADS_STRICT['v'] = bool(await r.json())
            _ADS_STRICT['ts'] = now
        except Exception as e:
            print(f"[ads_strict_mode] {e}")
    return _ADS_STRICT['v']


async def adsgram_reward(request):
    """GET от AdsGram: игрок досмотрел рекламу — кладём кредит просмотра."""
    if not hmac.compare_digest(str(request.match_info.get('secret', '')), adsgram_secret()):
        _ADS_STATS['bad_secret'] += 1
        return web.Response(status=404, text='not found')
    uid = str(request.query.get('userid') or request.query.get('userId') or '').strip()
    if not uid.isdigit():
        return web.Response(status=400, text='bad userid')
    import aiohttp
    url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/ad_credits/{uid}.json{FB_AUTH}"
    now_ms = int(time_module.time() * 1000)
    _ads_expire_pending(now_ms)
    _ADS_STATS['callbacks'] += 1
    pend = _ADS_PENDING.get(uid)
    if pend:
        # Награда уже выдана раньше (мягкий режим) — это её подтверждение, пришедшее с задержкой.
        ts, kind = pend.pop(0)
        if not pend:
            _ADS_PENDING.pop(uid, None)
        _ADS_STATS['late'] += 1
        _ADS_STATS['confirmed'] += 1
        _ads_record_delay(now_ms - ts)
        return web.Response(text='ok')
    try:
        async with aiohttp.ClientSession() as session:
            for _ in range(5):
                async with session.get(url, headers={"X-Firebase-ETag": "true"}) as r:
                    etag = r.headers.get("ETag")
                    cur = await r.json()
                ts = [t for t in (cur if isinstance(cur, list) else []) if isinstance(t, (int, float)) and now_ms - t < ADS_CREDIT_TTL_MS]
                ts = (ts + [now_ms])[-ADS_CREDIT_CAP:]
                async with session.put(url, json=ts, headers={"If-Match": etag} if etag else {}) as w:
                    if w.status == 412:
                        continue
                    break
    except Exception as e:
        print(f"[adsgram_reward] {uid}: {e}")
        return web.Response(status=500, text='error')
    return web.Response(text='ok')


async def ad_credit_take(uid, wait_s=0):
    """Забирает один кредит просмотра (самый старый). Ждёт до wait_s секунд, если его ещё нет."""
    import aiohttp
    url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/ad_credits/{uid}.json{FB_AUTH}"
    deadline = time_module.time() + wait_s
    try:
        async with aiohttp.ClientSession() as session:
            while True:
                now_ms = int(time_module.time() * 1000)
                async with session.get(url, headers={"X-Firebase-ETag": "true"}) as r:
                    etag = r.headers.get("ETag")
                    cur = await r.json()
                ts = sorted(t for t in (cur if isinstance(cur, list) else []) if isinstance(t, (int, float)) and now_ms - t < ADS_CREDIT_TTL_MS)
                if ts:
                    async with session.put(url, json=ts[1:], headers={"If-Match": etag} if etag else {}) as w:
                        if w.status == 412:
                            continue
                    return True
                if time_module.time() >= deadline:
                    return False
                await asyncio.sleep(1)
    except Exception as e:
        print(f"[ad_credit_take] {uid}: {e}")
        return False


async def _ad_mark_unconfirmed(uid, kind):
    import aiohttp
    _ADS_STATS['unconfirmed'] += 1
    try:
        async with aiohttp.ClientSession() as session:
            await session.patch(f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/ad_unconfirmed/{uid}.json{FB_AUTH}",
                                json={kind: {".sv": {"increment": 1}}, 'n': {".sv": {"increment": 1}},
                                      'last': int(time_module.time() * 1000)})
    except Exception as e:
        print(f"[_ad_mark_unconfirmed] {uid}: {e}")


async def _ad_soft_check(uid, kind, claim_ms=None):
    claim_ms = claim_ms or int(time_module.time() * 1000)
    if await ad_credit_take(uid, wait_s=ADS_SOFT_WAIT_S):
        _ADS_STATS['confirmed'] += 1
        _ads_record_delay(0)   # подтверждение уже было (пришло раньше заявки или в первые секунды)
    else:
        _ADS_PENDING.setdefault(uid, []).append((claim_ms, kind))
    _ads_expire_pending(int(time_module.time() * 1000))


async def ad_view_allowed(uid, kind):
    """Награда за рекламу: True — выдавать. Мягкий режим — всегда True, проверка фоном для статистики."""
    if not _ADS_STATS['since']:
        _ADS_STATS['since'] = int(time_module.time() * 1000)
    _ADS_STATS['claims'] += 1
    if not await ads_strict_mode():
        _spawn_bg(_ad_soft_check(str(uid), kind))
        return True
    if await ad_credit_take(str(uid), wait_s=ADS_WAIT_S):
        _ADS_STATS['confirmed'] += 1
        return True
    await _ad_mark_unconfirmed(str(uid), kind)
    return False


def ad_not_confirmed_response():
    return web.json_response({'error': 'ad_not_confirmed', 'code': 'ad_not_confirmed'}, status=403, headers=CORS)


# 21.10.2026 (решение Саши): 30 минут вместо 10. Реклама даёт ~$0.0003 за показ, а +25 энергии = 75 рыб ≈ $0.004–0.006
# при выводе; лидеры (@deni2026) брали ~80 просмотров в сутки. Держать в синхроне с AD_ENERGY_COOLDOWN в index.html.
AD_ENERGY_COOLDOWN_MS = 30 * 60 * 1000


async def refill_energy_ad(request):
    """
    +25 энергии за просмотр рекламы (+50 для Premium), не чаще раза в 10 минут. Раньше
    здесь были две дыры того же класса, что уже нашли и починили в лотерее/дневном бонусе:
    1) Кулдаун проверялся один раз по снимку sv из начала запроса — двойной тап мог дать
       +25 дважды за 10 минут.
    2) Запись энергии — абсолютным значением без ETag. Если в этот момент шёл обычный
       /actions (который тоже пишет energy, теперь с ETag-retry), одна из двух записей
       побеждала целиком, стирая начисление за рекламу или обычный расход энергии.
    Теперь — тот же паттерн: ETag-retry, кулдаун и реген пересчитываются на СВЕЖИХ данных
    при каждой попытке.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user_id = json.loads(verified.get('user', '{}')).get('id')
    except Exception:
        real_user_id = None
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    if await user_is_banned(real_user_id):
        return banned_response()

    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    saves_url = f"{base}/saves/{pid}.json{FB_AUTH}"
    now_ms = int(time.time() * 1000)
    is_prem = await is_premium(real_user_id)
    base_max_energy = 150 if is_prem else 100
    ad_bonus = 50 if is_prem else 25
    if not await ad_view_allowed(real_user_id, 'energy'):
        return ad_not_confirmed_response()

    final_energy = None
    try:
        async with aiohttp.ClientSession() as session:
            # Кулдаун 10 минут — по закрытому узлу ad_cooldown/{pid}/energy (с 08.10.2026). Раньше только
            # по saves/{pid}/lastAdEnergyRefill, которое игрок может обнулить сам — и получать +25 энергии
            # без ограничений. Узел ставится через ETag ДО начисления: двойной тап не даст два раза.
            cd_url = f"{base}/ad_cooldown/{pid}/energy.json{FB_AUTH}"
            for cd_attempt in range(6):
                async with session.get(cd_url, headers={"X-Firebase-ETag": "true"}) as r:
                    cd_etag = r.headers.get("ETag")
                    cd_last = await r.json()
                cd_last = cd_last if isinstance(cd_last, (int, float)) else 0
                if now_ms - cd_last < AD_ENERGY_COOLDOWN_MS:
                    return web.json_response({'error': 'cooldown', 'retry_after_ms': AD_ENERGY_COOLDOWN_MS - (now_ms - cd_last)}, status=429, headers=CORS)
                async with session.put(cd_url, json=now_ms, headers={"If-Match": cd_etag} if cd_etag else {}) as w:
                    if w.status == 412:
                        continue
                    if w.status not in (200, 204):
                        raise RuntimeError(f"ad_cooldown PUT {w.status}")
                    break
            else:
                return web.json_response({'error': 'internal: too many conflicts'}, status=500, headers=CORS)
            for attempt in range(6):
                async with session.get(saves_url, headers={"X-Firebase-ETag": "true"}) as resp:
                    etag = resp.headers.get("ETag")
                    sv = await resp.json()
                sv = sv or {}
                max_energy = base_max_energy + (await clan_bonus_ctx(session, base, pid, sv, now_ms))['bonuses']['maxEnergy']

                # lastAdEnergyRefill в saves — теперь только для показа таймера в игре (кулдаун — выше).

                last_energy_update = sv.get('lastEnergyUpdate') or now_ms
                prev_energy = float(sv.get('energy', max_energy) if sv.get('energy') is not None else max_energy)
                regen_sec = max(0, (now_ms - last_energy_update) / 1000)
                current_energy = energy_now(prev_energy, regen_sec, max_energy)
                final_energy = round(max(current_energy, min(max_energy, current_energy + ad_bonus)) * 100) / 100

                headers = {"If-Match": etag} if etag else {}
                merged = dict(sv)
                merged.update({
                    "energy": final_energy,
                    "lastEnergyUpdate": now_ms,
                    "lastAdEnergyRefill": now_ms
                })
                async with session.put(saves_url, json=merged, headers=headers) as put_resp:
                    if put_resp.status == 412:
                        continue  # кто-то записал раньше нас (обычный /actions или другой тап) — перечитываем
                    if put_resp.status not in (200, 204):
                        raise RuntimeError(f"refill_energy_ad PUT failed: {put_resp.status} {await put_resp.text()}")
                    break
            else:
                return web.json_response({'error': 'internal: too many conflicts'}, status=500, headers=CORS)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    return web.json_response({'ok': True, 'energy': final_energy}, headers=CORS)


async def weather_check(request):
    """
    Единственное место, которое решает, что делать с истёкшей погодой — раньше это
    делал ЛЮБОЙ клиент, у которого истекло по ЕГО собственным (потенциально неверным)
    часам: сравнение шло с локальным Date.now(), а не с временем сервера. Если часы
    устройства спешили, погода могла смениться намного раньше положенных 30 минут без
    какой-либо оплаты — сам выбор всё равно оставался случайным (эксплойта не было),
    но источник истины был ненадёжным. Теперь клиент просто спрашивает сюда, сервер
    сравнивает endsAt с СВОИМ временем и либо отдаёт текущую погоду как есть, либо
    генерирует новую (с ETag-защитой на случай двух одновременных запросов).
    Не требует init_data — погода общая для всех, не привязана к конкретному игроку.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time_module.time() * 1000)
    weather_url = f"{base}/weather.json{FB_AUTH}"
    try:
        async with aiohttp.ClientSession() as session:
            for attempt in range(6):
                async with session.get(weather_url, headers={"X-Firebase-ETag": "true"}) as resp:
                    etag = resp.headers.get("ETag")
                    w = await resp.json()
                if w and isinstance(w, dict) and w.get('endsAt', 0) > now_ms:
                    return web.json_response({'ok': True, 'id': w.get('id', 'sunny'), 'endsAt': w.get('endsAt'),
                                              'lockedUntil': w.get('lockedUntil') or 0}, headers=CORS)
                new_id = pick_random_weather()
                new_ends_at = now_ms + WEATHER_DURATION_MS
                headers = {"If-Match": etag} if etag else {}
                async with session.put(weather_url, json={'id': new_id, 'endsAt': new_ends_at}, headers=headers) as put_resp:
                    if put_resp.status == 412:
                        continue  # кто-то другой уже сгенерировал новую погоду параллельно — перечитываем и берём её
                    if put_resp.status not in (200, 204):
                        return web.json_response({'error': f'weather PUT failed: {put_resp.status}'}, status=500, headers=CORS)
                return web.json_response({'ok': True, 'id': new_id, 'endsAt': new_ends_at}, headers=CORS)
            else:
                return web.json_response({'error': 'internal: too many conflicts'}, status=500, headers=CORS)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)


async def lottery_spin(request):
    """
    Бесплатные крутки лотереи (за рекламу — раз в час, или Premium — раз в день).
    Платная крутка за Stars обрабатывается отдельно, прямо в successful_payment.
    Сервер сам решает приз (pick_lottery_prize) — клиент только просит крутнуть
    и получает готовый результат, никакой рулетки на клиенте.

    ВСЯ логика — проверка кулдауна, начисление приза и обновление метки времени —
    теперь ОДНА атомарная запись с ETag-блокировкой (см. цикл ниже), а не три
    отдельных похода в Firebase, как раньше. Было две реальные дыры:
    1) Кулдаун проверялся без блокировки — два быстрых запроса подряд (двойной тап,
       повтор сети) оба читали одну и ту же старую метку времени, оба проходили
       проверку и оба получали приз — двойная прокрутка в обход "раз в час"/"раз в день".
    2) Начисление монет-приза писалось тем же незащищённым способом, что и прочие
       поля баланса — выигрыш мог тихо потеряться при гонке с обычным /actions,
       ровно как терялись квест/доставка у других игроков.
    Теперь при КАЖДОЙ попытке retry кулдаун проверяется заново на свежих данных —
    если конкурентная прокрутка уже прошла между попытками, повтор это увидит и
    честно отклонит дубль, а не тихо позволит оба.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
        real_user_id = real_user.get('id')
    except Exception:
        real_user = {}
        real_user_id = None
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    if await user_is_banned(real_user_id):
        return banned_response()
    username = real_user.get('username') or real_user.get('first_name') or 'Игрок'

    via = data.get('via')
    if via not in ('ad', 'premium', 'clan'):
        return web.json_response({'error': 'invalid via'}, status=400, headers=CORS)

    if via == 'premium' and not await is_premium(real_user_id):
        return web.json_response({'error': 'not premium'}, status=403, headers=CORS)
    if via == 'ad' and not await ad_view_allowed(real_user_id, 'lottery'):
        return ad_not_confirmed_response()

    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"
    now_ms = int(time.time() * 1000)
    today = time.strftime('%Y-%m-%d', time.gmtime((now_ms + 3 * 3600000) / 1000))  # МСК, не UTC —
    # иначе "новый день" для бесплатной Premium-крутки наступал в 03:00 МСК вместо полуночи,
    # тот же класс несостыковки, что чинили для ежедневного бонуса.
    saves_url = f"{base}/saves/{pid}.json{FB_AUTH}"

    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/jackpot/amount.json{FB_AUTH}") as resp:
                jackpot = await resp.json()
    except Exception:
        jackpot = 50
    jackpot = jackpot if (jackpot and 50 <= jackpot <= 1000) else 50

    prize = None
    grow_jackpot = (via == 'premium')

    # Клановая крутка (бонус уровня клана, см. clan_level_bonuses): занимаем использование
    # заранее и атомарно (clan_claims/{pid}/spin), а если сама крутка не записалась —
    # возвращаем. Джекпот она не растит, а выиграть может только от
    # AD_JACKPOT_WIN_THRESHOLD — так же, как крутка за рекламу.
    clan_spin_period = None
    spin_committed = False
    if via == 'clan':
        ru = str(real_user.get('language_code') or 'ru').startswith('ru')
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(saves_url) as resp:
                    csv = await resp.json() or {}
                ctx = await clan_bonus_ctx(session, base, pid, csv, now_ms)
                period, limit = _clan_claim_period('spin', ctx['bonuses'])
                if not ctx['member'] or not ctx['eligible'] or limit <= 0:
                    return web.json_response({'error': 'клановая крутка недоступна' if ru else 'clan spin unavailable',
                                              'code': ctx['reason']}, status=403, headers=CORS)
                ok, wait = await clan_claim_reserve(session, base, pid, 'spin', period, limit, now_ms)
                if not ok:
                    return web.json_response({'error': 'cooldown', 'retry_after_ms': wait}, status=429, headers=CORS)
                clan_spin_period = period
        except Exception as e:
            return web.json_response({'error': str(e)}, status=500, headers=CORS)

    try:
        async with aiohttp.ClientSession() as session:
            for attempt in range(6):
                async with session.get(saves_url, headers={"X-Firebase-ETag": "true"}) as resp:
                    etag = resp.headers.get("ETag")
                    sv = await resp.json()
                sv = sv or {}

                if via == 'ad':
                    last = sv.get('lastAdLotterySpin') or 0
                    if now_ms - last < 3600000:
                        return web.json_response({'error': 'cooldown', 'retry_after_ms': 3600000 - (now_ms - last)}, status=429, headers=CORS)
                elif via == 'premium':
                    if sv.get('premiumFreeSpinDate') == today:
                        return web.json_response({'error': 'already used today'}, status=429, headers=CORS)

                ulocs = sv.get('ulocs') or ['pond']
                mult = 1
                for loc_id in ulocs:
                    m = LOCATION_MULT.get(loc_id, 1)
                    if m > mult:
                        mult = m

                if prize is None:
                    # Реклама тоже может выиграть джекпот, но только от AD_JACKPOT_WIN_THRESHOLD
                    # (150⭐, см. докстринг pick_lottery_prize) — выше, чем для платных/Premium-
                    # круток (JACKPOT_WIN_THRESHOLD, 125⭐). grow_jackpot ниже (via=='premium')
                    # рекламу не включает — она джекпот не растит, только пользуется уже
                    # накопленным.
                    ad_can_win_jackpot = jackpot >= AD_JACKPOT_WIN_THRESHOLD
                    # NFT-призы — только с платных (⭐) круток; клановая (31.12, решение Саши) —
                    # тоже бесплатная, была забыта при исключении рекламы/Premium 24.11.
                    prize = await roll_lottery_prize(session, base, mult, jackpot,
                                                     include_jackpot=(via == 'premium' or ad_can_win_jackpot),
                                                     allow_nft=(via not in ('ad', 'premium', 'clan')))  # решаем приз один раз, не перевыбираем на retry

                merged = dict(sv)
                max_energy = (await lottery_max_energy(session, base, pid, sv, now_ms, real_user_id)
                              if any(p.get('kind') == 'energy' for p in lottery_prize_list(prize)) else 100)
                # Все виды призов (и второй приз бесплатной крутки) — lottery_apply_prizes; 'jackpot' начисляется
                # отдельно ниже (глобальный путь jackpot/amount, не per-player).
                stats = lottery_apply_prizes(merged, prize, now_ms, max_energy)
                spins_key = f"{via}Spins"
                stats[spins_key] = (stats.get(spins_key) or 0) + 1
                merged['lotteryStats'] = stats

                if via == 'ad':
                    merged['lastAdLotterySpin'] = now_ms
                elif via == 'premium':
                    merged['premiumFreeSpinDate'] = today

                headers = {"If-Match": etag} if etag else {}
                async with session.put(saves_url, json=merged, headers=headers) as put_resp:
                    if put_resp.status == 412:
                        continue  # конкурентная прокрутка успела записать раньше — перечитываем и проверяем кулдаун заново
                    if put_resp.status not in (200, 204):
                        raise RuntimeError(f"lottery saves PUT failed: {put_resp.status} {await put_resp.text()}")
                    spin_committed = True
                    break
            else:
                raise RuntimeError('internal: too many conflicts')  # → except ниже (там же возврат клановой крутки)

            # Значок "Азартный" — та же логика, что в apply_lottery_prize.
            try:
                if _any_lap_crossed(_lottery_total_spins(sv.get('lotteryStats')),
                                     _lottery_total_spins(stats), BADGE_DEFS['gambler']['thresholds']):
                    await update_badge_laps(pid, 'gambler', _lottery_total_spins(stats), now_ms)
            except Exception as e:
                print(f"[badges] gambler {pid}: {e}")
            # Значок "Сапожник" — по числу "👢 Дырявый сапог" (lotteryStats.wins.boot).
            try:
                if _any_lap_crossed(_lottery_boot_count(sv.get('lotteryStats')),
                                     _lottery_boot_count(stats), BADGE_DEFS['boot']['thresholds']):
                    await update_badge_laps(pid, 'boot', _lottery_boot_count(stats), now_ms)
            except Exception as e:
                print(f"[badges] boot {pid}: {e}")

            # Тот же фикс, что и в apply_lottery_prize (платная крутка): приз "рыба" меняет
            # caught в saves, но live-счёт клановых турниров читает leaderboard.caught, который
            # без этого обновляется только на следующем /actions при обычной ловле.
            fish_won = sum(p['amount'] for p in lottery_prize_list(prize) if p.get('kind') == 'fish')
            if fish_won:
                try:
                    await session.patch(f"{base}/leaderboard/{pid}.json{FB_AUTH}", json={'caught': merged.get('caught', 0)})
                except Exception:
                    pass
                await _bf_track_catch(session, base, pid)
                _spawn_bg(bump_fish_stats(pid, {f"{sv.get('loc') if sv.get('loc') in FISH_BY_LOC else 'pond'}/c": fish_won}))

            # Диагностический лог — та же цель, что и action_logs в process_actions:
            # чтобы честные выигрыши лотереи не путались с подозрительными "скачками"
            # при последующем аудите (раньше /lottery_spin вообще не попадал в этот лог,
            # и любой реальный приз выглядел как необъяснимое расхождение — см. разбор
            # @griinn80, где +600/+300/+1000 оказались честными призами лотереи).
            # Обёрнуто в отдельный try — сбой записи лога не должен ломать сам розыгрыш.
            try:
                coins_before_log = round(float(sv.get('coins', 0) or 0) * 100) / 100
                coins_after_log = round(float(merged.get('coins', sv.get('coins', 0)) or 0) * 100) / 100
                await session.post(f"{base}/action_logs/{pid}.json{FB_AUTH}", json={
                    "ts": now_ms,
                    "coins_before": coins_before_log,
                    "coins_after": coins_after_log,
                    "n_actions": 1,
                    "src": f"lottery_{via}",
                    "prize": '+'.join(p.get('kind') or '?' for p in lottery_prize_list(prize))
                })
            except Exception:
                pass

            # Джекпот — отдельный глобальный путь, свой маленький retry на случай
            # одновременного роста/сброса от нескольких игроков разом.
            jackpot_url = f"{base}/jackpot/amount.json{FB_AUTH}"
            jp_won = lottery_jackpot_of(prize)
            if jp_won:
                # пул уже сброшен в claim_jackpot_prize
                await broadcast_jackpot_win(username, jp_won['amount'], _uid_of(None, pid))
                try:
                    await award_badge(pid, 'jackpot', 1, now_ms)
                except Exception as e:
                    print(f"[badges] jackpot {pid}: {e}")
            elif grow_jackpot:
                for j_attempt in range(6):
                    async with session.get(jackpot_url, headers={"X-Firebase-ETag": "true"}) as jresp:
                        jetag = jresp.headers.get("ETag")
                        j = await jresp.json()
                    j = j if (j and 50 <= j <= 1000) else 50
                    jheaders = {"If-Match": jetag} if jetag else {}
                    async with session.put(jackpot_url, json=round((j + 0.5) * 10) / 10, headers=jheaders) as jput:
                        if jput.status == 412:
                            continue
                        break
            if lottery_nft_of(prize):
                await handle_lottery_nft_win(pid, username, _uid_of(None, pid), now_ms)
    except Exception as e:
        if clan_spin_period and not spin_committed:
            async with aiohttp.ClientSession() as rel_session:
                await clan_claim_release(rel_session, base, pid, 'spin', clan_spin_period)
        if prize and lottery_jackpot_of(prize) and not spin_committed and ADMIN_ID:
            # Пул уже забран (claim_jackpot_prize), а запись в сохранение не прошла — не теряем молча.
            try:
                await bot.send_message(ADMIN_ID, f"🚨 Джекпот {lottery_jackpot_of(prize).get('amount')}⭐ выпал ID {real_user_id} ({via}), "
                                                 f"но запись не прошла: {e}\nПул уже сброшен — выплати звёзды вручную.")
            except Exception as e2:
                print(f"[lottery_spin] jackpot alert failed: {e2}")
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    return web.json_response({'ok': True, 'prize': prize}, headers=CORS)


async def resolve_escrow_ops(session, base, pid, escrow_ops, now_ms, legacy_a=0.0, legacy_b=0.0):
    """
    Разрешает операции с эскроу доставки (add/collect) через ОТДЕЛЬНЫЙ путь в Firebase
    (escrow/{pid}, а не saves/{pid}) с оптимистичной блокировкой по ETag.

    Зачем отдельно от основного sv: доставка держит деньги в подвешенном состоянии
    ЧАСАМИ (1-2+ часа таймер), и всё это время любой другой параллельный /actions-запрос
    того же игрока (авто-доход, тап, другая продажа — что угодно) читает старую версию
    ВСЕГО sv-объекта целиком и, записывая свой результат, тихо перезаписывает уже
    добавленные в эскроу деньги. Реальный подтверждённый случай — доставка на 1500.2
    монет, стёртая ещё до того, как игрок успел её забрать.

    Механизм: читаем escrow/{pid} с ETag, ПРИМЕНЯЕМ операции этого запроса к СВЕЖЕМУ
    значению (а не к тому, что было в начале обработки — оно могло успеть устареть за
    время долгого таймера), пишем обратно с If-Match. Если кто-то успел записать
    между чтением и записью — Firebase вернёт 412, читаем заново и повторяем. Так
    гонка не пропадает молча, а честно разрешается в правильном порядке.

    Если escrow/{pid} ещё не существует (первый вызов после деплоя этого фикса) —
    разово мигрируем старые значения из sv.deliveryEscrow/deliveryEscrow2, чтобы никто
    не потерял уже накопленные в старом месте деньги при переходе на новую схему.

    aSince/bSince — метка "с какого момента в этом слоте лежат неполученные деньги".
    Ставится при переходе слота из 0 в положительное значение, сбрасывается при collect.
    Нужна ТОЛЬКО для sweep_stale_escrow (см. ниже) — самостоятельно на распределение
    денег не влияет.

    Возвращает (credited, migrated) — начисленные монеты и флаг "миграция/запись
    подтверждённо прошла успешно" (вызывающий код должен обнулять старые sv-поля
    ТОЛЬКО если migrated=True, иначе можно стереть деньги, которые так и не
    переехали в новую схему из-за сетевой ошибки).
    """
    # ВАЖНО: не выходим рано только по признаку "нет операций в этом батче" — если у
    # игрока есть legacy-деньги (legacy_a/legacy_b), миграцию всё равно нужно выполнить
    # прямо сейчас, иначе вызывающий код обнулит старые поля БЕЗ переноса суммы.
    if not escrow_ops and legacy_a == 0 and legacy_b == 0:
        return 0.0, False

    url = f"{base}/escrow/{pid}.json{FB_AUTH}"
    credited = 0.0

    for attempt in range(6):
        try:
            async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
                etag = resp.headers.get("ETag")
                cur = await resp.json()
        except Exception:
            return credited, False  # Firebase недоступен — ничего не начисляем и не мигрируем,
            # старые sv-поля останутся нетронутыми, попробуем снова следующим запросом.

        if cur is None:
            a, b = legacy_a, legacy_b  # первая миграция со старой схемы хранения
            a_since = now_ms if a > 0 else 0
            b_since = now_ms if b > 0 else 0
        else:
            a = float((cur or {}).get('a', 0) or 0)
            b = float((cur or {}).get('b', 0) or 0)
            a_since = (cur or {}).get('aSince') or 0
            b_since = (cur or {}).get('bSince') or 0
            # Бэкфилл для записей, созданных ДО того, как это поле появилось в коде —
            # без этого у них a_since/b_since так и остаются 0 навсегда, и
            # sweep_stale_escrow никогда их не увидит (условие "a_since and ..." ложно
            # при a_since=0). Подтверждённый случай: @firecathrine, 🪙144 висели без
            # даты создания. Ставим "с этого момента" — консервативно (не считаем уже
            # стухшим сразу), но зато с этого дня отсчёт наконец пойдёт.
            if a > 0 and not a_since:
                a_since = now_ms
            if b > 0 and not b_since:
                b_since = now_ms

        credited = 0.0
        for op, is_b, *rest in escrow_ops:
            if op == 'add':
                amount = rest[0]
                if is_b:
                    if b <= 0 and not b_since:
                        b_since = now_ms
                    b += amount
                else:
                    if a <= 0 and not a_since:
                        a_since = now_ms
                    a += amount
            elif op == 'collect':
                if is_b:
                    credited += b
                    b = 0.0
                    b_since = 0
                else:
                    credited += a
                    a = 0.0
                    a_since = 0

        headers = {"If-Match": etag} if etag else {}
        try:
            async with session.put(url, json={
                "a": round(a * 100) / 100, "b": round(b * 100) / 100,
                "aSince": a_since, "bSince": b_since
            }, headers=headers) as put_resp:
                if put_resp.status == 412:
                    continue  # кто-то записал раньше нас — перечитываем и повторяем
                return round(credited * 100) / 100, True
        except Exception:
            return 0.0, False  # не смогли записать — безопаснее ничего не начислить и не мигрировать

    return 0.0, False  # исчерпали попытки — крайне маловероятно, но не начисляем вслепую


ESCROW_SWEEP_MS = 3 * 3600 * 1000  # безопасный запас: максимальная физически возможная
# доставка — гружёный грузовик с убитым транспортом (durability<25% → ×2 времени), это
# 2400с×2=4800с ≈ 80 минут (см. TRANSPORTS/delivTime в index.html). Берём порог с более
# чем двукратным запасом, чтобы никогда не смахнуть ещё реально едущую доставку.


async def sweep_stale_escrow(session, base, pid, now_ms):
    """
    Подстраховка от "потерянной" доставки: если клиент по любой причине теряет свой
    локальный state.delivery/delivery2 (баг загрузки, гонка при старте сессии, сброс
    состояния) ДО того, как сработал таймер — он никогда сам не пришлёт collect_delivery,
    и деньги в escrow/{pid} остаются подвешены навсегда, невидимо для игрока (жалоба
    "доставка пропала" — реальный подтверждённый кейс, разбирали в чате). Раз в /sync
    (дёргается регулярно, пока игра открыта) проверяем: если деньги лежат в слоте дольше
    ESCROW_SWEEP_MS — сервер сам их зачисляет, не дожидаясь клиента. ETag-защищено так
    же, как обычный collect в resolve_escrow_ops.
    Возвращает (credited, swept_a, swept_b) — какие именно слоты были смахнуты, чтобы
    вызывающий код мог обнулить на клиенте ТОЛЬКО их локальный таймер, не трогая второй
    слот, если тот всё ещё честно в пути.
    """
    url = f"{base}/escrow/{pid}.json{FB_AUTH}"
    for attempt in range(6):
        try:
            async with session.get(url, headers={"X-Firebase-ETag": "true"}) as resp:
                etag = resp.headers.get("ETag")
                cur = await resp.json()
        except Exception:
            return 0.0, False, False
        if not cur:
            return 0.0, False, False
        a = float(cur.get('a', 0) or 0)
        b = float(cur.get('b', 0) or 0)
        a_since = cur.get('aSince') or 0
        b_since = cur.get('bSince') or 0
        credited = 0.0
        swept_a = swept_b = False
        # Записи БЕЗ aSince/bSince — это по определению эскроу, созданный ДО деплоя этого
        # поля (resolve_escrow_ops теперь всегда проставляет его на каждый 'add' с этого
        # дня), то есть заведомо старше ESCROW_SWEEP_MS — не ждём ещё 3 часа "с нуля",
        # сметаем сразу же. Подтверждённый случай: @firecathrine, 🪙144 без даты создания.
        if a > 0 and not a_since:
            credited += a
            a = 0.0
            swept_a = True
        elif a > 0 and a_since and (now_ms - a_since) > ESCROW_SWEEP_MS:
            credited += a
            a = 0.0
            a_since = 0
            swept_a = True
        if b > 0 and not b_since:
            credited += b
            b = 0.0
            swept_b = True
        elif b > 0 and b_since and (now_ms - b_since) > ESCROW_SWEEP_MS:
            credited += b
            b = 0.0
            b_since = 0
            swept_b = True
        if credited <= 0:
            return 0.0, False, False
        headers = {"If-Match": etag} if etag else {}
        try:
            async with session.put(url, json={
                "a": round(a * 100) / 100, "b": round(b * 100) / 100,
                "aSince": a_since, "bSince": b_since
            }, headers=headers) as put_resp:
                if put_resp.status == 412:
                    continue  # кто-то (обычный collect) успел записать между чтением и записью — перечитываем
                return round(credited * 100) / 100, swept_a, swept_b
        except Exception:
            return 0.0, False, False
    return 0.0, False, False


async def pay_rod2_referral_bonus(base, real_user_id):
    """Реферальная награда +1000 рефереру за друга с удочкой ур.2. С 08.10.2026 — только если друг
    ещё и поймал REFERRAL_ACTIVE_CATCHES рыб (пустые аккаунты сети @firoozi15 качали удочку ради
    бонуса). Вызывается из /actions: при прокачке удочки до ур.2 (если 500 рыб уже есть) и при
    достижении 500 рыб (если удочка ур.2 уже есть). Повторно не платит: флаг rod2_rewarded."""
    import aiohttp
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/referrals/used/{real_user_id}.json{FB_AUTH}") as r1:
                referrer_id = await r1.json()
            if referrer_id and await user_is_banned(referrer_id):
                referrer_id = None  # 08.11: забаненному рефереру бонусы не начисляем — его доля пропадает
            if referrer_id:
                # ETag-защита на флаге "уже награждён" — тот же принцип, что и
                # everywhere else: два одновременных апгрейда до ур.2 (например,
                # повтор сети) не должны дать двойную награду рефереру.
                flag_url = f"{base}/referrals/rod2_rewarded/{real_user_id}.json{FB_AUTH}"
                already_rewarded = False
                for flag_attempt in range(6):
                    async with session.get(flag_url, headers={"X-Firebase-ETag": "true"}) as r2:
                        fetag = r2.headers.get("ETag")
                        already = await r2.json()
                    if already:
                        already_rewarded = True
                        break
                    fheaders = {"If-Match": fetag} if fetag else {}
                    async with session.put(flag_url, json=True, headers=fheaders) as fput:
                        if fput.status == 412:
                            continue
                        break
                if not already_rewarded:
                    # Начисление рефереру — узкий путь по coins+totalEarned с ETag+retry,
                    # тем же способом, что и в deduct_coin_balance: если реферер
                    # сам активно играет в этот момент, его собственный /actions
                    # не должен затереть этот бонус более старой копией баланса.
                    # ВАЖНО: пишем и coins, и totalEarned (не только coins, как было
                    # раньше) — иначе этот доход не учитывается в лидерборде/турнирах
                    # недели, которые считаются именно по totalEarned. Игроки, зарабатывающие
                    # в основном рефералами, не попадали в рейтинг турнира несмотря на
                    # реально растущий баланс.
                    ref_save_url = f"{base}/saves/tg_{referrer_id}.json{FB_AUTH}"
                    new_ref_total_earned = None
                    for coin_attempt in range(6):
                        async with session.get(ref_save_url, headers={"X-Firebase-ETag": "true"}) as r3:
                            cetag = r3.headers.get("ETag")
                            ref_sv = await r3.json()
                        ref_sv = ref_sv or {}
                        ref_merged = dict(ref_sv)
                        ref_merged['coins'] = round((float(ref_sv.get('coins', 0) or 0) + 1000) * 100) / 100
                        new_ref_total_earned = round((float(ref_sv.get('totalEarned', 0) or 0) + 1000) * 100) / 100
                        ref_merged['totalEarned'] = new_ref_total_earned
                        cheaders = {"If-Match": cetag} if cetag else {}
                        async with session.put(ref_save_url, json=ref_merged, headers=cheaders) as cput:
                            if cput.status == 412:
                                continue
                            break
                    # Обновляем лидерборд рефереру тем же totalEarned — иначе бонус
                    # попадёт в saves, но не отразится в рейтинге до следующего личного
                    # /actions-запроса реферера (который может случиться нескоро, если
                    # он сам не ловит и не продаёт рыбу).
                    if new_ref_total_earned is not None:
                        await tournament_baseline_ensure(session, base, f"tg_{referrer_id}", float(ref_sv.get('totalEarned', 0) or 0))
                        try:
                            await session.patch(f"{base}/leaderboard/tg_{referrer_id}.json{FB_AUTH}", json={
                                "totalEarned": round(new_ref_total_earned),
                                "coins": round(float(ref_merged.get('coins', 0) or 0)),
                                "userId": int(referrer_id)
                            })
                        except Exception:
                            pass
                    try:
                        async with session.get(f"{base}/leaderboard/tg_{real_user_id}.json{FB_AUTH}") as r4:
                            ref_lb = await r4.json()
                        ref_label = f"@{ref_lb.get('username')}" if ref_lb and ref_lb.get('username') else f"ID:{real_user_id}"
                    except Exception:
                        ref_label = f"ID:{real_user_id}"
                    try:
                        await bot.send_message(int(referrer_id), f"🎁 Реферальный бонус: +🪙1000! Твой реферал {ref_label} прокачал удочку до ур.2")
                    except Exception:
                        pass
    except Exception as e:
        print(f"[pay_rod2_referral_bonus] {real_user_id}: {e}")
        try:
            if ADMIN_ID:
                await bot.send_message(ADMIN_ID, f"🚨 Реф. бонус +1000 за удочку ур.2 не начислен (возможно, частично)\n"
                                                 f"👤 Реферал ID: {real_user_id}\n⚠️ {e}\nПроверь /playerinfo реферера.")
        except Exception as e2:
            print(f"[pay_rod2_referral_bonus] alert failed: {e2}")


async def process_actions(request):
    """
    Принимает список конкретных действий (улов/продажа/покупка апгрейда) и считает
    их точную стоимость на сервере, используя реальный сохранённый уровень апгрейдов
    и реальную серверную цену рынка — а не оценку "могло ли быть".
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        tg_user = json.loads(verified.get('user', '{}'))
        real_user_id = tg_user.get('id')
    except Exception:
        tg_user = {}
        real_user_id = None
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    if await user_is_banned(real_user_id):
        return banned_response()

    actions = data.get('actions')
    if not isinstance(actions, list) or len(actions) > 500:
        return web.json_response({'error': 'invalid actions'}, status=400, headers=CORS)
    _ONLINE_SEEN[f"tg_{real_user_id}"] = int(time_module.time() * 1000)  # для online_count

    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"

    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves/{pid}.json{FB_AUTH}", headers={"X-Firebase-ETag": "true"}) as resp:
                sv_etag = resp.headers.get("ETag")
                sv = await resp.json()
        # Нетронутая копия для первой попытки записи ниже: если за время обработки сейв
        # никто не менял, повторно его не скачиваем (If-Match с этим ETag всё равно
        # отклонит запись, если изменения были, — тогда перечитаем). Чтения saves/{pid}
        # были основным трафиком Firebase (/traffic, 07.10).
        import copy as _copy
        sv_initial = _copy.deepcopy(sv)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    sv = sv or {}
    coins = float(sv.get('coins', 0) or 0)
    caught = int(sv.get('caught', 0) or 0)
    caught_before_request = caught  # для _bf_track_catch ниже — нужно знать, реально ли улов вырос именно в этом запросе
    total_earned = float(sv.get('totalEarned', 0) or 0)
    total_earned_before_request = total_earned  # для проверки значков Рыбак/Богач по порогу
    badge_counter_deltas = {}  # приращения badge_stats за этот запрос (Осетрина/Сапожник/Вкладчик/Логист/Трудяга)
    spent_accum = 0.0  # сумма реальных трат за этот запрос — см. /sync и защиту earned_delta ниже
    upg_levels = sv.get('upgLevels') or {}
    if not isinstance(upg_levels, dict):
        upg_levels = {}
    orig_upg_levels = {loc_k: dict(lv) for loc_k, lv in upg_levels.items() if isinstance(lv, dict)}  # копия ДО
    # изменений этим запросом — нужна ниже, чтобы на retry сливать апгрейды через "бери
    # максимум", а не перезаписывать целиком (см. подтверждённый случай потери уровня
    # удочки у @Alexander5551 — деньги списались и остались, а сам уровень апгрейда
    # откатился, потому что upgLevels писался абсолютным значением без учёта параллельных
    # запросов, в отличие от coins/energy, которые уже были защищены).
    ulocs = sv.get('ulocs') or ['pond']
    # unlockedFish (ufish) — какие виды рыб открыты в каждой локации — исторически считался и
    # хранился ТОЛЬКО клиентом (сервер не проверял), синкался в Firebase с debounce 2с и при
    # загрузке сравнивался по lastSeen; так как клиент пишет свой lastSeen локально на КАЖДОЕ
    # сохранение (почти всегда "новее" Firebase, где lastSeen обновляет только сервер), ручная
    # правка в Firebase (/unlockfish) сама по себе не долетала до устройства игрока — локальная
    # копия просто побеждала в сравнении и Firebase не подставлялся вовсе (@eltonic/Гиппо, 18.12).
    # Отдаём ufish в каждом ответе /actions — игра сверяет его как ulocs (syncUnlockedLocs), минуя
    # этот race целиком.
    ufish = sv.get('ufish') or {}
    # boosts (активные бустеры — холодильник/заморозка/удачная рыбалка/турбо/аренда грузовика) —
    # та же уязвимость, что и ufish выше, только тут деньги реальные (большинство куплено за ⭐).
    # Отдаём как есть, клиент сам берёт максимум по каждому таймеру (syncBoosts) — никогда не
    # откатывает уже купленный буст назад, какая бы копия ни оказалась "новее".
    boosts = sv.get('boosts') or {}
    is_prem = await is_premium(real_user_id)
    try:
        async with aiohttp.ClientSession() as session:
            clan_ctx = await clan_bonus_ctx(session, base, pid, sv)
    except Exception:
        clan_ctx = await clan_bonus_ctx(None, base, pid, {})
    clan_bonus = clan_ctx['bonuses']
    max_energy = (150 if is_prem else 100) + clan_bonus['maxEnergy']
    clan_fish_xp = 0.0  # опыт клану за улов в этом запросе — см. clan_add_xp после записи сейва

    # Энергия — регенерируем по реальному прошедшему времени, а не верим клиенту.
    now_ms = int(time.time() * 1000)
    last_energy_update = sv.get('lastEnergyUpdate') or now_ms
    prev_energy = float(sv.get('energy', max_energy) if sv.get('energy') is not None else max_energy)
    regen_sec = max(0, (now_ms - last_energy_update) / 1000)
    energy = energy_now(prev_energy, regen_sec, max_energy)
    energy_after_regen_at_start = energy  # для дельты ниже — чистый расход энергии за
    # действия ЭТОГО запроса, отдельно от регенерации по времени (её пересчитываем заново
    # на каждой попытке записи против СВЕЖЕГО lastEnergyUpdate — иначе гонка с
    # /refill_energy_ad и покупкой energyFull за Stars, которые тоже пишут energy
    # независимо: без этого разделения покупка/реклама могли перезаписываться обратно).

    # Непроданный улов — нельзя продать больше рыбы, чем реально было поймано и ещё не продано.
    unsold = float(sv.get('unsoldCaught', 0) or 0)

    # Кухня (31.12/01.01): партии засолки/разделки/сушки/упаковки и готовый запас филе/сушёной
    # теперь ведёт сервер (см. KITCHEN_* выше). boosts читаем как есть (клиентское поле, тот же
    # уровень доверия, что и раньше — Холодильник/Морозильник нигде не давали денег напрямую).
    kitchen_salting = [dict(b) for b in (sv.get('kitchenSalting') or []) if isinstance(b, dict)]
    kitchen_cutting = [dict(b) for b in (sv.get('kitchenCutting') or []) if isinstance(b, dict)]
    kitchen_drying = [dict(b) for b in (sv.get('kitchenDrying') or []) if isinstance(b, dict)]
    kitchen_packing = [dict(b) for b in (sv.get('kitchenPacking') or []) if isinstance(b, dict)]
    dried_stock = [dict(b) for b in (sv.get('driedStock') or []) if isinstance(b, dict)]
    filet_stock = [dict(b) for b in (sv.get('filetStock') or []) if isinstance(b, dict)]
    freezer_on = float(boosts.get('freezer', 0) or 0) > now_ms
    fridge_on = float(boosts.get('fridge', 0) or 0) > now_ms
    kitchen_spoiled_count = 0

    def _kitchen_sweep_ready(batches):
        """Партия, готовая к следующему шагу (засолена/разделана), портится, если за
        KITCHEN_PACK_WAIT_MS после готовности не нажали "Сушить"/"Упаковать" — кроме как
        при активном Морозильнике (19.11, та же логика, что в index.html checkSalting/checkCutting)."""
        nonlocal kitchen_spoiled_count
        kept = []
        for b in batches:
            if not freezer_on and now_ms >= float(b.get('endsAt', 0) or 0) + KITCHEN_PACK_WAIT_MS:
                kitchen_spoiled_count += 1
            else:
                kept.append(b)
        return kept

    kitchen_salting = _kitchen_sweep_ready(kitchen_salting)
    kitchen_cutting = _kitchen_sweep_ready(kitchen_cutting)
    # Готовый запас (филе/сушёная) — свой срок годности, считается от момента готовности
    # партии, не от момента сбора (см. kitchen_collect ниже), истёкшее просто выбрасываем.
    dried_stock = [b for b in dried_stock if float(b.get('dieAt', 0) or 0) > now_ms]
    filet_stock = [b for b in filet_stock if float(b.get('dieAt', 0) or 0) > now_ms]
    salt_by_loc = dict(sv.get('saltByLoc') or {})
    knife_by_loc = dict(sv.get('knifeByLoc') or {})

    # Автодоход (Сеть/Лодка/Сонар) и автозакрытие созревших вкладов — раньше СЧИТАЛИСЬ
    # здесь же, один раз, от снимка sv, и добавлялись прямо в coins/total_earned до
    # вычисления coins_delta/total_earned_delta. Из-за этого coins_delta ЗАПОМИНАЛ
    # уже посчитанный автодоход/проценты как часть своей дельты, а дельта потом слепо
    # переигрывается на каждой попытке retry-цикла поверх СВЕЖЕГО баланса (см. ниже,
    # "ГЛАВНАЯ ЗАЩИТА ОТ ГОНКИ ЗАПИСИ БАЛАНСА"). Если два /actions от одного игрока
    # после долгого отсутствия шли почти одновременно, оба читали один и тот же
    # устаревший lastSeen/deposits, оба честно считали одинаковый большой автодоход/
    # проценты — и оба его засчитывали, то есть игрок получал двойную (а то и больше,
    # с учётом retry) выплату за один и тот же промежуток офлайна. Подтверждённый
    # случай: два подряд действия с одинаковым ts, суммарно давшие в разы больше, чем
    # видимые типы действий могут объяснить (comeback_bonus, у которого потолок 1000,
    # "принёс" +15,751).
    #
    # Фикс: здесь считаем ТОЛЬКО ставку автодохода (auto_per_sec) — она зависит от
    # локации/уровней апгрейдов, не от времени, гонки не боится. Само начисление
    # автодохода и закрытие вкладов пересчитываются заново на КАЖДОЙ попытке retry-
    # цикла от СВЕЖЕГО fresh_sv (тем же способом, каким там уже защищена energy) —
    # если конкурентный запрос успел раньше списать lastSeen/закрыть вклад, повторный
    # расчёт честно увидит уже нулевой прошедший срок / отсутствие вклада в списке и
    # не начислит второй раз.
    cur_loc = sv.get('loc') or 'pond'
    if cur_loc not in LOCATION_MULT:
        cur_loc = 'pond'
    cur_lv = upg_levels.get(cur_loc, {}) if isinstance(upg_levels.get(cur_loc), dict) else {}
    auto_per_sec = 0
    for upg_id, per_level in AUTO_PER_LEVEL.items():
        lvl = max(0, min(int(cur_lv.get(upg_id, 0) or 0), MAX_UPGRADE_LEVEL))
        auto_per_sec += per_level * lvl
    auto_per_sec = auto_per_sec * LOCATION_MULT.get(cur_loc, 1) * (PREMIUM_AUTO_MULT if is_prem else 1)
    auto_per_sec = auto_per_sec * (1 + clan_bonus['autoPct'] / 100)  # бонус уровня клана

    # Вклады — локальный список используется ниже действиями open_deposit/close_deposit
    # (это явные, разовые, id-based операции игрока за ЭТОТ запрос — не racy сами по
    # себе, поэтому остаются как раньше). Автозакрытие СОЗРЕВШИХ вкладов с начислением
    # процентов больше не делается здесь — см. retry-цикл ниже.
    deposits = sv.get('deposits') or []
    if not isinstance(deposits, list):
        deposits = []
    deposits_added = []       # новые вклады, открытые ЭТИМ запросом (action open_deposit)
    deposits_closed_ids = set()  # id вкладов, досрочно закрытых ЭТИМ запросом (action close_deposit)
    deposit_open_seq = 0

    prices_cache = None
    storm_weather_id = None  # для значка "Штормовой торговец" — узнаём лениво, только если в батче есть продажа
    rejected = 0
    legacy_prize_attempts = 0  # см. LEGACY_CLIENT_PRIZE_ACTIONS
    truck_tickets_used = 0     # см. use_truck_ticket
    delivery_tickets_used = 0  # см. use_delivery_ticket
    fish_caught_by_loc = {}   # улов этого запроса по локациям — для fish_stats (лимит видов при продаже)
    fish_stats = None         # fish_stats/{pid}, читается лениво при первой продаже
    fish_stats_loaded = False
    fish_stats_updates = {}
    species_cap_hits = []
    unsold_at_start = unsold
    ref_active_checked = False  # реферальный бонус за REFERRAL_ACTIVE_CATCHES рыб — проверка раз за запрос
    purchased_coins_delta = 0.0  # купленные за ⭐ монеты, забранные в этом запросе (claim_bonuses)
    purchased_stars_delta = 0
    response_truck = {}        # truckTickets / truckRentalUntil после записи — для клиента
    rejected_energy = 0  # сколько из rejected — просто "кончилась энергия" (не баг, не рассинхрон)
    rare_over = 0  # Осетрины сверх возможной доли за окно (см. RARE_FISH_MAX_SHARE)
    _rf_now = rare_fish_status(now_ms)
    _rf_window = _rf_now['startAt'] if _rf_now['startAt'] <= now_ms < _rf_now['endsAt'] + 5000 else None
    _rw = _RARE_WINDOW.get(pid)
    if _rf_window is not None and (not _rw or _rw.get('w') != _rf_window):
        _rw = {'w': _rf_window, 'c': 0, 'r': 0}
        _RARE_WINDOW[pid] = _rw
    claim_result = None
    # Старые аккаунты (до переименования полей в клиенте) хранят этот же список под именем
    # utrans/dur вместо unlockedTransports/durability — если новое поле отсутствует, но
    # старое есть, доверяем старому, иначе игрок с реально купленным транспортом здесь
    # виден как "только bike": сервер разрешал бы купить уже купленное (списав монеты
    # повторно) и урезал бы вместимость доставки до велосипеда. Подтверждённый случай:
    # ID (см. /playerinfo) с utrans:[bike,moped,car], но без unlockedTransports вообще.
    unlocked_transports = sv.get('unlockedTransports')
    if not unlocked_transports:
        unlocked_transports = sv.get('utrans') or ['bike']
    if not isinstance(unlocked_transports, list):
        unlocked_transports = ['bike']
    durability = sv.get('durability')
    if not durability:
        durability = sv.get('dur') or {'bike': 100, 'moped': 100, 'car': 100, 'truck': 100}
    if not isinstance(durability, dict):
        durability = {'bike': 100, 'moped': 100, 'car': 100, 'truck': 100}
    current_transport = sv.get('transport') or 'bike'
    transport_changed = False
    ulocs_changed = False
    escrow_ops = []  # ('add', via_driver, amount) | ('collect', via_driver) — эскроу теперь
    # разрешается ОТДЕЛЬНО, через собственный retry-цикл с ETag ниже. Здесь только собираем
    # список операций в порядке появления в actions — сама сумма читается заново из
    # актуального Firebase-состояния в момент разрешения, а не из локальной переменной,
    # которая могла успеть устареть за долгое время ожидания таймера доставки.
    # "Разовые" бонусы (дневной/квест/комбэк/промо) — только флаг "запрошен в этом батче"
    # здесь, сама проверка права и начисление — в retry-цикле ниже на СВЕЖИХ данных (см.
    # комментарий там же про защиту от двойного тапа, аналогично фиксу лотереи).
    pending_daily_bonus = False
    pending_quest_bonus = False
    pending_comeback_bonus = False

    for act in actions:
        if not isinstance(act, dict):
            rejected += 1
            continue
        a_type = act.get('type')

        if a_type in LEGACY_CLIENT_PRIZE_ACTIONS:
            # Старые «призы лотереи от клиента» — лотерею давно целиком решает сервер
            # (/lottery_spin, apply_lottery_prize), игра эти действия не шлёт. Раньше они
            # принимались без связи с реальной круткой: в одном запросе до 500 штук, то
            # есть монеты/рыба из воздуха (найдено 05.10.2026). Отклоняем и фиксируем.
            rejected += 1
            legacy_prize_attempts += 1
            continue

        if a_type == 'unlock_location':
            # Разблокировка локации — раньше клиент списывал стоимость только локально,
            # следующая синхронизация откатывала баланс обратно, а локация оставалась открыта.
            # Отдельная ветка ДО общей проверки "локация уже разлочена", потому что тут
            # разблокируемая локация как раз ЕЩЁ не в списке открытых.
            target_loc = act.get('loc')
            unlock_cost = LOCATION_UNLOCK_COST.get(target_loc)
            if unlock_cost is None or target_loc in ulocs:
                rejected += 1
                continue
            if coins < unlock_cost:
                rejected += 1
                continue
            coins -= unlock_cost
            spent_accum += unlock_cost
            ulocs.append(target_loc)
            ulocs_changed = True
            continue

        if a_type == 'switch_loc':
            # Текущая локация игрока — теперь ТОЛЬКО через этот action (сервер сам
            # помнит, где физически находится игрок), не прямой записью клиента в
            # saves/{pid}.loc. Раньше ремонт/соль-ножи (ниже) брали мультипликатор
            # цены просто из того, что ПРИСЛАНО в конкретном action'е (act.get('loc')) —
            # переключись клиентом на Пруд, почини/закупись по дешёвке, переключись
            # обратно. Транспорт общий на всех локациях, поэтому ремонт не может
            # законно стоить по-разному в зависимости от того, где стоишь в момент
            # нажатия (честно сознался сам игрок, 18.11).
            target_loc = act.get('loc')
            if target_loc in ulocs:
                cur_loc = target_loc
            continue

        loc = act.get('loc', 'pond')
        if loc not in LOCATION_MULT or loc not in ulocs:
            rejected += 1
            continue
        mult = LOCATION_MULT.get(loc, 1)

        if a_type == 'catch':
            has_unlimited_energy = real_user_id in UNLIMITED_ENERGY_USER_IDS
            if not has_unlimited_energy and energy < 1/3:
                rejected += 1
                rejected_energy += 1  # отдельно от rejected — чтобы клиент не пугал
                # игрока формулировкой "инвентарь устарел", когда причина просто в том,
                # что он тапал быстрее, чем успевала кончиться энергия (см. showNotif
                # в index.html — теперь показывает точную причину, если ВСЕ отклонения
                # в батче объясняются нехваткой энергии).
                continue
            if not has_unlimited_energy:
                energy -= 1/3
            if _rf_window is not None:
                _rw['c'] += 1
            lv = upg_levels.get(loc, {}) if isinstance(upg_levels.get(loc), dict) else {}
            rod_level = max(0, min(int(lv.get('rod', 0) or 0), len(ROD_TAP) - 1))
            earned = round(ROD_TAP[rod_level] * mult * 10) / 10
            coins += earned
            total_earned += earned
            caught += 1
            unsold += 1
            fish_caught_by_loc[loc] = fish_caught_by_loc.get(loc, 0) + 1
            clan_fish_xp += 1 / CLAN_FISH_PER_XP
            # Реферальная награда за живого игрока: +100 рефералу и +100 рефереру — когда
            # реферал поймал REFERRAL_ACTIVE_CATCHES рыб (раньше — за ПЕРВУЮ рыбу; 08.10.2026
            # подняли до 500: сеть @firoozi15 штамповала пустые аккаунты по 5–100 рыб ради
            # бонусов). Проверяем один раз за запрос и один раз за процесс на игрока, в окне
            # 500..1500 улова — лотерейный приз рыбой может перескочить ровно 500. Повторно не
            # выплачивается: флаг first_catch_rewarded (тот же, что при старом правиле).
            if (not ref_active_checked and REFERRAL_ACTIVE_CATCHES <= caught < REFERRAL_ACTIVE_CATCHES + 1000
                    and pid not in _REF_ACTIVE_CHECKED):
                ref_active_checked = True
                _REF_ACTIVE_CHECKED.add(pid)
                try:
                    async with aiohttp.ClientSession() as session:
                        async with session.get(f"{base}/referrals/used/{real_user_id}.json{FB_AUTH}") as r1:
                            referrer_id = await r1.json()
                        if referrer_id:
                            flag_url = f"{base}/referrals/first_catch_rewarded/{real_user_id}.json{FB_AUTH}"
                            already_rewarded = False
                            for flag_attempt in range(6):
                                async with session.get(flag_url, headers={"X-Firebase-ETag": "true"}) as r2:
                                    fetag = r2.headers.get("ETag")
                                    already = await r2.json()
                                if already:
                                    already_rewarded = True
                                    break
                                fheaders = {"If-Match": fetag} if fetag else {}
                                async with session.put(flag_url, json=True, headers=fheaders) as fput:
                                    if fput.status == 412:
                                        continue
                                    break
                            if not already_rewarded:
                                ref_banned = await user_is_banned(referrer_id)  # 08.11: забаненному рефереру бонусы не начисляем — его доля пропадает (сам друг свои +100 получает)
                                # Самому рефералу — прямо в текущий запрос, он же сейчас
                                # и есть real_user_id, отдельная запись не нужна.
                                coins += 100
                                total_earned += 100
                                # Рефереру — отдельным ETag-защищённым обновлением его saves,
                                # тем же способом, что и бонус за удочку ур.2.
                                ref_save_url = f"{base}/saves/tg_{referrer_id}.json{FB_AUTH}"
                                new_ref_total_earned = None
                                ref_merged = {}
                                for coin_attempt in range(0 if ref_banned else 6):
                                    async with session.get(ref_save_url, headers={"X-Firebase-ETag": "true"}) as r3:
                                        cetag = r3.headers.get("ETag")
                                        ref_sv = await r3.json()
                                    ref_sv = ref_sv or {}
                                    ref_merged = dict(ref_sv)
                                    ref_merged['coins'] = round((float(ref_sv.get('coins', 0) or 0) + 100) * 100) / 100
                                    new_ref_total_earned = round((float(ref_sv.get('totalEarned', 0) or 0) + 100) * 100) / 100
                                    ref_merged['totalEarned'] = new_ref_total_earned
                                    cheaders = {"If-Match": cetag} if cetag else {}
                                    async with session.put(ref_save_url, json=ref_merged, headers=cheaders) as cput:
                                        if cput.status == 412:
                                            continue
                                        break
                                if new_ref_total_earned is not None:
                                    await tournament_baseline_ensure(session, base, f"tg_{referrer_id}", float(ref_sv.get('totalEarned', 0) or 0))
                                    try:
                                        await session.patch(f"{base}/leaderboard/tg_{referrer_id}.json{FB_AUTH}", json={
                                            "totalEarned": round(new_ref_total_earned),
                                            "coins": round(float(ref_merged.get('coins', 0) or 0)),
                                            "userId": int(referrer_id)
                                        })
                                    except Exception:
                                        pass
                                try:
                                    async with session.get(f"{base}/leaderboard/tg_{real_user_id}.json{FB_AUTH}") as r4:
                                        ref_lb = await r4.json()
                                    ref_label = f"@{ref_lb.get('username')}" if ref_lb and ref_lb.get('username') else f"ID:{real_user_id}"
                                except Exception:
                                    ref_label = f"ID:{real_user_id}"
                                try:
                                    if not ref_banned:
                                        await bot.send_message(int(referrer_id), f"🎁 Реферальный бонус: +🪙100! Твой реферал {ref_label} поймал {REFERRAL_ACTIVE_CATCHES} рыб")
                                except Exception:
                                    pass
                                if not ref_banned:
                                    try:
                                        _fr_pid = f"tg_{referrer_id}"
                                        _fr_counts = await bump_badge_stats(_fr_pid, {'friendsActive': 1})
                                        await check_counter_badges(_fr_pid, _fr_counts, now_ms)
                                    except Exception as e:
                                        print(f"[badges] friends {referrer_id}: {e}")
                                try:
                                    await bot.send_message(int(real_user_id), f"🎁 Бонус за {REFERRAL_ACTIVE_CATCHES} пойманных рыб: +🪙100!" + ("" if ref_banned else " Столько же получил тот, кто тебя пригласил"))
                                except Exception:
                                    pass
                except Exception:
                    pass
                # Удочку ур.2 друг мог прокачать раньше 500 рыб — тогда бонус за неё рефереру сейчас.
                if any(isinstance(v, dict) and int(v.get('rod', 0) or 0) >= 2 for v in upg_levels.values()):
                    await pay_rod2_referral_bonus(base, real_user_id)

        elif a_type == 'sell':
            # Продажа через доставку (транспорт/водитель) — деньги теперь начисляются НЕ сразу,
            # а откладываются в "эскроу" до прибытия доставки (queueAction 'collect_delivery').
            # Так честнее по смыслу игры: рыба физически едет, деньги приходят вместе с ней.
            # Инвентарь (unsoldCaught) списывается сразу — рыба реально уехала со склада.
            name = str(act.get('name', ''))
            kind = act.get('kind', 'fresh')
            via_driver = bool(act.get('via') == 'driver')
            try:
                qty = int(act.get('qty', 0))
            except (TypeError, ValueError):
                qty = 0
            if name not in FISH_BY_LOC.get(loc, ()) or kind not in ('fresh', 'filet', 'dried') or qty < 1 or qty > 200:
                rejected += 1
                continue
            # Пачка филе/сушёной — это 10 рыб (для 'fresh' считаем поштучно).
            fish_needed = qty * (FISH_PER_PACK if kind in ('filet', 'dried') else 1)
            if kind == 'fresh':
                if fish_needed > unsold + 0.001:  # небольшой допуск на округление энергии/улова
                    rejected += 1
                    continue
                # Лимит вида: нельзя продать редкой рыбы больше, чем могло выпасть (см. FISH_MAX_SHARE).
                if not fish_stats_loaded:
                    fish_stats_loaded = True
                    fish_stats = await load_fish_stats(pid)
                if fish_stats is not None:
                    st_loc = fish_stats.setdefault(loc, {})
                    if not isinstance(st_loc, dict):
                        st_loc = fish_stats[loc] = {}
                    if 'base' not in st_loc:
                        st_loc['base'] = round(unsold_at_start)
                        fish_stats_updates[f"{loc}/base"] = st_loc['base']
                    sold_map = st_loc.setdefault('s', {})
                    sold_now = float(sold_map.get(name, 0) or 0)
                    if sold_now + fish_needed > fish_species_cap(st_loc, loc, name, fish_caught_by_loc.get(loc, 0)):
                        rejected += 1
                        species_cap_hits.append((loc, name, fish_needed))
                        continue
                    sold_map[name] = sold_now + fish_needed
                    key = f"{loc}/s/{name}"
                    fish_stats_updates[key] = fish_stats_updates.get(key, 0) + fish_needed
                unsold = max(0, unsold - fish_needed)
            else:
                # Филе/сушёная (31.12/01.01) — продаём только из РЕАЛЬНО готового серверного
                # запаса (driedStock/filetStock), набранного через кухню (kitchen_collect).
                # Лимит вида и списание unsoldCaught уже отработали в kitchen_start — здесь
                # второй раз не применяем, иначе посчитали бы дважды.
                stock = filet_stock if kind == 'filet' else dried_stock
                have = sum(float(b.get('packets', 0) or 0) for b in stock if b.get('name') == name)
                if qty > have + 0.001:
                    rejected += 1
                    continue
                remaining = qty
                new_stock = []
                for b in stock:
                    if remaining > 0 and b.get('name') == name:
                        take = min(remaining, float(b.get('packets', 0) or 0))
                        remaining -= take
                        left = float(b.get('packets', 0) or 0) - take
                        if left > 0.001:
                            new_stock.append({**b, 'packets': left})
                    else:
                        new_stock.append(b)
                if kind == 'filet':
                    filet_stock = new_stock
                else:
                    dried_stock = new_stock
            if prices_cache is None:
                prices_cache = await get_market_prices()
            unit = prices_cache.get(name, BASE_PRICES[name])
            if kind == 'dried':
                unit = unit * DRIED_SELL_MULT
            elif kind == 'filet':
                unit = unit * FILET_SELL_MULT_EXACT
            earned = round(unit * qty * 100) / 100
            if via_driver:
                earned = round(earned * 0.7 * 100) / 100  # водитель забирает 30%
                escrow_ops.append(('add', True, earned))
            else:
                escrow_ops.append(('add', False, earned))
            if storm_weather_id is None:
                storm_weather_id = await get_current_weather_id_cached()
            if storm_weather_id == 'storm':
                badge_counter_deltas['stormSales'] = badge_counter_deltas.get('stormSales', 0) + fish_needed

        elif a_type == 'collect_delivery':
            # Доставка прибыла — клиент сам обнаруживает это по истечению таймера
            # (state.delivery.endsAt) и присылает этот сигнал. Сумма берётся из эскроу
            # на сервере — клиент не может указать сумму сам, только "забрать что скопилось".
            # via:'driver' указывает, какой из двух слотов доставки собирать.
            # Само списание/начисление происходит позже, в resolve_escrow_ops — там же,
            # где и 'add', на СВЕЖЕМ прочитанном значении, а не на том, что было в начале
            # этого запроса (деньги могли лежать в эскроу часами, за которые их мог
            # переписать любой другой параллельный запрос).
            via_driver_collect = bool(act.get('via') == 'driver')
            escrow_ops.append(('collect', via_driver_collect))
            badge_counter_deltas['deliveries'] = badge_counter_deltas.get('deliveries', 0) + 1

        elif a_type == 'bulk_sell':
            kind = act.get('kind', 'fresh')
            rate = BULK_SELL_RATE.get(kind)
            try:
                qty = int(act.get('qty', 0))
            except (TypeError, ValueError):
                qty = 0
            if rate is None or qty < 1 or qty > 5000:
                rejected += 1
                continue
            fish_needed = qty * (FISH_PER_PACK if kind in ('filet', 'dried') else 1)
            if kind == 'fresh':
                if fish_needed > unsold + 0.001:
                    rejected += 1
                    continue
                unsold = max(0, unsold - fish_needed)
            else:
                # Оптом — тоже только из реально готового запаса кухни (см. 'sell' выше),
                # без привязки к виду (оптовая продажа видов не различает).
                stock = filet_stock if kind == 'filet' else dried_stock
                have = sum(float(b.get('packets', 0) or 0) for b in stock)
                if qty > have + 0.001:
                    rejected += 1
                    continue
                remaining = qty
                new_stock = []
                for b in stock:
                    if remaining > 0:
                        take = min(remaining, float(b.get('packets', 0) or 0))
                        remaining -= take
                        left = float(b.get('packets', 0) or 0) - take
                        if left > 0.001:
                            new_stock.append({**b, 'packets': left})
                    else:
                        new_stock.append(b)
                if kind == 'filet':
                    filet_stock = new_stock
                else:
                    dried_stock = new_stock
            earned = round(qty * rate * mult * 100) / 100
            coins += earned
            total_earned += earned
            if storm_weather_id is None:
                storm_weather_id = await get_current_weather_id_cached()
            if storm_weather_id == 'storm':
                badge_counter_deltas['stormSales'] = badge_counter_deltas.get('stormSales', 0) + fish_needed
            # Значок "Оптовый торговец" (21.11) — считается рыба, проданная именно через опт
            # (bulk_sell), а не обычную продажу поштучно/пачками филе-сушёной.
            badge_counter_deltas['bulkSold'] = badge_counter_deltas.get('bulkSold', 0) + fish_needed

        elif a_type == 'kitchen_start':
            # Засолка/разделка (31.12/01.01) — сервер теперь сам резервирует рыбу и соль/нож
            # (как реальная продажа: тот же лимит вида, то же списание unsoldCaught), создаёт
            # партию с серверным таймером. Раньше это было целиком в клиенте.
            stage = act.get('stage')
            name = str(act.get('name', ''))
            try:
                packs = int(act.get('packets', 0))
            except (TypeError, ValueError):
                packs = 0
            if stage not in ('salt', 'cut') or name not in FISH_BY_LOC.get(loc, ()) or packs < 1 or packs > 500:
                rejected += 1
                continue
            fish_needed = packs * FISH_PER_PACK
            if fish_needed > unsold + 0.001:
                rejected += 1
                continue
            supply_map = salt_by_loc if stage == 'salt' else knife_by_loc
            have_supply = float(supply_map.get(loc, 0) or 0)
            if have_supply < packs:
                rejected += 1
                continue
            if not fish_stats_loaded:
                fish_stats_loaded = True
                fish_stats = await load_fish_stats(pid)
            if fish_stats is not None:
                st_loc = fish_stats.setdefault(loc, {})
                if not isinstance(st_loc, dict):
                    st_loc = fish_stats[loc] = {}
                if 'base' not in st_loc:
                    st_loc['base'] = round(unsold_at_start)
                    fish_stats_updates[f"{loc}/base"] = st_loc['base']
                sold_map = st_loc.setdefault('s', {})
                sold_now = float(sold_map.get(name, 0) or 0)
                if sold_now + fish_needed > fish_species_cap(st_loc, loc, name, fish_caught_by_loc.get(loc, 0)):
                    rejected += 1
                    species_cap_hits.append((loc, name, fish_needed))
                    continue
                sold_map[name] = sold_now + fish_needed
                key = f"{loc}/s/{name}"
                fish_stats_updates[key] = fish_stats_updates.get(key, 0) + fish_needed
            unsold = max(0, unsold - fish_needed)
            supply_map[loc] = have_supply - packs
            batch = {'id': kitchen_gen_id(), 'name': name, 'packets': packs, 'startedAt': now_ms,
                     'endsAt': now_ms + (KITCHEN_SALT_TIME_MS if stage == 'salt' else KITCHEN_CUT_TIME_MS)}
            (kitchen_salting if stage == 'salt' else kitchen_cutting).append(batch)

        elif a_type == 'kitchen_advance':
            # Готовая засолка/разделка → сушка/упаковка (startDryingFromSalt/startPacking в
            # index.html). Должна быть реально готова (endsAt прошёл) и ещё не испортиться
            # (испорченные уже выметены в сводке выше — если партии нет в списке, просто отказ).
            stage = act.get('stage')
            bid = str(act.get('id', ''))
            src = kitchen_salting if stage == 'salt' else (kitchen_cutting if stage == 'cut' else None)
            found = next((b for b in (src or []) if b.get('id') == bid), None) if bid else None
            if src is None or found is None or now_ms < float(found.get('endsAt', 0) or 0):
                rejected += 1
                continue
            src.remove(found)
            dry_time_s = DRY_TIME.get(found.get('name'), 3600)
            next_batch = {'id': found['id'], 'name': found['name'], 'packets': found['packets'],
                          'startedAt': now_ms, 'endsAt': now_ms + dry_time_s * 1000}
            (kitchen_drying if stage == 'salt' else kitchen_packing).append(next_batch)

        elif a_type == 'kitchen_collect':
            # Готовая сушка/упаковка → готовый запас (collectDried/collectFilet в index.html).
            # Срок годности партии считается от момента готовности (endsAt), не от сбора —
            # как и раньше, просто теперь это число хранит и проверяет сервер.
            stage = act.get('stage')
            bid = str(act.get('id', ''))
            src = kitchen_drying if stage == 'dry' else (kitchen_packing if stage == 'pack' else None)
            found = next((b for b in (src or []) if b.get('id') == bid), None) if bid else None
            if src is None or found is None or now_ms < float(found.get('endsAt', 0) or 0):
                rejected += 1
                continue
            src.remove(found)
            if stage == 'dry':
                life_ms = KITCHEN_DRIED_LIFE_FRIDGE_MS if fridge_on else KITCHEN_DRIED_LIFE_MS
                dried_stock.append({'name': found['name'], 'packets': found['packets'],
                                     'dieAt': float(found['endsAt']) + life_ms})
            else:
                life_ms = KITCHEN_FILET_LIFE_FRIDGE_MS if fridge_on else KITCHEN_FILET_LIFE_MS
                filet_stock.append({'name': found['name'], 'packets': found['packets'],
                                     'dieAt': float(found['endsAt']) + life_ms})

        elif a_type == 'claim_bonuses':
            # Реферальные бонусы и отложенные награды — теперь тоже начисляет только сервер,
            # а не клиент напрямую (это было единственным путём, где клиент писал coins в обход /actions).
            # ETag-защита от двойного клейма: раньше сумма считалась один раз, а очистка
            # (delete) происходила без проверки — два параллельных запроса могли оба
            # прочитать одни и те же ref_bonuses/pending_rewards ДО того, как любой из них
            # их очистил, и оба получить одну и ту же сумму дважды. Теперь читаем с ETag и
            # удаляем с If-Match: кто не успел удалить первым (конфликт версии) — получает
            # 0 с этого источника вместо повторного начисления.
            try:
                async def claim_and_clear(url):
                    async with aiohttp.ClientSession() as s:
                        for _ in range(6):
                            async with s.get(url, headers={"X-Firebase-ETag": "true"}) as r:
                                etag = r.headers.get("ETag")
                                data = await r.json()
                            if not data:
                                return None
                            headers = {"If-Match": etag} if etag else {}
                            async with s.delete(url, headers=headers) as dresp:
                                if dresp.status == 412:
                                    continue  # кто-то уже забрал это между нашим чтением и удалением
                                if dresp.status not in (200, 204):
                                    return None  # DELETE не подтверждён — не начисляем вслепую,
                                    # лучше недодать в этот раз, чем задвоить, если удаление
                                    # на самом деле не прошло (например, кратковременный сбой Firebase)
                                return data
                    return None

                rb = await claim_and_clear(f"{base}/ref_bonuses/{pid}.json{FB_AUTH}")
                pr = await claim_and_clear(f"{base}/pending_rewards/{pid}.json{FB_AUTH}")
                pc = await claim_and_clear(f"{base}/pending_purchases/{pid}.json{FB_AUTH}")
                claimed_total = 0
                claimed_details = []
                if isinstance(rb, dict):
                    for k, v in rb.items():
                        amt = (v or {}).get('amount', 0) if isinstance(v, dict) else 0
                        claimed_total += amt
                        claimed_details.append({'type': 'ref', 'from': (v or {}).get('from', '?'), 'amount': amt})
                if isinstance(pr, dict):
                    for k, v in pr.items():
                        amt = v if isinstance(v, (int, float)) else 0
                        claimed_total += amt
                        # k — ключ узла (напр. "admin_compensation" от /addcoins) — сохраняем,
                        # иначе в /actionlog claim_bonuses виден только общей суммой без
                        # источника (см. describe_action/summarize_actions_for_log ниже).
                        claimed_details.append({'type': 'reward', 'source': k, 'amount': amt})
                claimed_total = round(claimed_total * 100) / 100
                if claimed_total > 0:
                    coins += claimed_total
                    total_earned += claimed_total
                # Купленные монеты — в баланс, но НЕ в totalEarned: по нему считается
                # «Турнир недели», иначе победу можно было бы просто купить. Отдельно копим
                # purchasedCoins/purchasedStars для /playerinfo (см. retry-цикл записи).
                if isinstance(pc, dict):
                    for k, v in pc.items():
                        if not isinstance(v, dict):
                            continue
                        amt = float(v.get('coins') or 0)
                        if amt <= 0:
                            continue
                        coins += amt
                        purchased_coins_delta += amt
                        purchased_stars_delta += int(v.get('stars') or 0)
                        claimed_details.append({'type': 'purchase', 'amount': amt, 'stars': v.get('stars', 0)})
                if claimed_total > 0 or purchased_coins_delta > 0:
                    claim_result = {'total': round(claimed_total + purchased_coins_delta, 2), 'details': claimed_details}
                # claim_pending_clear больше не нужен — очистка уже произошла выше, атомарно
                # вместе с чтением, а не отдельным шагом в конце запроса.
            except Exception:
                rejected += 1

        elif a_type == 'daily_bonus':
            # Ежедневный бонус — сама сумма и день серии считаются здесь (зависят от
            # mult/премиума, не от гонки), но ПРОВЕРКА ПРАВА НА ПОЛУЧЕНИЕ и запись в
            # coins/totalEarned переносятся в retry-цикл ниже (см. pending_daily_bonus) —
            # иначе двойной тап по "Забрать" мог пройти дважды: два параллельных запроса
            # оба читают один и тот же daily_last_claim из НАЧАЛА обработки, оба проходят
            # проверку и оба получают бонус (ровно та дыра, что была в лотерее до фикса).
            pending_daily_bonus = True

        elif a_type == 'quest_bonus':
            # Бонус "все квесты выполнены" — сервер не проверяет полный прогресс квестов
            # (это потребовало бы дублировать весь генератор квестов), но жёстко ограничивает
            # ОДНИМ получением в день на реальном сервером времени. Проверка и начисление —
            # в retry-цикле ниже, по той же причине, что и daily_bonus (защита от двойного тапа).
            pending_quest_bonus = True

        elif a_type == 'comeback_bonus':
            # Бонус за возвращение после долгого отсутствия — сумма зависит от реального
            # времени отсутствия по lastSeen (не от заявленного клиентом), проверка права —
            # в retry-цикле ниже (та же защита от двойного тапа, что и остальные бонусы).
            pending_comeback_bonus = True

        elif a_type == 'rare_fish_catch':
            # Улов редкой рыбы (Осетрина) — сервер сверяет, что она РЕАЛЬНО была активна
            # именно сейчас, по той же детерминированной формуле от времени, что и клиент
            # (rare_fish_status/rareFishSchedule), а не верит заявлению клиента "я её
            # поймал". Раньше это сверялось с общим для всех игроков узлом rare_fish в
            # Firebase, который любой клиент мог переписать — не только баг "осетрина
            # активна ~6 часов", но и готовый вектор держать 15%-шанс на монеты активным
            # вечно. Теперь подделывать нечего — формула, не состояние.
            rf = rare_fish_status(now_ms)
            rf_active = rf['startAt'] <= now_ms < rf['endsAt'] + 5000
            # +5000мс запаса: клиент шлёт catch мгновенно (без debounce), но сетевая
            # задержка сама по себе может протолкнуть запрос за пределы endsAt, если
            # игрок поймал рыбу буквально в последние секунды 10-минутного окна — без
            # этого запаса честный улов у самой границы отклонялся бы, а игрок не видел
            # никакой причины (клиент молча откатывал уже показанные монеты).
            if not rf_active or _rf_window is None:
                rejected += 1
                continue
            has_unlimited_energy = real_user_id in UNLIMITED_ENERGY_USER_IDS
            if not has_unlimited_energy and energy < 1/3:
                rejected += 1
                rejected_energy += 1
                continue
            if _rw['r'] + 1 > RARE_FISH_MAX_SHARE * _rw['c'] + RARE_FISH_FREE:
                rejected += 1
                rare_over += 1
                continue
            _rw['r'] += 1
            if not has_unlimited_energy:
                energy -= 1/3
            reward = round(RARE_FISH_PRICE * mult)
            coins += reward
            total_earned += reward
            caught += 1
            unsold += 1
            fish_caught_by_loc[loc] = fish_caught_by_loc.get(loc, 0) + 1
            badge_counter_deltas['sturgeon'] = badge_counter_deltas.get('sturgeon', 0) + 1

        elif a_type == 'buy_supplies':
            # Заказ соли/ножей при отправке доставки — раньше клиент списывал монеты только
            # локально, следующая же серверная синхронизация "не знала" об этой трате и
            # откатывала баланс обратно. Та же дыра, что была с транспортом.
            # Важно: сама соль/ножи начисляются КЛИЕНТОМ отдельно при ПРИБЫТИИ доставки
            # (не здесь) — если начислить их ещё и тут, получится задвоение. Эта проверка
            # только списывает реальную стоимость заказа, не трогая инвентарь.
            try:
                salt_qty = int(act.get('salt', 0))
                knife_qty = int(act.get('knife', 0))
            except (TypeError, ValueError):
                rejected += 1
                continue
            if salt_qty < 0 or knife_qty < 0:
                rejected += 1
                continue
            # Вместимость транспорта — соль и нож делят её пополам с исходящим грузом на
            # обратный путь (см. клиент: changeSaltOrder/changeKnifeOrder теперь тоже
            # проверяют это вместе). Раньше сервер вообще не знал о вместимости и разрешал
            # заказать хоть 10000 каждого — деньги игрока, но обходит игровое ограничение.
            # Транспорт не берём со слов клиента как есть — сверяем, что он реально
            # принадлежит игроку (или это платная аренда грузовика с активным бустом).
            claimed_transport = act.get('transport')
            owned = set(unlocked_transports) | {'bike'}  # уже с учётом legacy utrans, см. выше
            if claimed_transport == 'rentalTruck':
                truck_rental_active = truck_rental_until(sv, now_ms) > now_ms
                capacity = TRANSPORT_CAPACITY['rentalTruck'] if truck_rental_active else TRANSPORT_CAPACITY['bike']
            elif claimed_transport in owned and claimed_transport in TRANSPORT_CAPACITY:
                capacity = TRANSPORT_CAPACITY[claimed_transport]
            else:
                capacity = TRANSPORT_CAPACITY['bike']  # неизвестный/непринадлежащий транспорт — минимальная вместимость
            if salt_qty + knife_qty > capacity:
                rejected += 1
                continue
            # Тот же принцип, что в repair_transport: цена по cur_loc (подтверждённой
            # серверу локации), не по act.loc этого конкретного запроса (18.11).
            cost = round((salt_qty * 1 + knife_qty * 3) * LOCATION_MULT.get(cur_loc, 1) * (1 - clan_bonus['suppliesPct'] / 100) * 100) / 100
            if cost > 0 and coins < cost:
                rejected += 1
                continue
            coins -= cost
            spent_accum += cost

        elif a_type == 'ping':
            # «Я в игре» — игра шлёт раз в несколько минут, когда игрок ничего не делает.
            # Само действие пустое: смысл в том, что этот /actions начислит автодоход за
            # прошедшее время (fresh_auto_earned) и вернёт игре точный баланс.
            pass

        elif a_type == 'use_truck_ticket':
            # Билет на аренду грузовика (12 ч) — сами билеты и срок аренды теперь считает
            # сервер (truckTickets / truckRentalUntil), см. retry-цикл записи ниже.
            truck_tickets_used += 1

        elif a_type == 'use_delivery_ticket':
            # Билет бесплатного ускорения доставки (14.12.2026, приз лотереи) — списание
            # считает сервер (deliveryTickets, retry-цикл записи ниже), как и билет на грузовик.
            # Само "ускорение" ничего не меняет на сервере: деньги за рыбу уже лежат в эскроу
            # с момента продажи (см. 'sell'/'collect_delivery') — клиент просто сразу шлёт
            # collect_delivery, не дожидаясь таймера. Билет только разрешает это сделать раньше.
            delivery_tickets_used += 1

        elif a_type == 'buy_transport':
            tr_id = act.get('transport')
            cost = TRANSPORT_COST.get(tr_id)
            if cost is None or tr_id in unlocked_transports:
                rejected += 1
                continue
            if coins < cost:
                rejected += 1
                continue
            coins -= cost
            spent_accum += cost
            unlocked_transports.append(tr_id)
            current_transport = tr_id
            transport_changed = True

        elif a_type == 'transport_wear':
            # Естественный износ транспорта (-10 за каждую доставку, кроме арендованного грузовика) —
            # не деньги, но пишется в то же заблокированное поле durability, поэтому тоже
            # нужен серверный путь, иначе транспорт никогда не будет "снашиваться" по-настоящему.
            tr_id = act.get('transport')
            if tr_id not in unlocked_transports or tr_id == 'rentalTruck':
                rejected += 1
                continue
            durability[tr_id] = max(0, (durability.get(tr_id, 100) or 100) - 10)
            transport_changed = True

        elif a_type == 'repair_transport':
            tr_id = act.get('transport')
            base_repair_cost = TRANSPORT_REPAIR_COST.get(tr_id)
            if base_repair_cost is None or tr_id not in unlocked_transports:
                rejected += 1
                continue
            # Раньше ремонт стоил одинаково на всех локациях — по просьбе должен расти
            # вместе с текущей локацией, как апгрейды/соль/ножи. Множитель берём из
            # cur_loc (подтверждённая серверу локация, см. switch_loc выше), НЕ из mult
            # этого же action'а — транспорт общий на всех локациях, поэтому цена не
            # должна зависеть от того, что написано именно в ЭТОМ запросе (18.11).
            repair_cost = round(base_repair_cost * LOCATION_MULT.get(cur_loc, 1))
            if coins < repair_cost:
                rejected += 1
                continue
            coins -= repair_cost
            spent_accum += repair_cost
            durability[tr_id] = 100
            transport_changed = True

        elif a_type == 'admin_grant':
            # Кнопки в скрытой админ-панели (видны только вам в игре) — начисление монет
            # только вашему собственному ID, проверяется на сервере, а не доверяется клиенту.
            if real_user_id != ADMIN_ID:
                rejected += 1
                continue
            try:
                amount = float(act.get('amount', 0))
            except (TypeError, ValueError):
                amount = 0
            if amount <= 0 or amount > 10_000_000:
                rejected += 1
                continue
            coins += amount
            total_earned += amount

        elif a_type == 'open_deposit':
            # Бесплатно этим путём можно открыть ТОЛЬКО с Premium — без него открытие
            # платное (1⭐, через инвойс и successful_payment, отдельный путь записи в
            # saves, минуя этот action). Если не Premium — значит кто-то пытается
            # открыть вклад в обход оплаты (например, через консоль браузера).
            if not is_prem:
                rejected += 1
                continue
            amount = act.get('amount')
            term_days = act.get('termDays')
            if not isinstance(amount, (int, float)) or amount < DEPOSIT_MIN_AMOUNT:
                rejected += 1
                continue
            if term_days not in DEPOSIT_RATES:
                rejected += 1
                continue
            if coins < amount:
                rejected += 1
                continue
            coins = round((coins - amount) * 100) / 100
            spent_accum += amount
            deposits_added.append({
                'id': f"dep_{now_ms}_{deposit_open_seq}",
                'amount': round(amount * 100) / 100,
                'termDays': term_days,
                'startedAt': now_ms,
                'endsAt': now_ms + term_days * 86400000,
            })
            deposit_open_seq += 1

        elif a_type == 'close_deposit':
            # Досрочное закрытие — только тело вклада, без процентов (условие оговорено
            # заранее, это не баг, а фича — так и должно быть). Ищем среди вкладов,
            # открытых ЭТИМ ЖЕ запросом, и среди тех, что были в сейве на момент чтения —
            # финальный (актуальный) список собирается заново в retry-цикле от fresh_sv.
            dep_id = act.get('id')
            found = next((d for d in deposits_added if d.get('id') == dep_id), None)
            if not found:
                found = next((d for d in deposits if isinstance(d, dict) and d.get('id') == dep_id), None)
            if not found:
                rejected += 1
                continue
            if found.get('endsAt', 0) <= now_ms:
                # Уже созрел — забрать без процентов через close_deposit нельзя, он
                # закрывается автоматически с процентами (см. retry-цикл ниже).
                rejected += 1
                continue
            coins = round((coins + float(found.get('amount', 0) or 0)) * 100) / 100
            if found in deposits_added:
                deposits_added.remove(found)
            else:
                deposits_closed_ids.add(dep_id)
            # Значок "Вкладчик" сюда НЕ пишем (18.11) — досрочное закрытие (без процентов,
            # можно мгновенно пачкой) не должно засчитываться наравне с настоящим вкладом,
            # дожитым до срока (см. log_deposit_closures в автозакрытии созревших ниже).

        elif a_type == 'buy_upgrade':
            upg_id = act.get('upg')
            costs = UPGRADE_COSTS.get(upg_id)
            if not costs:
                rejected += 1
                continue
            lv = upg_levels.get(loc)
            if not isinstance(lv, dict):
                lv = {}
                upg_levels[loc] = lv
            cur_level = int(lv.get(upg_id, 0) or 0)
            if cur_level >= MAX_UPGRADE_LEVEL:
                rejected += 1
                continue
            cost = round(costs[cur_level] * mult)
            if coins < cost:
                rejected += 1
                continue
            coins -= cost
            spent_accum += cost
            lv[upg_id] = cur_level + 1
            # Реферальная награда за удочку ур.2 — см. pay_rod2_referral_bonus (нужны и 500 рыб).
            if upg_id == 'rod' and cur_level + 1 == 2 and caught >= REFERRAL_ACTIVE_CATCHES:
                await pay_rod2_referral_bonus(base, real_user_id)

        else:
            rejected += 1

    coins = round(coins * 100) / 100
    total_earned = round(total_earned * 100) / 100
    now_ms = int(time.time() * 1000)
    if legacy_prize_attempts:
        _spawn_bg(report_legacy_prize_attempt(pid, real_user_id, legacy_prize_attempts, now_ms))
    for f_loc, n in fish_caught_by_loc.items():
        fish_stats_updates[f"{f_loc}/c"] = fish_stats_updates.get(f"{f_loc}/c", 0) + n
    if fish_stats_updates:
        _spawn_bg(bump_fish_stats(pid, fish_stats_updates))
    if species_cap_hits:
        _spawn_bg(report_species_cap(pid, real_user_id, species_cap_hits, now_ms))
    if rare_over:
        _spawn_bg(report_rare_cap(pid, real_user_id, rare_over, now_ms))
    # Уведомление об отклонённых действиях отключено по просьбе — слишком много шума.
    # Сама защита (отклонение подозрительных действий) продолжает работать как прежде.

    extra_fields = {}
    if transport_changed:
        extra_fields['unlockedTransports'] = unlocked_transports
        extra_fields['durability'] = durability
        extra_fields['transport'] = current_transport
    if ulocs_changed:
        extra_fields['ulocs'] = ulocs
    # deliveryEscrow/deliveryEscrow2 больше НЕ пишутся сюда — эскроу теперь живёт в
    # отдельном пути escrow/{pid} с ETag-блокировкой (см. resolve_escrow_ops). Старые
    # поля обнуляем НИЖЕ, только после подтверждённой миграции — а не здесь заранее,
    # чтобы не потерять деньги при сетевой ошибке во время переноса.
    # dailyDay/dailyLastClaim/comebackClaimedAt/questBonusDate больше НЕ пишутся здесь
    # абсолютным значением — они проверяются и начисляются внутри retry-цикла ниже,
    # на свежих данных при каждой попытке (защита от двойного тапа).

    response_daily_day = None
    response_daily_last_claim = None
    te_before_request = 0.0

    try:
        async with aiohttp.ClientSession() as session:
            # Разрешаем эскроу ОТДЕЛЬНОЙ ETag-защищённой операцией до основной записи —
            # legacy_a/legacy_b используются только один раз, если escrow/{pid} ещё не
            # существует (миграция со старой схемы хранения прямо в sv).
            credited, migrated = await resolve_escrow_ops(
                session, base, pid, escrow_ops, now_ms,
                legacy_a=float(sv.get('deliveryEscrow', 0) or 0),
                legacy_b=float(sv.get('deliveryEscrow2', 0) or 0)
            )
            coins += credited
            total_earned += credited
            if migrated:
                # Подтверждённо перенесено (или уже было в новой схеме и просто обновлено) —
                # теперь безопасно обнулить старые поля, дублей не будет.
                extra_fields['deliveryEscrow'] = 0
                extra_fields['deliveryEscrow2'] = 0

            # ГЛАВНАЯ ЗАЩИТА ОТ ГОНКИ ЗАПИСИ БАЛАНСА. Раньше coins/caught/totalEarned
            # писались одним PATCH абсолютными значениями, посчитанными от sv, прочитанного
            # в НАЧАЛЕ этого запроса. Если два /actions-запроса от одного игрока идут почти
            # одновременно (например, обе доставки истекли за время, пока игра была
            # свёрнута, и клиент шлёт два отдельных запроса подряд в одном тике —
            # см. checkDelivery() в index.html), оба читают ОДИН И ТОТ ЖЕ стартовый баланс
            # и пишут результат независимо — тот, кто запишет ПОСЛЕДНИМ, стирает прибавку
            # первого. Подтверждённый реальный случай: @MaksimPlahovvv, 27.08, два запроса
            # с одинаковым ts, один посчитал +914, второй +34 от того же старта — выжили
            # только +34.
            # Фикс: считаем не абсолютные значения, а ДЕЛЬТЫ (прирост за этот запрос) и
            # применяем их к СВЕЖЕМУ прочитанному балансу с ETag-блокировкой и retry —
            # тем же способом, что уже проверен на эскроу доставки выше. energy — туда же:
            # реальный случай, когда покупка energyFull за Stars или /refill_energy_ad
            # (оба пишут energy НЕЗАВИСИМО отсюда) перезаписывались обратно обычным
            # /actions, случившимся почти одновременно — расход энергии за тап/улов
            # в ЭТОМ запросе (energy_action_delta) переносим на свежий реген при каждой
            # попытке, а не на реген, посчитанный в начале запроса.
            # upgLevels/unsold/extra_fields по-прежнему пишутся абсолютным значением —
            # по ним подтверждённого случая пропажи нет, расширять при необходимости.
            # unsoldCaught — ИСКЛЮЧЕНИЕ, выносим отдельно как дельту (см. ниже): это
            # подтверждённый случай гонки — при частом тапе (catch) параллельно с отправкой
            # доставки (sell) оба запроса читают один и тот же sv в начале, каждый сам по себе
            # честно считает свой unsold, но кто записывает ПОСЛЕДНИМ — стирает прибавку
            # первого точно так же, как раньше было с coins. Result: клиент показывает рыбу
            # по видам (liveFish/driedFish), которой сервер не видит в unsoldCaught, и при
            # следующей крупной продаже часть видов из партии сервер отклоняет как "нет в
            # наличии", хотя рыба была честно поймана.
            coins_delta = coins - float(sv.get('coins', 0) or 0)
            caught_delta = caught - float(sv.get('caught', 0) or 0)
            total_earned_delta = total_earned - float(sv.get('totalEarned', 0) or 0)
            unsold_delta = unsold - float(sv.get('unsoldCaught', 0) or 0)
            energy_action_delta = energy - energy_after_regen_at_start
            other_fields = {
                **extra_fields
            }
            saves_url = f"{base}/saves/{pid}.json{FB_AUTH}"
            bonus_rejected_counted = {'daily': False, 'quest': False, 'comeback': False}
            # Для /actionlog — реальные зачисленные суммы по каждому источнику, а не только
            # родовая метка действия. daily_bonus/quest_bonus/comeback_bonus сами по себе
            # давали в логе только маленькую метку без суммы, а та же пачка почти всегда
            # тихо довозит ЕЩЁ и накопленный офлайн-автодоход/проценты по вкладам (см.
            # fresh_auto_earned и interest ниже) — из-за этого одна строка "comeback_bonus"
            # могла означать и +500, и +32,586 разом, без разбивки (жалоба: "нихрена не
            # понимаю"). Сбрасываются на каждой попытке retry — после успешного break
            # остаются значения именно той попытки, что реально записалась.
            log_auto_earned = 0.0
            log_deposit_interest = 0.0
            log_deposit_closures = 0  # 18.11: значок "Вкладчик" — только вклады, ДОЖИВШИЕ до
            # срока (см. ниже), не досрочные (см. close_deposit — тот инкремент убран оттуда).
            log_gta6_won = False  # разовое событие 19.11 — см. EVENT_GTA6_* выше
            log_halfyear_won = False  # разовое событие 16.12 — см. EVENT_HALFYEAR_* выше
            log_newyear2027_won = False  # разовое событие 31.12 — см. EVENT_NEWYEAR2027_* выше
            log_daily_reward = 0.0
            log_quest_reward = 0.0
            log_comeback_reward = 0.0
            log_nft_earned = 0.0
            log_nft_count = 0
            log_nft_special = {}
            quest_bonus_granted = False  # для значка "Трудяга" — считаем только реально начисленные дни
            for save_attempt in range(6):
                if save_attempt == 0 and sv_etag:
                    setag, fresh_sv = sv_etag, _copy.deepcopy(sv_initial)
                else:
                    async with session.get(saves_url, headers={"X-Firebase-ETag": "true"}) as sresp:
                        setag = sresp.headers.get("ETag")
                        fresh_sv = await sresp.json()
                fresh_sv = fresh_sv or {}
                # 04.11: серия ежедневного бонуса отдаётся игре в КАЖДОМ ответе (раньше — только при
                # получении бонуса). Игра показывала свою устаревшую копию: «пропустил день, День 1 · 20»,
                # а сервер честно дал День 6 · 800 (@mapitom 04.11). Ниже при получении перезаписывается.
                response_daily_day = int(fresh_sv.get('dailyDay', 0) or 0)
                response_daily_last_claim = int(fresh_sv.get('dailyLastClaim') or 0)
                te_before_request = float(fresh_sv.get('totalEarned', 0) or 0)
                # Сбрасываем на каждой попытке — честно пересчитываем всю пачку заново от
                # fresh_sv, поэтому только значения ПОСЛЕДНЕЙ (успешной) попытки должны попасть
                # в лог, а не сумма по всем retry.
                log_auto_earned = 0.0
                log_deposit_interest = 0.0
                log_deposit_closures = 0
                new_peak_coins = 0.0  # значок "Миллионер" — пиковый баланс, см. ниже у merged.update
                log_gta6_won = False
                log_halfyear_won = False
                log_newyear2027_won = False
                log_daily_reward = 0.0
                log_quest_reward = 0.0
                log_comeback_reward = 0.0
                log_nft_earned = 0.0
                log_nft_count = 0
                log_nft_special = {}
                quest_bonus_granted = False
                save_base_coins = float(fresh_sv.get('coins', 0) or 0)  # для точного диагностического
                # лога ниже — раньше там ошибочно использовался sv (снимок из НАЧАЛА запроса,
                # до всех retry), из-за чего /actionlog показывал ложные ⚠️ РАСХОЖДЕНИЕ при
                # успешном retry, хотя деньги на самом деле корректно складывались.
                coins = round((save_base_coins + coins_delta) * 100) / 100
                caught = (float(fresh_sv.get('caught', 0) or 0)) + caught_delta
                total_earned = round((float(fresh_sv.get('totalEarned', 0) or 0) + total_earned_delta) * 100) / 100
                unsold = max(0, round((float(fresh_sv.get('unsoldCaught', 0) or 0) + unsold_delta) * 100) / 100)
                spent_since_sync = round((float(fresh_sv.get('spentSinceSync', 0) or 0) + spent_accum) * 100) / 100
                fresh_last_energy_update = fresh_sv.get('lastEnergyUpdate') or now_ms
                fresh_prev_energy = float(fresh_sv.get('energy', max_energy) if fresh_sv.get('energy') is not None else max_energy)
                fresh_regen_sec = max(0, (now_ms - fresh_last_energy_update) / 1000)
                energy = max(0, energy_now(fresh_prev_energy, fresh_regen_sec, max_energy) + energy_action_delta)

                # Автодоход (Сеть/Лодка/Сонар) — пересчитываем от СВЕЖЕГО lastSeen на каждой
                # попытке, тем же способом, что и energy выше. Если конкурентный /actions уже
                # успел записать lastSeen=now_ms между попытками, здесь честно получится
                # elapsed≈0 и повторного начисления за тот же промежуток не будет.
                fresh_last_seen = fresh_sv.get('lastSeen') or now_ms
                fresh_auto_elapsed_sec = max(0, (now_ms - fresh_last_seen) / 1000)
                fresh_auto_earned = 0.0
                # С 15.10.2026 офлайн-доход копится максимум OFFLINE_INCOME_MAX_SEC (3 суток, решение Саши) —
                # раньше до 30 дней (и 0, если дольше): аккаунты-«копилки» без игры набирали по 60+ тыс. за раз.
                fresh_auto_elapsed_sec = min(fresh_auto_elapsed_sec, OFFLINE_INCOME_MAX_SEC)
                if fresh_auto_elapsed_sec > 0:
                    fresh_auto_earned = round(auto_per_sec * fresh_auto_elapsed_sec / 60 * 100) / 100
                if fresh_auto_earned > 0:
                    coins = round((coins + fresh_auto_earned) * 100) / 100
                    total_earned = round((total_earned + fresh_auto_earned) * 100) / 100
                    log_auto_earned = fresh_auto_earned

                # Доход от NFT-значков (17.11) — БЕЗ потолка по времени (в отличие от
                # fresh_auto_earned выше), в totalEarned НЕ идёт. nftIncomeTs — отдельные
                # часы от lastSeen, чтобы не задним числом не начислить за период, когда
                # NFT ещё не было (бутстрап при первом появлении поля — elapsed=0).
                fresh_nft_income_ts = fresh_sv.get('nftIncomeTs') or now_ms
                nft_elapsed_sec = max(0, (now_ms - fresh_nft_income_ts) / 1000)
                fresh_nft_count = int(fresh_sv.get('nftCount') or 0)
                fresh_nft_special = fresh_sv.get('nftSpecial')
                fresh_nft_special = fresh_nft_special if isinstance(fresh_nft_special, dict) else {}
                if fresh_nft_count > 0 and nft_elapsed_sec > 0:
                    nft_earned = round(nft_daily_income(fresh_nft_count, fresh_nft_special) / 86400 * nft_elapsed_sec * 100) / 100
                    if nft_earned > 0:
                        coins = round((coins + nft_earned) * 100) / 100
                        log_nft_earned = nft_earned
                other_fields['nftIncomeTs'] = now_ms
                log_nft_count = fresh_nft_count  # может обновиться чуть ниже, если сработала проверка блокчейна
                log_nft_special = fresh_nft_special

                # Раз в NFT_HOLDINGS_CHECK_INTERVAL_MS (лениво, на игрока) переспрашиваем
                # блокчейн, сколько NFT сейчас реально на привязанном кошельке — остальное
                # время используем то, что уже лежит в nftCount, без лишнего похода наружу
                # на КАЖДЫЙ /actions. Сразу после /link_wallet этот момент искусственно
                # обнуляется (см. там), чтобы не ждать до 6 часов после первой привязки.
                fresh_nft_checked_at = fresh_sv.get('nftCheckedAt') or 0
                if now_ms - fresh_nft_checked_at > NFT_HOLDINGS_CHECK_INTERVAL_MS:
                    try:
                        async with session.get(f"{base}/linked_wallets/{pid}.json{FB_AUTH}") as _lw_r:
                            _lw = await _lw_r.json()
                    except Exception:
                        _lw = None
                    _lw_wallet = (_lw or {}).get('wallet') if isinstance(_lw, dict) else None
                    new_count, new_special = await check_nft_holdings_count(_lw_wallet) if _lw_wallet else (0, {})
                    if new_count is not None:
                        other_fields['nftCount'] = new_count
                        other_fields['nftCheckedAt'] = now_ms
                        # 31.12 (решение Саши): если общее число NFT НЕ упало, а "особых" среди
                        # них вдруг стало меньше — это не реальная продажа/передача NFT, а
                        # похоже на временный сбой индекса nft_item_badge или задержку индексатора
                        # TON Center (не узнал часть адресов). В таком случае nftSpecial не
                        # перезаписываем — оставляем прежний, пробуем снова на следующей проверке
                        # (иначе игрок несколько часов получает заниженный доход без причины,
                        # повод — замеченное на практике падение NFT-дохода почти до нуля на
                        # ~3 часа с мгновенным восстановлением на следующей проверке).
                        old_special_total = sum(fresh_nft_special.values()) if fresh_nft_special else 0
                        new_special_total = sum(new_special.values()) if new_special else 0
                        suspicious_drop = new_count >= fresh_nft_count and new_special_total < old_special_total
                        if suspicious_drop:
                            print(f"[nft_income] suspicious special drop for {pid}: old={fresh_nft_special} new={new_special} (count {fresh_nft_count}->{new_count}) — keeping old nftSpecial")
                        else:
                            other_fields['nftSpecial'] = new_special
                            log_nft_special = new_special
                        log_nft_count = new_count
                    # new_count is None (сбой TON Center) — не трогаем ни nftCount, ни
                    # nftCheckedAt/nftSpecial, следующая попытка будет уже на следующем /actions.

                # Автозакрытие созревших вкладов — тем же принципом: список берём заново из
                # fresh_sv (не из snapshot начала запроса), поверх него накатываем
                # открытия/закрытия ЭТОГО запроса (deposits_added/deposits_closed_ids), и
                # только затем ищем СОЗРЕВШИЕ среди того, что реально осталось. Если
                # конкурентный запрос уже закрыл и зачислил проценты по вкладу, здесь его
                # просто не будет в fresh-списке — повторно не начислим.
                fresh_deposits_raw = fresh_sv.get('deposits') or []
                if not isinstance(fresh_deposits_raw, list):
                    fresh_deposits_raw = []
                working_deposits = [dict(d) for d in fresh_deposits_raw if isinstance(d, dict)]
                existing_dep_ids = {d.get('id') for d in working_deposits}
                for new_dep in deposits_added:
                    if new_dep.get('id') not in existing_dep_ids:
                        working_deposits.append(new_dep)
                        existing_dep_ids.add(new_dep.get('id'))
                if deposits_closed_ids:
                    working_deposits = [d for d in working_deposits if d.get('id') not in deposits_closed_ids]
                still_open_deposits = []
                for dep in working_deposits:
                    if dep.get('endsAt', 0) <= now_ms:
                        rate = DEPOSIT_RATES.get(dep.get('termDays'), 0)
                        dep_amount = float(dep.get('amount', 0) or 0)
                        interest = round(dep_amount * rate * (dep.get('termDays', 0) / DEPOSIT_YEAR_DAYS) * 100) / 100
                        coins = round((coins + dep_amount + interest) * 100) / 100
                        log_deposit_interest = round((log_deposit_interest + interest) * 100) / 100
                        log_deposit_closures += 1  # значок "Вкладчик" — только за дожитые до срока
                        # Проценты по вкладу — не "заработок" в игровом смысле (тапы/автодоход),
                        # поэтому в totalEarned не идут — так было и в старой версии этого кода.
                    else:
                        still_open_deposits.append(dep)
                deposits = still_open_deposits

                bonus_fields = {}
                # "Разовые" бонусы — проверяем право на СВЕЖИХ данных каждую попытку, а не
                # на снимке из начала запроса. Если конкурентный запрос уже успел забрать
                # бонус между попытками, эта проверка честно это увидит и не даст второй раз
                # (та же защита, что в lottery_spin, — см. комментарий там же).
                if pending_daily_bonus:
                    fresh_daily_last_claim = fresh_sv.get('dailyLastClaim') or 0
                    fresh_daily_day = int(fresh_sv.get('dailyDay', 0) or 0)
                    msk_day_now = (now_ms + 3 * 3600000) // 86400000
                    msk_day_last = (fresh_daily_last_claim + 3 * 3600000) // 86400000 if fresh_daily_last_claim else None
                    gap_days = (msk_day_now - msk_day_last) if fresh_daily_last_claim else None
                    if fresh_daily_last_claim and gap_days < 1:
                        if not bonus_rejected_counted['daily']:
                            rejected += 1
                            bonus_rejected_counted['daily'] = True
                        # Отклонено — это КАК РАЗ момент, когда локальная копия клиента могла
                        # разойтись с реальной (см. жалобу: превью показало "День 3 · 50",
                        # а сервер верно начислил "День 6 · 800" — клиент никогда не подтягивал
                        # dailyDay/dailyLastClaim обратно от сервера). Возвращаем правду и здесь,
                        # не только при успешном начислении.
                        response_daily_day = fresh_daily_day
                        response_daily_last_claim = fresh_daily_last_claim
                    else:
                        miss_grace_days = 3 if is_prem else 1
                        effective_day = 0 if (not fresh_daily_last_claim or gap_days > miss_grace_days) else fresh_daily_day
                        effective_day = max(0, min(effective_day, len(DAILY_REWARDS) - 1))
                        # cur_loc (подтверждённая серверу локация, см. switch_loc) — НЕ из mult,
                        # тот же класс дыры, что чинили 18.11 для ремонта/соль-ножей: клиент мог
                        # прислать daily_bonus с loc:'space' для максимального множителя, реально
                        # находясь на Пруду (31.12/01.01, найдено при ревизии бонусов).
                        daily_reward = round(DAILY_REWARDS[effective_day] * LOCATION_MULT.get(cur_loc, 1) * 100) / 100
                        coins = round((coins + daily_reward) * 100) / 100
                        total_earned = round((total_earned + daily_reward) * 100) / 100
                        bonus_fields['dailyDay'] = effective_day + 1 if effective_day < 6 else 0
                        bonus_fields['dailyLastClaim'] = now_ms
                        response_daily_day = bonus_fields['dailyDay']
                        response_daily_last_claim = now_ms
                        log_daily_reward = daily_reward

                if pending_quest_bonus:
                    fresh_quest_bonus_date = fresh_sv.get('questBonusDate') or ''
                    today_str = time.strftime('%Y-%m-%d', time.gmtime())
                    if fresh_quest_bonus_date == today_str:
                        if not bonus_rejected_counted['quest']:
                            rejected += 1
                            bonus_rejected_counted['quest'] = True
                    else:
                        # cur_loc, не mult — та же причина, что у daily_bonus выше.
                        quest_reward = round(QUEST_BONUS_BASE * LOCATION_MULT.get(cur_loc, 1) * 100) / 100
                        coins = round((coins + quest_reward) * 100) / 100
                        total_earned = round((total_earned + quest_reward) * 100) / 100
                        bonus_fields['questBonusDate'] = today_str
                        log_quest_reward = quest_reward
                        quest_bonus_granted = True

                if pending_comeback_bonus:
                    fresh_comeback_claimed_at = fresh_sv.get('comebackClaimedAt') or 0
                    fresh_last_seen_before = fresh_sv.get('lastSeen') or now_ms
                    days_away = max(0, (now_ms - fresh_last_seen_before) / 86400000)
                    if fresh_comeback_claimed_at and fresh_comeback_claimed_at >= fresh_last_seen_before:
                        if not bonus_rejected_counted['comeback']:
                            rejected += 1
                            bonus_rejected_counted['comeback'] = True
                    elif days_away >= 3:
                        comeback_reward = 1000 if days_away >= 14 else (500 if days_away >= 7 else 200)
                        coins = round((coins + comeback_reward) * 100) / 100
                        total_earned = round((total_earned + comeback_reward) * 100) / 100
                        bonus_fields['comebackClaimedAt'] = now_ms
                        log_comeback_reward = comeback_reward
                    elif not bonus_rejected_counted['comeback']:
                        rejected += 1
                        bonus_rejected_counted['comeback'] = True

                save_headers = {"If-Match": setag} if setag else {}
                # Firebase REST API поддерживает If-Match ТОЛЬКО с PUT, не с PATCH (PATCH с
                # If-Match всегда возвращает 400 "not supported") — из-за этого предыдущая
                # версия этого фикса вообще ничего не сохраняла (код не проверял статус
                # ответа, принимал любой не-412 за успех). Поэтому PUT — а раз PUT заменяет
                # ВЕСЬ узел целиком, а не сливает частично, как PATCH, сначала мёржим наши
                # изменения поверх свежепрочитанного fresh_sv на стороне Python, чтобы не
                # стереть остальные поля сейва (транспорт, кухню, рефералку и т.д.).
                merged = dict(fresh_sv)
                # upgLevels сливаем ПО МАКСИМУМУ уровня, а не перезаписываем целиком нашим
                # снимком из начала запроса — иначе конкурентный запрос (например, другая
                # покупка апгрейда в параллельной вкладке/повторе сети) мог откатить уже
                # купленный уровень обратно, пока сам баланс монет уже был защищён и
                # оставался списанным. Подтверждённый случай: @Alexander5551 — 60,000
                # монет списались и остались списанными, а купленный 5й уровень удочки
                # откатился обратно на 4й. Уровни апгрейдов только растут, поэтому "взять
                # максимум" всегда безопасно и корректно объединяет два параллельных
                # изменения, а не выбирает случайно то, что записалось последним.
                merged_upg = {lk: dict(lv) for lk, lv in (fresh_sv.get('upgLevels') or {}).items() if isinstance(lv, dict)}
                for loc_k, lv in upg_levels.items():
                    if not isinstance(lv, dict):
                        continue
                    orig_lv = orig_upg_levels.get(loc_k, {})
                    for upg_k, final_level in lv.items():
                        if final_level != orig_lv.get(upg_k):
                            if loc_k not in merged_upg:
                                merged_upg[loc_k] = {}
                            cur_fresh_level = merged_upg[loc_k].get(upg_k, 0)
                            merged_upg[loc_k][upg_k] = max(cur_fresh_level, final_level)
                # Значок "Миллионер" — пиковый баланс НА РУКАХ (не "Заработано"), поэтому
                # нельзя просто расти вместе с coins: баланс может и падать (траты). Храним
                # отдельно максимум когда-либо достигнутого coins, растёт только вверх —
                # у новых игроков peakCoins отсутствует, бутстрапится текущим балансом без
                # задней даты (18.11).
                fresh_peak_coins = float(fresh_sv.get('peakCoins', 0) or 0)
                new_peak_coins = max(fresh_peak_coins, coins)
                # Событие дня выхода GTA 6 (19.11.2026, разовое) — 1000 рыб ИМЕННО в этот день.
                # Бутстрап той же схемой, что и везде: baseline = улов ДО catches этого запроса
                # (fresh_sv.get('caught'), не итоговый caught), чтобы ловли из ЭТОГО же запроса
                # тоже засчитывались, а не терялись при первом же действии после начала события.
                gta6_fields = {}
                if EVENT_GTA6_START_MS <= now_ms < EVENT_GTA6_END_MS:
                    fresh_gta6_baseline = fresh_sv.get('gta6Baseline')
                    if fresh_gta6_baseline is None:
                        fresh_gta6_baseline = float(fresh_sv.get('caught', 0) or 0)
                        gta6_fields['gta6Baseline'] = fresh_gta6_baseline
                    if caught - fresh_gta6_baseline >= EVENT_GTA6_CATCH_GOAL:
                        log_gta6_won = True
                # Событие "Полгода FishFarm" (16.12.2026, разовое) — 3000 рыб ИМЕННО в этот день.
                # Та же схема бутстрапа, что и у GTA6 выше.
                halfyear_fields = {}
                if EVENT_HALFYEAR_START_MS <= now_ms < EVENT_HALFYEAR_END_MS:
                    fresh_halfyear_baseline = fresh_sv.get('halfyearBaseline')
                    if fresh_halfyear_baseline is None:
                        fresh_halfyear_baseline = float(fresh_sv.get('caught', 0) or 0)
                        halfyear_fields['halfyearBaseline'] = fresh_halfyear_baseline
                    if caught - fresh_halfyear_baseline >= EVENT_HALFYEAR_CATCH_GOAL:
                        log_halfyear_won = True
                # Новогоднее событие (31.12.2026, разовое) — 3000 рыб ИМЕННО в этот день.
                # Та же схема бутстрапа, что и у GTA6/halfyear выше.
                newyear2027_fields = {}
                if EVENT_NEWYEAR2027_START_MS <= now_ms < EVENT_NEWYEAR2027_END_MS:
                    fresh_newyear2027_baseline = fresh_sv.get('newyear2027Baseline')
                    if fresh_newyear2027_baseline is None:
                        fresh_newyear2027_baseline = float(fresh_sv.get('caught', 0) or 0)
                        newyear2027_fields['newyear2027Baseline'] = fresh_newyear2027_baseline
                    if caught - fresh_newyear2027_baseline >= EVENT_NEWYEAR2027_CATCH_GOAL:
                        log_newyear2027_won = True
                merged.update({
                    "coins": coins,
                    "caught": caught,
                    "totalEarned": total_earned,
                    "unsoldCaught": unsold,
                    "spentSinceSync": spent_since_sync,
                    "energy": round(energy * 100) / 100,
                    "lastEnergyUpdate": now_ms,
                    "lastSeen": now_ms,
                    "upgLevels": merged_upg,
                    "deposits": deposits,
                    "loc": cur_loc,  # теперь пишет только сервер (см. switch_loc) — не клиент напрямую
                    "peakCoins": new_peak_coins,
                    "kitchenSalting": kitchen_salting,
                    "kitchenCutting": kitchen_cutting,
                    "kitchenDrying": kitchen_drying,
                    "kitchenPacking": kitchen_packing,
                    "driedStock": dried_stock,
                    "filetStock": filet_stock,
                    "saltByLoc": salt_by_loc,
                    "knifeByLoc": knife_by_loc,
                    **gta6_fields,
                    **halfyear_fields,
                    **newyear2027_fields,
                    **other_fields,
                    **bonus_fields
                })
                # Билеты — от СВЕЖЕГО сейва на каждой попытке: лотерея и бонус клана могли
                # параллельно добавить билет. Если билетов не хватает — тратим сколько есть.
                fresh_tickets = int(fresh_sv.get('truckTickets') or 0)
                used_now = min(truck_tickets_used, max(0, fresh_tickets))
                if used_now:
                    merged['truckTickets'] = fresh_tickets - used_now
                    merged['truckRentalUntil'] = max(now_ms, truck_rental_until(fresh_sv, now_ms)) + used_now * TRUCK_RENTAL_MS
                fresh_delivery_tickets = int(fresh_sv.get('deliveryTickets') or 0)
                delivery_used_now = min(delivery_tickets_used, max(0, fresh_delivery_tickets))
                if delivery_used_now:
                    merged['deliveryTickets'] = fresh_delivery_tickets - delivery_used_now
                if purchased_coins_delta:
                    merged['purchasedCoins'] = round(float(fresh_sv.get('purchasedCoins') or 0) + purchased_coins_delta, 2)
                    merged['purchasedStars'] = int(fresh_sv.get('purchasedStars') or 0) + purchased_stars_delta
                response_truck = {'truckTickets': int(merged.get('truckTickets') or 0),
                                  'truckRentalUntil': truck_rental_until(merged, now_ms),
                                  'deliveryTickets': int(merged.get('deliveryTickets') or 0)}
                async with session.put(saves_url, json=merged, headers=save_headers) as sput:
                    if sput.status == 412:
                        continue  # кто-то записал раньше нас — перечитываем свежий баланс и повторяем
                    if sput.status not in (200, 204):
                        raise RuntimeError(f"saves PUT failed: {sput.status} {await sput.text()}")
                    break

            # Таблица лидеров — теперь пишется СЕРВЕРОМ из уже провалидированных coins/
            # caught/totalEarned, а не клиентом напрямую в Firebase. Раньше клиент писал
            # это сам (свой firebaseDB.ref('leaderboard/'+pid).set(...) в index.html) с
            # троттлингом в 60с И только пока вкладка активна на переднем плане — из-за
            # этого лидерборд мог отставать от реального баланса на произвольное время
            # (например, если игрок свернул приложение). Плюс это был прямой клиентский
            # write в публичный путь — теоретически можно было подправить значения в
            # консоли браузера перед отправкой и накрутить себе позицию без реальной игры.
            # Теперь: пишем на каждый /actions-запрос, значения уже посчитаны сервером —
            # отставания и подмены больше нет. username/firstName берём из Telegram
            # initData (тоже подписано и проверено, не из тела запроса от игрока).
            # PATCH — частичное слияние, не трогает поля, которые пишет только клиент
            # (num, playerName — их присвоение самим себе не даёт денежного профита).
            premium_until = 0
            try:
                async with session.get(f"{base}/premium/{pid}.json{FB_AUTH}") as presp:
                    premium_until = await presp.json()
                    if not isinstance(premium_until, (int, float)):
                        premium_until = 0
            except Exception:
                premium_until = 0  # сбой чтения premium — не должен блокировать запись в лидерборд ниже
            await tournament_baseline_ensure(session, base, pid, te_before_request)
            lb_coins, lb_caught, lb_total_earned = round(coins), caught, round(total_earned)
            try:
                # Защита от отката назад (10.12) — у игроков с параллельными запросами
                # (см. "⚠️ ПАРАЛЛЕЛЬНЫЙ ЗАПРОС" в /actionlog) эта запись ничем не защищена
                # от гонки: два /actions могут посчитать СВОИ (оба честных) caught/totalEarned
                # и отправить PATCH почти одновременно — тот, что реально дошёл до Firebase
                # ПОЗЖЕ по сети, перезаписывает более новое и большее значение более старым
                # и меньшим. Для живого счёта клановых битв (_tournament_live_catches читает
                # именно это поле) это выглядит как "пропавший улов" (повод — @mapitom, 11.12:
                # поймал 1500, в битве 1448). saves/{pid} защищён ETag-ретраями и никогда не
                # откатывается — здесь же просто не даём записать caught/totalEarned МЕНЬШЕ
                # уже лежащего в leaderboard. coins сюда НЕ включаем — в отличие от caught/
                # totalEarned, монеты на руках законно уменьшаются (траты), max() держал бы
                # старый пик вечно (баг найден 13.12 — @mapitom видел в игре 301k, а /players
                # показывал исторические 587k).
                async with session.get(f"{base}/leaderboard/{pid}.json{FB_AUTH}") as lr:
                    lb_cur = await lr.json() if lr.status == 200 else None
                if isinstance(lb_cur, dict):
                    lb_caught = max(lb_caught, float(lb_cur.get('caught', 0) or 0))
                    lb_total_earned = max(lb_total_earned, float(lb_cur.get('totalEarned', 0) or 0))
                await session.patch(f"{base}/leaderboard/{pid}.json{FB_AUTH}", json={
                    "coins": round(lb_coins),
                    "caught": lb_caught,
                    "totalEarned": round(lb_total_earned),
                    "loc": cur_loc,
                    "ts": now_ms,
                    "userId": real_user_id,
                    "username": tg_user.get('username') or '',
                    "firstName": tg_user.get('first_name') or '',
                    "premiumUntil": premium_until,
                    "purchasedCoins": round(float(merged.get('purchasedCoins') or 0)),  # для /audit
                    "nftCount": log_nft_count,  # дубликат saves/{pid}/nftCount — чтобы /players не читал saves каждого игрока
                })
            except Exception:
                pass  # лидерборд не должен ронять сам запрос игрока
            if caught > caught_before_request:
                await _bf_track_catch(session, base, pid)

            # Значки за достижения (Этап 1) — только после успешной записи сейва, на
            # финальных значениях caught/totalEarned/ulocs. fisher/rich/traveler проверяем
            # по факту пересечения порога за ЭТОТ запрос (дёшево, без лишних чтений) —
            # сам award_badge читает/пишет только маленький узел badges/{pid}/{id}, а не
            # saves/leaderboard. badge_counter_deltas — см. комментарии у мест накопления.
            new_badges = []
            try:
                if _any_lap_crossed(caught_before_request, caught, BADGE_DEFS['fisher']['thresholds']):
                    new_badges += await update_badge_laps(pid, 'fisher', caught, now_ms)
                if _any_lap_crossed(total_earned_before_request, total_earned, BADGE_DEFS['rich']['thresholds']):
                    new_badges += await update_badge_laps(pid, 'rich', total_earned, now_ms)
                if ulocs_changed:
                    tt = max(0, len(merged.get('ulocs') or []) - 1)
                    if tt:
                        r = await award_badge(pid, 'traveler', tt, now_ms)
                        if r:
                            new_badges.append(r)
                if new_peak_coins >= BADGE_DEFS['millionaire']['thresholds'][0]:
                    mt = _badge_tier_for(new_peak_coins, BADGE_DEFS['millionaire']['thresholds'])
                    if mt:
                        r = await award_badge(pid, 'millionaire', mt, now_ms)
                        if r:
                            new_badges.append(r)
                if log_gta6_won:
                    r = await award_named_badge(pid, 'event_gta6', 'gta6_2026_11_19', {}, now_ms)
                    if r:
                        new_badges.append(r)
                        try:
                            await bot.send_message(real_user_id,
                                "🎉 Поймано 1000 рыб за день выхода GTA 6! Эксклюзивная NFT добавлена в очередь на чеканку 🖼")
                        except Exception:
                            pass
                        if ADMIN_ID:
                            try:
                                await bot.send_message(ADMIN_ID, f"🎮 Событие GTA 6: ID {real_user_id} поймал 1000 рыб за день! В очереди — /nftqueue.")
                            except Exception:
                                pass
                if log_halfyear_won:
                    r = await award_named_badge(pid, 'event_halfyear', 'halfyear_2026_12_16', {}, now_ms)
                    if r:
                        new_badges.append(r)
                        try:
                            await bot.send_message(real_user_id,
                                "🎉 Поймано 3000 рыб в день Полугода FishFarm! Эксклюзивная юбилейная NFT добавлена в очередь на чеканку 🖼")
                        except Exception:
                            pass
                        if ADMIN_ID:
                            try:
                                await bot.send_message(ADMIN_ID, f"🎂 Событие «Полгода FishFarm»: ID {real_user_id} поймал 3000 рыб за день! В очереди — /nftqueue.")
                            except Exception:
                                pass
                if log_newyear2027_won:
                    r = await award_named_badge(pid, 'event_newyear2027', 'newyear2027_2026_12_31', {}, now_ms)
                    if r:
                        new_badges.append(r)
                        try:
                            await bot.send_message(real_user_id,
                                "🎉🎄 Поймано 3000 рыб в новогоднюю ночь! Эксклюзивная новогодняя NFT добавлена в очередь на чеканку 🖼")
                        except Exception:
                            pass
                        if ADMIN_ID:
                            try:
                                await bot.send_message(ADMIN_ID, f"🎄 Новогоднее событие: ID {real_user_id} поймал 3000 рыб за день! В очереди — /nftqueue.")
                            except Exception:
                                pass
                if quest_bonus_granted:
                    badge_counter_deltas['dailyAll5'] = badge_counter_deltas.get('dailyAll5', 0) + 1
                if log_deposit_closures:
                    badge_counter_deltas['deposits'] = badge_counter_deltas.get('deposits', 0) + log_deposit_closures
                if badge_counter_deltas:
                    new_counts = await bump_badge_stats(pid, badge_counter_deltas)
                    new_badges += await check_counter_badges(pid, new_counts, now_ms)
                if sv_initial is None or not sv_initial:
                    r = await award_pioneer_badge(pid, now_ms)
                    if r:
                        new_badges.append(r)
            except Exception as e:
                print(f"[badges] {pid}: {e}")

            # Опыт клану за улов — уже после успешной записи сейва, чтобы не начислить за
            # улов, который так и не сохранился. Не пишем в Firebase на каждый запрос —
            # копим в памяти, clan_fish_flush_loop сбрасывает раз в CLAN_FISH_FLUSH_SEC.
            if clan_fish_xp > 0 and clan_ctx['member']:
                queue_clan_fish_xp(clan_ctx['clanId'], pid, clan_fish_xp, now_ms)

            # Диагностический лог для поиска гонки записи (несколько параллельных /actions
            # читают один и тот же стартовый баланс и перезаписывают друг друга — см. жалобы
            # игроков на "пропадающие" монеты). Ничего не решает сам по себе, только даёт
            # возможность УВИДЕТЬ два запроса с почти одинаковым временем и понять, что один
            # из них перезаписал результат другого. Хранится по 200 последних записей на
            # игрока (list-like push через уникальный ключ Firebase), не влияет на игровую
            # логику и не может провалить запрос — обёрнуто в отдельный try.
            try:
                log_entry = {
                    "ts": now_ms,
                    "coins_before": round(save_base_coins * 100) / 100,
                    "coins_after": coins,
                    "n_actions": len(actions)
                }
                summary = summarize_actions_for_log(actions, coins - save_base_coins) or []
                # claim_bonuses по себе ничего не объясняет в /actionlog (см. жалобу Sasha:
                # "было 40 → стало 15,609" без единого намёка на источник) — сумма может
                # прийти из ref_bonuses (10% с вывода USDT реферала, знаем ОТ КОГО) и/или
                # pending_rewards (напр. /addcoins, знаем ключ узла). Расписываем прямо
                # здесь, независимо от общего порога в 10,000 у summarize_actions_for_log —
                # для claim прозрачность важна и на небольших суммах тоже.
                if claim_result and claim_result.get('details'):
                    summary = [s for s in summary if not s.startswith('claim_bonuses')]
                    for d in claim_result['details']:
                        amt = d.get('amount', 0) or 0
                        if d.get('type') == 'ref':
                            summary.append(f"🎁 claim +{amt:,.0f} — реф.бонус от {d.get('from', '?')}")
                        else:
                            summary.append(f"🎁 claim +{amt:,.0f} — {d.get('source', '?')}")
                # Та же проблема, что решили выше для claim_bonuses — у daily_bonus/quest_bonus/
                # comeback_bonus родовая метка ("comeback_bonus") ничего не говорит о сумме, а
                # главное, та же пачка почти всегда тихо довозит ЕЩЁ и накопленный офлайн-
                # автодоход/проценты по вкладам (fresh_auto_earned/interest выше, считаются на
                # КАЖДОМ /actions, а не только при этих бонусах) — из-за чего одна строка
                # "comeback_bonus" в логе могла означать и +500, и +32,586 разом, без разбивки
                # (жалоба Sasha: "нихрена не понимаю??????", реальный случай — игрок 8568819489).
                # Убираем родовые метки, пишем реально зачисленные суммы по каждому источнику
                # отдельно — бонус и автодоход/вклад больше никогда не сливаются в одну строку.
                summary = [s for s in summary if not (s == 'daily_bonus' or s.startswith('daily_bonus x')
                                                       or s == 'quest_bonus' or s.startswith('quest_bonus x')
                                                       or s == 'comeback_bonus' or s.startswith('comeback_bonus x'))]
                if log_daily_reward > 0:
                    summary.append(f"🎁 daily_bonus +{log_daily_reward:,.0f}")
                if log_quest_reward > 0:
                    summary.append(f"📋 quest_bonus +{log_quest_reward:,.0f}")
                if log_comeback_reward > 0:
                    summary.append(f"🔁 comeback_bonus +{log_comeback_reward:,.0f}")
                if log_auto_earned > 0:
                    summary.append(f"💤 офлайн-автодоход +{log_auto_earned:,.0f}")
                if log_deposit_interest > 0:
                    summary.append(f"🏦 вклад: проценты +{log_deposit_interest:,.0f}")
                if summary:
                    log_entry["details"] = summary
                await session.post(f"{base}/action_logs/{pid}.json{FB_AUTH}", json=log_entry)
            except Exception:
                pass
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    return web.json_response({
        'ok': True,
        'coins': coins,
        'caught': caught,
        'totalEarned': total_earned,
        'upgLevels': upg_levels,
        'energy': round(energy * 100) / 100,
        'unsoldCaught': round(unsold * 100) / 100,
        'deposits': deposits,
        'dailyDay': response_daily_day,
        'dailyLastClaim': response_daily_last_claim,
        'rejected': rejected,
        'rejectedEnergy': rejected_energy,
        'claimed': claim_result,
        'rare': rare_fish_public(now_ms),
        'ulocs': list(ulocs),  # 26.10: игра сверяет открытые локации (см. applyActionsResult)
        'ufish': ufish,  # 18.12: тот же принцип для открытых видов рыб (см. syncUnlockedFish)
        'boosts': boosts,  # 18.12: тот же принцип для активных бустеров (см. syncBoosts)
        'unlockedTransports': unlocked_transports,  # 18.11: тот же принцип для транспорта — раньше
        # отдавался клиенту только ПРИ ПОКУПКЕ (transport_changed), и если локальная копия клиента
        # расходилась с сервером (например, старое сохранение/сбой синка) — купленные транспорты
        # молча "пропадали" с экрана насовсем, без способа исправиться самостоятельно (повод —
        # @upasigospod, 18.11: сервер честно хранил ["bike","moped","car"], а на экране — один bike).
        # Только список купленных — ВЫБРАННЫЙ транспорт (current_transport) сюда намеренно не
        # включаем: его переключение (selectTransport) идёт мимо /actions, прямой записью клиента
        # в Firebase, и этот ответ может нести устаревший снимок с начала запроса — если его
        # слепо применять, можно откатить игроку только что сделанный выбор транспорта.
        'newBadges': new_badges,  # [{'id':'fisher','tier':2}, ...] — новые значки за этот запрос, для уведомления
        'nftEarned': log_nft_earned,  # сколько начислено от NFT именно в этом запросе — для уведомления (17.11)
        'nftCount': log_nft_count,    # сколько NFT сейчас на привязанном кошельке — для карточки в Настройках
        'nftPerDay': round(nft_daily_income(log_nft_count, log_nft_special) * 1000) / 1000,  # точная оценка
        # (24.11) — учитывает особые тарифы (NFT_INCOME_RATE_OVERRIDES), а не плоскую клиентскую
        # прикидку; клиент использует это значение, если оно пришло, иначе считает сам по старинке.
        # Кухня (31.12/01.01) — теперь сервер отдаёт партии и готовый запас, игра только
        # отображает (см. renderKitchen/kitchen* в index.html) и шлёт kitchen_start/advance/collect.
        'kitchenSalting': kitchen_salting,
        'kitchenCutting': kitchen_cutting,
        'kitchenDrying': kitchen_drying,
        'kitchenPacking': kitchen_packing,
        'driedStock': dried_stock,
        'filetStock': filet_stock,
        'saltByLoc': salt_by_loc,
        'knifeByLoc': knife_by_loc,
        'kitchenSpoiled': kitchen_spoiled_count,  # сколько партий засолки/разделки испортилось в этом запросе — для уведомления
        **response_truck
    }, headers=CORS)


_SYNC_CLAIM_LOGGED = {}  # pid -> когда последний раз записали «игра заявила больше, чем есть»
_SYNC_LAST_RESPONSE = {}  # pid -> (ts, ответ) — антиспам /sync, см. SYNC_MIN_INTERVAL_MS
SYNC_MIN_INTERVAL_MS = 5000


async def sync_state(request):
    """
    Возвращает серверное состояние игрока (coins/caught/totalEarned, энергию с регеном
    по времени) и забирает зависшую в эскроу доставку. Ничего из присланного игрой НЕ
    записывает (с 07.10.2026) — см. комментарий в теле функции. Подозрительно большие
    заявки пишет в action_logs и suspicious_actions (для /scanexploits).
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user_id = json.loads(verified.get('user', '{}')).get('id')
    except Exception:
        real_user_id = None
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    if await user_is_banned(real_user_id):
        return banned_response()

    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pid = f"tg_{real_user_id}"

    _ONLINE_SEEN[pid] = int(time_module.time() * 1000)  # для online_count
    try:
        req_coins = float(data.get('coins', 0) or 0)  # только для поиска подозрительных заявок
        req_caught = int(data.get('caught', 0) or 0)
    except (TypeError, ValueError):
        return web.json_response({'error': 'invalid payload'}, status=400, headers=CORS)

    now_ms = int(time.time() * 1000)
    # Не чаще раза в 5 с на игрока: в ответ на спам отдаём прошлый ответ без единого
    # обращения к Firebase (подтверждено /traffic 07.10: ~1.5 /sync в секунду от скрипта).
    cached = _SYNC_LAST_RESPONSE.get(pid)
    if cached and now_ms - cached[0] < SYNC_MIN_INTERVAL_MS:
        return web.json_response(cached[1], headers=CORS)

    # Сохранение целиком не читаем — у активных игроков оно десятки-сотни КБ (список
    # живой рыбы и т.п.), а здесь нужны только несколько полей: читаем их по одному,
    # параллельно (каждое — несколько байт). shallow=true НЕ подходит: Firebase в нём
    # отдаёт вместо значений просто true (ошибка 07.10 — игре уходило «1 монета»).
    # Подтверждено /traffic 07.10: чтения saves/{pid} давали 98.7% трафика бота.
    sync_fields = ('coins', 'caught', 'totalEarned', 'energy', 'lastEnergyUpdate', 'clanId', 'ulocs')
    try:
        async with aiohttp.ClientSession() as session:
            async def _field(name):
                async with session.get(f"{base}/saves/{pid}/{name}.json{FB_AUTH}") as resp:
                    return name, await resp.json()
            prev = {k: v for k, v in await asyncio.gather(*[_field(f) for f in sync_fields]) if v is not None}
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    # /sync больше НИЧЕГО не прибавляет из того, что прислала игра (решение 07.10.2026).
    # Раньше прирост coins/caught/totalEarned принимался до «потолка» compute_earning_ceiling
    # с запасом 200 монет/мин на доставки и бонусы — но все эти доходы давно считает
    # сервер в /actions, и запас стал бесплатными деньгами для скрипта, который спамит
    # /sync (ID 5713442885: ~1000 монет/мин, 198к «заработано» при 434 пойманных рыбах).
    # Энергию тоже принимали от игры — это давало бесконечную рыбалку. Теперь: монеты,
    # улов и «заработано» — только серверные; энергия — серверная с регеном по времени.
    # Автодоход/офлайн-доход начисляет /actions (игра раз в несколько минут шлёт 'ping').
    final_coins = round(float(prev.get('coins', 0) or 0) * 100) / 100
    final_caught = int(prev.get('caught', 0) or 0)
    final_total_earned = round(float(prev.get('totalEarned', 0) or 0) * 100) / 100

    is_prem = await is_premium(real_user_id)
    try:
        async with aiohttp.ClientSession() as session:
            clan_ctx = await clan_bonus_ctx(session, base, pid, prev)
    except Exception:
        clan_ctx = await clan_bonus_ctx(None, base, pid, {})
    max_energy = (150 if is_prem else 100) + clan_ctx['bonuses']['maxEnergy']
    last_energy_update = prev.get('lastEnergyUpdate') or now_ms
    stored_energy = float(prev.get('energy', max_energy) if prev.get('energy') is not None else max_energy)
    final_energy = round(energy_now(stored_energy, (now_ms - last_energy_update) / 1000, max_energy) * 100) / 100

    # Игра прислала намного больше, чем есть на сервере, — честная игра так не делает
    # (у честного клиента разница — минуты автодохода). Пишем в журнал и в
    # suspicious_actions для /scanexploits, не чаще раза в 10 минут на игрока.
    claim_coins = req_coins - final_coins
    claim_caught = req_caught - final_caught
    if (claim_coins > 20000 or claim_caught > 1000) and now_ms - _SYNC_CLAIM_LOGGED.get(pid, 0) > 600000:
        _SYNC_CLAIM_LOGGED[pid] = now_ms
        try:
            async with aiohttp.ClientSession() as session:
                await session.post(f"{base}/action_logs/{pid}.json{FB_AUTH}", json={
                    "ts": now_ms, "coins_before": final_coins, "coins_after": final_coins, "n_actions": 1,
                    "src": "sync",
                    "details": [f"sync: игра заявила coins {req_coins:,.0f} / caught {req_caught:,} при серверных "
                                f"{final_coins:,.0f} / {final_caught:,} — не принято ⚠️ ПОДОЗРИТЕЛЬНО"]
                })
                url = f"{base}/suspicious_actions/{pid}.json{FB_AUTH}"
                async with session.get(url) as resp:
                    cur = await resp.json()
                cur = cur if isinstance(cur, dict) else {}
                await session.put(url, json={**cur, 'syncClaims': int(cur.get('syncClaims') or 0) + 1,
                                             'firstTs': cur.get('firstTs') or now_ms, 'lastTs': now_ms})
        except Exception as e:
            print(f"sync claim log {pid}: {e}")

    # Подстраховка от "потерянной" доставки (см. sweep_stale_escrow) — если деньги в
    # эскроу зависли дольше физически возможного времени доставки, забираем их сейчас,
    # НЕ дожидаясь клиентского collect_delivery.
    swept = 0.0
    swept_a = swept_b = False
    try:
        async with aiohttp.ClientSession() as sweep_session:
            swept, swept_a, swept_b = await sweep_stale_escrow(sweep_session, base, pid, now_ms)
    except Exception:
        swept = 0.0
    if swept > 0:
        # Подтверждённые сервером деньги, просто застрявшие в эскроу. Не пишем coins
        # напрямую (это гонялось бы с /actions), а кладём в pending_rewards — игра заберёт
        # через claim_bonuses (в coins и totalEarned, как обычную продажу).
        try:
            async with aiohttp.ClientSession() as session:
                await session.put(f"{base}/pending_rewards/{pid}/escrow_sweep_{now_ms}.json{FB_AUTH}",
                                  json=round(swept * 100) / 100)
                await session.post(f"{base}/action_logs/{pid}.json{FB_AUTH}", json={
                    "ts": now_ms, "coins_before": final_coins, "coins_after": final_coins, "n_actions": 1,
                    "src": "sync",
                    "details": [f"📦 забрана зависшая доставка: +{swept:,.0f} (escrow lost>{ESCROW_SWEEP_MS//3600000}ч) "
                                f"— в pending_rewards, придёт через claim_bonuses"]
                })
        except Exception as e:
            await _alert_payment_fulfillment_failed(real_user_id, "Зависшая доставка",
                                                    detail=f"забрали из эскроу {swept}, но не записали в pending_rewards: {e}")

    result = {
        'ok': True,
        'coins': final_coins,
        'caught': final_caught,
        'totalEarned': final_total_earned,
        'energy': final_energy,
        'clamped': False,
        'swept': swept,
        'sweptA': swept_a,
        'sweptB': swept_b
    }
    # В кэш для антиспама — без swept, чтобы повтор не показал «забрали доставку» дважды.
    _SYNC_LAST_RESPONSE[pid] = (now_ms, {**result, 'swept': 0.0, 'sweptA': False, 'sweptB': False})
    if len(_SYNC_LAST_RESPONSE) > 20000:
        for k in [k for k, v in _SYNC_LAST_RESPONSE.items() if now_ms - v[0] > SYNC_MIN_INTERVAL_MS]:
            _SYNC_LAST_RESPONSE.pop(k, None)
    return web.json_response(result, headers=CORS)


async def broadcast_jackpot_win(username, amount, user_id=None):
    """
    Оповещает вас лично и рассылает всем игрокам объявление о выигрыше джекпота.
    Сброс самого джекпота на 50 делает вызывающий код (apply_lottery_prize) —
    эта функция только оповещает, не трогает Firebase-джекпот.
    """
    text = (
        f"🎰⭐ ДЖЕКПОТ ВЫИГРАН!\n\n"
        f"@{username} сорвал(а) джекпот и забрал(а) {amount:,}⭐ Stars в лотерее FishFarm! 🎉\n\n"
        f"Крути колесо и попробуй свою удачу!"
    )
    if ADMIN_ID:
        try:
            await bot.send_message(
                ADMIN_ID,
                f"🎰⭐ ДЖЕКПОТ ВЫИГРАН!\n👤 @{username}\n💰 {amount:,}⭐ Stars\n\nНужно отправить звёзды вручную."
            )
        except Exception:
            pass
    await notify_star_payout(user_id, f"@{username}", amount, "🎰 ДЖЕКПОТ")

    await log_finance('expense', 'jackpot', amount * STAR_TO_USD, note=f"джекпот — @{username}", stars=amount)

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                players = await resp.json()
    except Exception:
        return 0
    if not players:
        return 0

    keyboard = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
    ]])
    sent = 0
    for v in players.values():
        user_id = v.get('userId')
        if not user_id:
            continue
        try:
            await bot.send_message(user_id, text, reply_markup=keyboard)
            sent += 1
        except Exception:
            pass
        await asyncio.sleep(0.05)
    return sent


@dp.message(CommandStart())
async def start(message: types.Message):
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=t(message.from_user, "🎣 Играть", "🎣 Play"), web_app=WebAppInfo(url=GAME_URL))],
        [InlineKeyboardButton(text=t(message.from_user, "💬 Чат игроков", "💬 Player chat"), url="https://t.me/+cLBHDCmOkaA3NWQy")]
    ])
    await message.answer(
        t(message.from_user,
            "🐟 <b>Добро пожаловать в FishFarm!</b> 🎣\n\n"
            "Здесь можно:\n"
            "🎣 Ловить рыбу тапами — чем круче удочка, тем больше монет за улов\n"
            "🌍 Открывать локации от Пруда до Космоса — каждая выгоднее прошлой\n"
            "📦 Продавать улов на рынке (свежий, вяленый или филе) и нанимать водителя, чтобы возить рыбу, пока ты занят\n"
            "🎰 Крутить лотерею и ловить джекпот в Stars ⭐\n"
            "🏦 Обменивать монеты на USDT (TON) в Банке\n"
            "🏆 Участвовать в турнирах недели с призами в Stars\n"
            "👥 Приглашать друзей — бонусы обоим\n"
            "💬 Общаться с другими игроками в чате\n\n"
            "Жми кнопку и закидывай удочку! 👇",
            "🐟 <b>Welcome to FishFarm!</b> 🎣\n\n"
            "Here you can:\n"
            "🎣 Catch fish by tapping — the better your rod, the more coins per catch\n"
            "🌍 Unlock locations from the Pond to Space — each more rewarding than the last\n"
            "📦 Sell your catch at the market (fresh, dried, or filet) and hire a driver to carry fish while you're busy\n"
            "🎰 Spin the lottery and win the jackpot in Stars ⭐\n"
            "🏦 Exchange coins for USDT (TON) at the Bank\n"
            "🏆 Join weekly tournaments with Stars prizes\n"
            "👥 Invite friends — bonuses for both\n"
            "💬 Chat with other players\n\n"
            "Tap the button and cast your rod! 👇"),
        parse_mode="HTML",
        reply_markup=keyboard
    )

    user = message.from_user
    user_id = str(user.id)

    # Обрабатываем реферальную ссылку (нужно определить ref_arg ДО уведомления админу,
    # чтобы сразу видеть в самом уведомлении, долетел ли параметр ?start=... вообще —
    # это помогает диагностировать случаи, когда трекинг-ссылка теряет параметр где-то
    # на стороне рекламной площадки/редиректа ещё до того, как Telegram передаст его боту).
    args = message.text.split() if message.text else []
    ref_arg = args[1] if len(args) > 1 else ''

    is_new_player = False
    # Уведомляем админа о НОВОМ игроке — только если он правда жмёт /start впервые
    if ADMIN_ID and user.id != ADMIN_ID:
        import aiohttp
        base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
        is_new = True
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/known_starts/{user_id}.json{FB_AUTH}") as resp:
                    already_known = await resp.json()
                if already_known:
                    is_new = False
                else:
                    await session.put(f"{base}/known_starts/{user_id}.json{FB_AUTH}", json={
                        "registered_at": int(time_module.time() * 1000),
                        "username": user.username or ""
                    })
        except Exception:
            pass  # если Firebase недоступен — на всякий случай считаем новым, лучше лишнее уведомление чем пропуск

        is_new_player = is_new
        if is_new:
            name = f"@{user.username}" if user.username else (user.first_name or 'Без имени')
            param_line = f"🔗 Параметр старта: <code>{ref_arg}</code>" if ref_arg else "🔗 Параметр старта: (пусто — пришёл без ?start=)"
            try:
                await bot.send_message(
                    ADMIN_ID,
                    f"🆕 Новый игрок!\n👤 {name}\n🆔 {user.id}\n{param_line}",
                    parse_mode="HTML"
                )
            except Exception:
                pass

    if ref_arg.startswith('campaign_'):
        # Метка рекламного источника (?start=campaign_НАЗВАНИЕ) — отдельно от реферальной
        # системы, просто считает, сколько новых регистраций пришло с конкретной площадки.
        # С 09.10.2026: игрок закрепляется за ПЕРВОЙ кампанией, по которой пришёл (повторный клик
        # старого игрока по другой ссылке его не «переносит»), а все клики считаются отдельно.
        campaign_name = ref_arg[len('campaign_'):]
        if campaign_name and _re_traffic.fullmatch(r'[A-Za-z0-9_\-]{1,40}', campaign_name):
            import aiohttp, time
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            try:
                async with aiohttp.ClientSession() as session:
                    await session.patch(f"{base}/campaign_clicks.json{FB_AUTH}",
                                        json={campaign_name: {".sv": {"increment": 1}}})
                    async with session.get(f"{base}/campaign_of/{user_id}.json{FB_AUTH}") as r:
                        already = await r.json()
                    if not already:
                        now_c = int(time.time() * 1000)
                        await session.put(f"{base}/campaign_of/{user_id}.json{FB_AUTH}",
                                          json={'c': campaign_name, 'ts': now_c, 'new': bool(is_new_player)})
                        await session.put(f"{base}/campaign_sources/{campaign_name}/{user_id}.json{FB_AUTH}", json=now_c)
            except Exception as e:
                print(f"[campaign] {campaign_name} {user_id}: {e}")
        return

    if not ref_arg.startswith('ref_'):
        return

    referrer_id = ref_arg[4:]  # ID того кто пригласил
    if referrer_id == user_id:
        return  # нельзя пригласить самого себя

    import aiohttp
    try:
        base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"

        async with aiohttp.ClientSession() as session:
            # Проверяем что игрок новый (не использовал реферал раньше)
            async with session.get(f"{base}/referrals/used/{user_id}.json{FB_AUTH}") as resp:
                already_used = await resp.json()
            if already_used:
                return  # реферал уже был использован

            # Защита от циклических реферальных цепочек: A пригласил B, B пригласил A
            # (или длиннее: A→B→C→A) — идём вверх по цепочке рефереров от referrer_id
            # и проверяем, не встретится ли там user_id.
            chain_id = referrer_id
            for _ in range(15):  # разумный предел глубины цепочки
                if chain_id == user_id:
                    return  # цикл найден — регистрацию отклоняем молча
                async with session.get(f"{base}/referrals/used/{chain_id}.json{FB_AUTH}") as resp:
                    next_id = await resp.json()
                if not next_id:
                    break
                chain_id = str(next_id)

            # Сохраняем связь реферал → реферер
            await session.put(f"{base}/referrals/used/{user_id}.json{FB_AUTH}",
                              json=referrer_id)
            await session.put(f"{base}/referrals/by/{referrer_id}/{user_id}.json{FB_AUTH}",
                              json=True)

            # +100/+100 больше НЕ начисляются здесь сразу по /start — это и открывало
            # дорогу фермам ботов (создал аккаунт, тапнул /start по ссылке — уже профит,
            # без единого реального действия в игре). Награда теперь начисляется внутри
            # process_actions при ПЕРВОМ реальном улове реферала (см. блок в ветке 'catch':
            # ищи "первый улов в жизни" — там же и рефереру, и самому рефералу) — так
            # различаем живого игрока от пустого аккаунта.

        # Уведомляем реферера
        ref_name = f"@{user.username}" if user.username else (user.first_name or 'Новый игрок')
        try:
            await bot.send_message(
                int(referrer_id),
                f"🎉 По твоей ссылке пришёл {ref_name}!\n\n"
                f"🪙 Как только он поймает первую рыбку — вы оба получите по 100 монет!",
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                    InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
                ]])
            )
        except Exception:
            pass

    except Exception:
        pass


GIFT_BOOSTS = ('luckyRod', 'turboSpeed')  # подарочные бустеры: +50% к улову на 30 мин, ×2 скорость доставки на 1 ч


@dp.message(Command('revokebadge'))
async def revokebadge_command(message: types.Message):
    """Отобрать конкретный значок у игрока целиком (badges/{pid}/{badge_id} удаляется).
    Для нечестно нафармленных значков (см. /depositcheck, правка 18.11 про "Вкладчика").
    Без "да" — только показывает, что там сейчас (уровень/круги/статус NFT по уровням),
    НИЧЕГО не удаляет. ВАЖНО: если NFT по какому-то уровню уже 'minted' — удаление метки
    в Firebase не сжигает и не отзывает саму NFT в блокчейне (она уже у игрока на кошельке),
    об этом команда явно предупредит отдельной строкой — решать, что делать с ней, отдельно.
    Использование: /revokebadge @username deposit [да]"""
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 3:
        await message.answer("Использование: <code>/revokebadge @username badge_id</code>, затем "
                              "<code>/revokebadge @username badge_id да</code>", parse_mode="HTML")
        return
    target = args[1].lstrip('@')
    badge_id = args[2].lower()
    confirm = len(args) >= 4 and args[3].lower() in ('да', 'yes')
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            uid = None
            if target.isdigit():
                uid = target
            else:
                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as r:
                    lb = await r.json() or {}
                for v in (lb or {}).values():
                    if isinstance(v, dict) and str(v.get('username', '')).lower() == target.lower():
                        uid = str(v.get('userId'))
                        break
            if not uid:
                await message.answer(f"❌ Игрок {target} не найден.")
                return
            pid = f"tg_{uid}"
            url = f"{base}/badges/{pid}/{badge_id}.json{FB_AUTH}"
            async with session.get(url) as r:
                cur = await r.json()
            if not isinstance(cur, dict) or not cur.get('tier'):
                await message.answer(f"У {target} нет значка «{badge_id}» — нечего отбирать.")
                return
            tier = int(cur.get('tier') or 0)
            laps = cur.get('laps') if isinstance(cur.get('laps'), dict) else {}
            nft_map = cur.get('nft') if isinstance(cur.get('nft'), dict) else {}
            minted_tiers = [k for k, v in nft_map.items() if v == 'minted']
            ru_tier, _ = nft_tier_label(badge_id, tier)
            lines = [f"👤 {target} — значок «{badge_id}», уровень {tier} ({ru_tier})",
                     f"Круги: {laps or 'нет данных'}"]
            if minted_tiers:
                lines.append(f"⚠️ По уровням {minted_tiers} NFT уже ВЫЧЕКАНЕНА в блокчейне — "
                              f"удаление метки здесь её не отзывает, она уже на кошельке игрока.")
            # Для "накопительных" серий (update_badge_laps) сам значок — это только кэш
            # поверх счётчика в badge_stats/{pid}/{field}. Если стереть ТОЛЬКО значок,
            # а счётчик оставить как есть (у "Вкладчика" он уже дорос до 100+ от прокрутки),
            # значок тут же выдастся заново на первом же подходящем событии (например,
            # следующий честно дозревший вклад) — счётчик делится на порог и мгновенно
            # пересчитывает тот же уровень. Поэтому сбрасываем и его тоже (поймано вживую
            # 19.11 — "deposit" вернулся сам через минуты после отзыва).
            counter_field = next((f for f, b in _BADGE_COUNTER_TO_SERIES.items() if b == badge_id), None)
            if not confirm:
                if counter_field:
                    lines.append(f"(при отзыве счётчик badge_stats.{counter_field} тоже будет сброшен в 0)")
                lines.append(f"\nЧтобы отобрать по-настоящему: /revokebadge {target} {badge_id} да")
                await message.answer("\n".join(lines))
                return
            await session.delete(url)
            if counter_field:
                await session.delete(f"{base}/badge_stats/{pid}/{counter_field}.json{FB_AUTH}")
            await message.answer("✅ Значок «" + badge_id + "» у " + target + " отобран" +
                                  (f" (счётчик {counter_field} тоже сброшен)." if counter_field else ".") +
                                  (f"\n⚠️ Напоминаю: NFT по уровням {minted_tiers} всё ещё у него на кошельке." if minted_tiers else ""))
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('badgeraw'))
async def badgeraw_command(message: types.Message):
    """Диагностика: сырые данные одного значка одного игрока — /badgeraw ID значок.
    Нужна была разово (22.12), чтобы понять, почему «Везунчик» (jackpot) не попадал
    ни в /nftqueue (ждёт 'pending'), ни в /nftbackfill (ждёт отсутствие ключа) — то есть
    там лежит что-то третье в поле nft, что обе команды молча пропускают."""
    if message.from_user.id != ADMIN_ID:
        return
    parts = (message.text or '').split()
    if len(parts) < 3 or not parts[1].lstrip('@').isdigit():
        await message.answer("Использование: /badgeraw ID значок\nНапример: /badgeraw 1864536807 jackpot")
        return
    uid = parts[1].lstrip('@')
    badge_id = parts[2].lower()
    pid = f"tg_{uid}"
    import aiohttp
    import json as json_module
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/badges/{pid}/{badge_id}.json{FB_AUTH}") as r:
                data = await r.json()
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")
        return
    await message.answer(f"badges/{pid}/{badge_id}:\n<pre>{json_module.dumps(data, ensure_ascii=False, indent=2)}</pre>", parse_mode="HTML")


@dp.message(Command('badgeholders'))
async def badgeholders_command(message: types.Message):
    """Кто уже получил конкретный значок (и на каком уровне) — /badgeholders deposit.
    Читает badges.json целиком (один раз, как /badgesmigrate), фильтрует по badge_id.
    Для "накопительных" серий (update_badge_laps) показывает ещё laps — сколько раз
    пройден порог каждого уровня, это и есть РЕАЛЬНОЕ число засчитанных событий."""
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2:
        await message.answer("Использование: <code>/badgeholders deposit</code>\n"
                              "ID значков — см. BADGE_DEFS в коде.", parse_mode="HTML")
        return
    badge_id = args[1].lower()
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/badges.json{FB_AUTH}") as r:
                all_badges = await r.json() or {}
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as r:
                lb = await r.json() or {}
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")
        return

    rows = []
    for pid, data in (all_badges or {}).items():
        if not isinstance(data, dict) or not pid.startswith('tg_'):
            continue
        bdata = data.get(badge_id)
        if not isinstance(bdata, dict):
            continue
        tier = int(bdata.get('tier') or 0)
        if tier <= 0:
            continue
        uid = pid[3:]
        username = ((lb or {}).get(pid) or {}).get('username') if isinstance(lb, dict) else None
        identity = f"@{username}" if username else f"ID:{uid}"
        laps = bdata.get('laps') if isinstance(bdata.get('laps'), dict) else {}
        laps_str = ', '.join(f"ур.{k}×{v}" for k, v in sorted(laps.items())) if laps else ''
        rows.append((tier, f"{identity} — уровень {tier}" + (f" ({laps_str})" if laps_str else '')))

    if not rows:
        await message.answer(f"Ни у кого нет значка «{badge_id}».")
        return
    rows.sort(key=lambda x: -x[0])
    lines = [f"Значок «{badge_id}» есть у {len(rows)} игроков:"] + [r[1] for r in rows]
    text = "\n".join(lines)
    if len(text) > 3500:
        await message.answer_document(types.BufferedInputFile(text.encode('utf-8'), filename=f'badgeholders_{badge_id}.txt'))
    else:
        await message.answer(text)


@dp.message(Command('badgesmigrate'))
async def badgesmigrate_command(message: types.Message):
    """Разовая (но безопасно повторяемая — award_badge/update_badge_laps не задваивают)
    выдача значков задним числом по данным, которые уже существовали ДО системы значков:
    Рыбак/Богач — из leaderboard (caught/totalEarned), Пионер — из player_numbers,
    Путешественник и Азартный/Сапожник — из saves/{pid}/ulocs и saves/{pid}/lotteryStats,
    Первая выплата/Добытчик — из публичного withdrawals_log (один общий read, как и в
    /playerinfo), Меценат/Premium — из stars_payments/{pid} (то же самое, что считает
    "Оплачено звёзд всего" в /playerinfo). Читаем только маленькие нужные поля через путь
    Firebase, не весь сейв целиком — дёшево по трафику, в отличие от чтения saves.json
    полностью.

    НЕ восстанавливаются задним числом (считают НОВЫЕ счётчики badge_stats, которых до
    запуска значков не существовало, либо исторических данных для них просто нет нигде):
    Осетрина, Трудяга, Вкладчик, Логист, Шторм (новые badge_stats-счётчики конкретных
    действий — их раньше никто не считал); Призёр, Клановый боец, Капитан, Большая
    рыбалка, Везунчик, Душа компании (есть разрозненные логи турниров/битв/рефералов, но
    посчитать по ним прошлое надёжно и дёшево нельзя — риск занизить или задвоить). Для
    них значки копятся с сегодняшнего дня по новым событиям."""
    if message.from_user.id != ADMIN_ID:
        return
    confirm = 'да' in message.text.lower() or 'yes' in message.text.lower()
    if not confirm:
        await message.answer("Выдаст Рыбака/Богача/Путешественника/Азартного/Сапожника/Первой выплаты/Добытчика/"
                             "Мецената/Premium по уже существующим данным — всем, у кого ещё нет такого значка.\n"
                             "Подтвердить: <code>/badgesmigrate да</code>", parse_mode="HTML")
        return
    await message.answer("⏳ Считаю...")
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time_module.time() * 1000)
    fisher_n = rich_n = pioneer_n = traveler_n = gambler_n = boot_n = 0
    payout_n = earner_n = patron_n = premium_n = 0
    try:
        async with aiohttp.ClientSession() as session:
            lb = await get_leaderboard_cached(session, base, max_age_ms=0)
            async with session.get(f"{base}/player_numbers.json{FB_AUTH}") as r:
                numbers = await r.json() or {}
            async with session.get(f"{base}/withdrawals_log.json{FB_AUTH}") as r:
                wl = await r.json() or {}
            usdt_by_uid = {}
            for w in (wl or {}).values():
                if isinstance(w, dict) and w.get('currency') == 'usdt' and w.get('user_id'):
                    usdt_by_uid[str(w['user_id'])] = usdt_by_uid.get(str(w['user_id']), 0.0) + float(w.get('usdt') or 0)
            pids = [pid for pid, v in (lb or {}).items() if isinstance(v, dict) and pid.startswith('tg_')]
            for pid, v in (lb or {}).items():
                if not isinstance(v, dict) or not pid.startswith('tg_'):
                    continue
                if await update_badge_laps(pid, 'fisher', float(v.get('caught', 0) or 0), now_ms):
                    fisher_n += 1
                if await update_badge_laps(pid, 'rich', float(v.get('totalEarned', 0) or 0), now_ms):
                    rich_n += 1
            for pid in pids:
                try:
                    async with session.get(f"{base}/saves/{pid}/ulocs.json{FB_AUTH}") as r:
                        ulocs = await r.json()
                except Exception:
                    ulocs = None
                tt = max(0, len(ulocs) - 1) if isinstance(ulocs, list) else 0
                tt = _badge_tier_for(tt, BADGE_DEFS['traveler']['thresholds'])
                if tt and await award_badge(pid, 'traveler', tt, now_ms):
                    traveler_n += 1
                try:
                    async with session.get(f"{base}/saves/{pid}/lotteryStats.json{FB_AUTH}") as r:
                        lstats = await r.json()
                except Exception:
                    lstats = None
                if lstats is not None:
                    if await update_badge_laps(pid, 'gambler', _lottery_total_spins(lstats), now_ms):
                        gambler_n += 1
                    if await update_badge_laps(pid, 'boot', _lottery_boot_count(lstats), now_ms):
                        boot_n += 1
                uid = pid[3:]
                usdt_total = usdt_by_uid.get(uid, 0.0)
                if usdt_total > 0:
                    if await award_badge(pid, 'payout', 1, now_ms):
                        payout_n += 1
                    if await update_badge_laps(pid, 'earner', usdt_total, now_ms):
                        earner_n += 1
                try:
                    async with session.get(f"{base}/stars_payments/{pid}.json{FB_AUTH}") as r:
                        sp = await r.json()
                except Exception:
                    sp = None
                if isinstance(sp, dict):
                    entries = [p for p in sp.values() if isinstance(p, dict)]
                    stars_total = sum(float(p.get('amount') or 0) for p in entries)
                    premium_count = sum(1 for p in entries if p.get('label') == 'Premium подписка')
                    if await update_badge_laps(pid, 'patron', stars_total, now_ms):
                        patron_n += 1
                    if premium_count and await update_badge_laps(pid, 'premium', premium_count, now_ms):
                        premium_n += 1
        for pid, num in (numbers or {}).items():
            pid_key = pid if pid.startswith('tg_') else f"tg_{pid}"
            if await award_pioneer_badge(pid_key, now_ms, player_num=num):
                pioneer_n += 1
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")
        return
    await message.answer(f"✅ Готово.\n🎣 Рыбак выдан: {fisher_n}\n💰 Богач выдан: {rich_n}\n"
                         f"🗺 Путешественник выдан: {traveler_n}\n🧭 Пионер выдан: {pioneer_n}\n"
                         f"🎰 Азартный выдан: {gambler_n}\n👢 Сапожник выдан: {boot_n}\n"
                         f"⭐ Первая выплата выдана: {payout_n}\n💵 Добытчик выдан: {earner_n}\n"
                         f"💎 Меценат выдан: {patron_n}\n👑 Premium выдан: {premium_n}")



@dp.message(Command('nftqueue'))
async def nftqueue_command(message: types.Message):
    """Список "кому положен NFT" — значки с nft/{tier}:'pending' (см. mark_nft_eligible/
    award_named_badge). Кошелёк ищем тем же способом, что и настоящая чеканка (/nftmint) —
    get_player_wallet_address (сначала linked_wallets через TonConnect, потом withdrawals_log) —
    раньше тут смотрели только старый /verify-список, из-за чего привязанный через
    TonConnect кошелёк не был виден в превью, хотя чеканка его бы честно нашла (разошлись
    картинки — mapitom, 19.11). Команда НИЧЕГО не чеканит, только показывает список."""
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/badges.json{FB_AUTH}") as r:
                all_badges = await r.json() or {}
            async with session.get(f"{base}/withdrawals_log.json{FB_AUTH}") as r:
                wl = await r.json() or {}
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")
        return

    rows = []  # (uid, label, wallet)
    async with aiohttp.ClientSession() as session:
        for pid, data in (all_badges or {}).items():
            if not isinstance(data, dict) or not pid.startswith('tg_'):
                continue
            uid = pid[3:]
            wallet = await get_player_wallet_address(session, base, uid, wl=wl)
            for bid, bdata in data.items():
                if bid == 'named':
                    if not isinstance(bdata, dict):
                        continue
                    for named_id, occs in bdata.items():
                        if not isinstance(occs, dict):
                            continue
                        for key, occ in occs.items():
                            if isinstance(occ, dict) and occ.get('nft') == 'pending':
                                rows.append((uid, f"{named_id} ({key})", wallet))
                elif isinstance(bdata, dict) and isinstance(bdata.get('nft'), dict):
                    for tier_s, status in bdata['nft'].items():
                        if status == 'pending':
                            rows.append((uid, f"{bid} ур.{_nft_tier_from_key(tier_s)}", wallet))

    if not rows:
        await message.answer("Пока никому не положено (нет значков со статусом pending).")
        return

    ready = [r for r in rows if r[2]]
    no_wallet = [r for r in rows if not r[2]]
    lines = [f"🎨 Ждут чеканки: {len(rows)} (из них с известным кошельком: {len(ready)})\n"]
    for uid, label, wallet in ready:
        lines.append(f"ID {uid} — {label} → {wallet}")
    if no_wallet:
        lines.append(f"\n⚠️ Без кошелька (не привязан через TonConnect и нет в истории выводов) — {len(no_wallet)} чел., им NFT пока не отправить:")
        for uid, label, _ in no_wallet:
            lines.append(f"ID {uid} — {label}")

    text = "\n".join(lines)
    if len(text) > 3500:
        await message.answer_document(
            types.BufferedInputFile(text.encode('utf-8'), filename='nftqueue.txt'))
    else:
        await message.answer(text)


@dp.message(Command('grantnft'))
async def grantnft_command(message: types.Message):
    """Ручная компенсация потерянной NFT 'Счастливый билет' — на случай, когда оптовая
    крутка выдавала её дважды в одной покупке (баг до 16.12: обе получали одинаковый
    occurrence_key, и award_named_badge тихо отбрасывал вторую — исправлено в
    apply_lottery_bulk_prizes, этой командой закрываем уже случившиеся потери задним числом)."""
    if message.from_user.id != ADMIN_ID:
        return
    parts = (message.text or '').split()
    if len(parts) < 2 or not parts[1].lstrip('@').isdigit():
        await message.answer("Использование: /grantnft ID [кол-во=1]")
        return
    uid = parts[1].lstrip('@')
    n = 1
    if len(parts) >= 3:
        try:
            n = max(1, int(parts[2]))
        except Exception:
            n = 1
    pid = f"tg_{uid}"
    now_ms = int(time_module.time() * 1000)
    added = 0
    for i in range(n):
        r = await award_named_badge(pid, 'lottery_nft', f"manual_{now_ms}_{i}", {}, now_ms)
        if r:
            added += 1
    await message.answer(f"Добавлено {added} из {n} NFT «Счастливый билет» игроку {uid}. Проверь /nftqueue.")


@dp.message(Command('unlockfish'))
async def unlockfish_command(message: types.Message):
    """Вручную открывает вид рыбы в saves/{pid}/ufish/{loc} — unlockedFish считается и
    хранится только клиентом (открывается при пересечении балансом fish.need), сервер его
    не трогает и не проверяет. Из-за гонки в сохранении (debounce 2с + сравнение lastSeen
    при загрузке — lastSeen пишет только сервер и почти всегда "новее") уже открытый вид
    может откатиться обратно к старой копии без него (@eltonic/Гиппо, 18.12). Правка от
    18.12 в index.html делает merge вместо замены при загрузке — чтобы впредь такое не
    повторялось, но уже потерянную запись чинит только эта команда."""
    if message.from_user.id != ADMIN_ID:
        return
    parts = (message.text or '').split(maxsplit=3)
    if len(parts) < 4 or not parts[1].lstrip('@').isdigit():
        await message.answer("Использование: /unlockfish ID локация Название_рыбы\nНапример: /unlockfish 770942071 river Гиппо")
        return
    uid = parts[1].lstrip('@')
    loc = parts[2]
    fish_name = parts[3]
    pid = f"tg_{uid}"
    import aiohttp
    try:
        url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/saves/{pid}/ufish/{loc}.json{FB_AUTH}"
        async with aiohttp.ClientSession() as session:
            async with session.get(url) as resp:
                current = await resp.json()
            current = current if isinstance(current, list) else []
            if fish_name in current:
                await message.answer(f"Уже открыто: «{fish_name}» в «{loc}» у {uid}.")
                return
            current.append(fish_name)
            async with session.put(url, json=current) as resp2:
                if resp2.status != 200:
                    await message.answer(f"❌ Не удалось записать (status {resp2.status}).")
                    return
        await message.answer(f"✅ «{fish_name}» открыт(а) в локации «{loc}» игроку {uid}.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


NFT_IMG_BASE = "https://bazilik87-prog.github.io/fish-farm/img/badges_nft/"  # 2000×2000-версии (16.11)

# Базовое название/описание серии (RU, EN; без уровня) — для чеканки NFT. С 16.11 (решение
# Саши "все картинки должны быть NFT") чеканится КАЖДЫЙ уровень каждой серии, включая
# Путешественника/Капитана/Большую рыбалку. Первопроходец НЕ включён (16.11, уточнение
# Саши) — это не достижение, а просто дата регистрации, NFT за него не нужны (иначе
# почти 5000 игроков получили бы одинаковый "Первопроходец" только за то, что рано зашли).
# Название/описание пишутся сразу на двух языках (16.11) — NFT не имеет "своего" языка
# игрока, как интерфейс: её можно продать/подарить кому угодно, поэтому текст фиксируется
# раз и навсегда сразу билингвально, а не подбирается под язык текущего владельца.
NFT_BADGE_META = {
    'fisher':    ('Рыбак', 'Значок FishFarm «Рыбак» — считается общее число пойманных рыб за всё время.',
                  'Angler', 'FishFarm "Angler" badge — counts the total number of fish caught over time.'),
    'rich':      ('Богач', 'Значок FishFarm «Богач» — считается общая сумма заработанных монет за всё время.',
                  'Rich', 'FishFarm "Rich" badge — counts total coins earned over time.'),
    'traveler':  ('Путешественник', 'Значок FishFarm «Путешественник» — за открытие новой локации.',
                  'Traveler', 'FishFarm "Traveler" badge — for unlocking a new location.'),
    'sturgeon':  ('Охотник за Осетриной', 'Значок FishFarm «Охотник за Осетриной» — считается, сколько раз поймана редкая Осетрина.',
                  'Sturgeon Hunter', 'FishFarm "Sturgeon Hunter" badge — counts how many times you caught the rare Sturgeon.'),
    'worker':    ('Трудяга', 'Значок FishFarm «Трудяга» — считается, за сколько дней выполнены все 5 ежедневных заданий.',
                  'Workhorse', 'FishFarm "Workhorse" badge — counts the days all 5 daily quests were completed.'),
    'boot':      ('Сапожник', 'Значок FishFarm «Сапожник» — считается, сколько раз в лотерее выпал приз «Дырявый сапог».',
                  'Cobbler', 'FishFarm "Cobbler" badge — counts how many times the lottery gave the "Torn Boot" prize.'),
    'deposit':   ('Вкладчик', 'Значок FishFarm «Вкладчик» — считается, сколько банковских вкладов закрыто.',
                  'Depositor', 'FishFarm "Depositor" badge — counts how many bank deposits were closed.'),
    'logist':    ('Логист', 'Значок FishFarm «Логист» — считается, сколько доставок собрано.',
                  'Logistician', 'FishFarm "Logistician" badge — counts how many deliveries were collected.'),
    'patron':    ('Меценат', 'Значок FishFarm «Меценат» — считается общая сумма ⭐ Stars, потраченных в игре.',
                  'Patron', 'FishFarm "Patron" badge — counts total ⭐ Stars spent in the game.'),
    'premium':   ('Premium', 'Значок FishFarm «Premium» — считается, сколько месяцев Premium-подписки куплено.',
                  'Premium', 'FishFarm "Premium" badge — counts how many months of Premium were bought.'),
    'gambler':   ('Азартный', 'Значок FishFarm «Азартный» — считается общее число круток лотереи.',
                  'Gambler', 'FishFarm "Gambler" badge — counts total lottery spins.'),
    'earner':    ('Добытчик', 'Значок FishFarm «Добытчик» — считается общая сумма выведенных USDT за всё время.',
                  'Earner', 'FishFarm "Earner" badge — counts total USDT withdrawn over time.'),
    'payout':    ('Первая выплата', 'Значок FishFarm «Первая выплата» — первый успешный вывод USDT.',
                  'First Payout', 'FishFarm "First Payout" badge — earned for your first successful USDT withdrawal.'),
    'jackpot':   ('Везунчик', 'Значок FishFarm «Везунчик» — выигран джекпот лотереи.',
                  'Lucky One', 'FishFarm "Lucky One" badge — earned for winning the lottery jackpot.'),
    'friends':   ('Душа компании', 'Значок FishFarm «Душа компании» — считается, сколько друзей поймали 500+ рыб.',
                  'Life of the Party', 'FishFarm "Life of the Party" badge — counts friends you invited who caught 500+ fish.'),
    'prize':     ('Призёр', 'Значок FishFarm «Призёр» — считается, сколько призовых мест занято в турнире недели.',
                  'Prize Winner', 'FishFarm "Prize Winner" badge — counts top-3 placements in the weekly tournament.'),
    'clanfight': ('Клановый боец', 'Значок FishFarm «Клановый боец» — считается, сколько клановых битв сыграно.',
                  'Clan Fighter', 'FishFarm "Clan Fighter" badge — counts how many clan battles were played.'),
    'captain':   ('Капитан', 'Значок FishFarm «Капитан» — клан достиг уровня под руководством этого капитана.',
                  'Captain', 'FishFarm "Captain" badge — earned when the clan reaches a level under this captain.'),
    'bigfish':   ('Большая рыбалка', 'Значок FishFarm «Большая рыбалка» — участие или призовое место.',
                  'Big Fishing', 'FishFarm "Big Fishing" badge — for taking part or placing in the top 3.'),
    'storm':     ('Штормовой торговец', 'Значок FishFarm «Штормовой торговец» — считается, сколько рыбы продано в шторм.',
                  'Storm Trader', 'FishFarm "Storm Trader" badge — counts fish sold during a storm.'),
    'millionaire': ('Миллионер', 'Значок FishFarm «Миллионер» — за пиковый баланс монет на руках (не за всё заработанное).',
                     'Millionaire', 'FishFarm "Millionaire" badge — for the highest coin balance ever held at once (not total earned).'),
    'wholesale': ('Оптовый торговец', 'Значок FishFarm «Оптовый торговец» — считается, сколько рыбы продано оптом.',
                  'Wholesale Trader', 'FishFarm "Wholesale Trader" badge — counts how much fish was sold wholesale.'),
}

# Названия уровней (RU, EN) — как badgeTierName() в index.html, но на стороне бота (для NFT).
NFT_TIER_LABELS = {
    'traveler': (['Река', 'Тропики', 'Глубины', 'Космос'], ['River', 'Tropics', 'Deep', 'Space']),
    'captain':  (['клан ур.3', 'клан ур.5', 'клан ур.10'], ['clan lv.3', 'clan lv.5', 'clan lv.10']),
    'bigfish':  (['участник', 'призёр (топ-3)'], ['participant', 'prize winner (top-3)']),
}
_NFT_GENERIC_TIER_LABELS_RU = ['', 'бронза', 'серебро', 'золото', 'платина', 'алмаз']
_NFT_GENERIC_TIER_LABELS_EN = ['', 'bronze', 'silver', 'gold', 'platinum', 'diamond']


def nft_tier_label(badge_id, tier):
    """(RU, EN) для уровня."""
    pair = NFT_TIER_LABELS.get(badge_id)
    if pair:
        ru_arr, en_arr = pair
        ru = ru_arr[tier - 1] if 1 <= tier <= len(ru_arr) else str(tier)
        en = en_arr[tier - 1] if 1 <= tier <= len(en_arr) else str(tier)
        return ru, en
    ru = _NFT_GENERIC_TIER_LABELS_RU[tier] if 0 <= tier < len(_NFT_GENERIC_TIER_LABELS_RU) else str(tier)
    en = _NFT_GENERIC_TIER_LABELS_EN[tier] if 0 <= tier < len(_NFT_GENERIC_TIER_LABELS_EN) else str(tier)
    return ru, en


def nft_name_desc(badge_id, tier):
    """(название, описание) для чеканки конкретного уровня — билингвально RU / EN.
    None, если серии нет в NFT_BADGE_META."""
    base = NFT_BADGE_META.get(badge_id)
    if not base:
        return None
    name_ru, desc_ru, name_en, desc_en = base
    desc = f"{desc_ru} / {desc_en}"
    if badge_id in ('payout', 'jackpot'):
        return f"{name_ru} / {name_en}", desc
    label_ru, label_en = nft_tier_label(badge_id, tier)
    return f"{name_ru} — {label_ru} / {name_en} — {label_en}", desc

NAMED_BADGE_META = {
    'tour_place_1': ('Турнир недели — 1 место', 'Медаль FishFarm за 1 место в турнире недели — отдельная за каждую неделю.',
                      'Weekly tournament — 1st place', 'FishFarm medal for 1st place in the weekly tournament — a separate one each week.'),
    'tour_place_2': ('Турнир недели — 2 место', 'Медаль FishFarm за 2 место в турнире недели — отдельная за каждую неделю.',
                      'Weekly tournament — 2nd place', 'FishFarm medal for 2nd place in the weekly tournament — a separate one each week.'),
    'tour_place_3': ('Турнир недели — 3 место', 'Медаль FishFarm за 3 место в турнире недели — отдельная за каждую неделю.',
                      'Weekly tournament — 3rd place', 'FishFarm medal for 3rd place in the weekly tournament — a separate one each week.'),
    'bigfish_place_1': ('Большая рыбалка — 1 место', 'Медаль FishFarm за 1 место в «Большой рыбалке» — отдельная за каждый раунд.',
                         'Big Fishing — 1st place', 'FishFarm medal for 1st place in Big Fishing — a separate one each round.'),
    'bigfish_place_2': ('Большая рыбалка — 2 место', 'Медаль FishFarm за 2 место в «Большой рыбалке» — отдельная за каждый раунд.',
                         'Big Fishing — 2nd place', 'FishFarm medal for 2nd place in Big Fishing — a separate one each round.'),
    'bigfish_place_3': ('Большая рыбалка — 3 место', 'Медаль FishFarm за 3 место в «Большой рыбалке» — отдельная за каждый раунд.',
                         'Big Fishing — 3rd place', 'FishFarm medal for 3rd place in Big Fishing — a separate one each round.'),
    'clanwin_1': ('Победа в клановой битве', 'Медаль FishFarm за победу в клановой битве — отдельная за каждую победу.',
                  'Clan battle win', 'FishFarm medal for a clan battle win — a separate one each victory.'),
    'lottery_nft': ('Счастливый билет', 'Редкая NFT FishFarm, выпавшая призом в лотерее — отдельная за каждый выигрыш.',
                     'Lucky Ticket', 'A rare FishFarm NFT won as a lottery prize — a separate one each win.'),
    'event_gta6': ('1000 рыб за день GTA 6', 'Разовая NFT FishFarm за 1000 рыб, пойманных 19.11.2026 — в честь выхода GTA 6.',
                   '1000 Fish on GTA 6 Day', 'A one-time FishFarm NFT for catching 1000 fish on 19.11.2026 — celebrating the GTA 6 launch.'),
    'event_halfyear': ('3000 рыб за Полгода FishFarm', 'Разовая юбилейная NFT FishFarm за 3000 рыб, пойманных 16.12.2026 — в честь полугода игры.',
                        '3000 Fish on FishFarm Half-Year', 'A one-time anniversary FishFarm NFT for catching 3000 fish on 16.12.2026 — celebrating half a year of the game.'),
    'event_newyear2027': ('Happy New Year 2027', 'Разовая новогодняя NFT FishFarm за 3000 рыб, пойманных 31.12.2026.',
                           'Happy New Year 2027', 'A one-time New Year FishFarm NFT for catching 3000 fish on 31.12.2026.'),
}


def _fmt_date_msk(ts_ms):
    """ts_ms (мс) -> 'ДД.ММ.ГГГГ' по МСК — для названия именных NFT («с датами», решение Саши 14.11)."""
    from datetime import datetime, timezone, timedelta
    try:
        return datetime.fromtimestamp(int(ts_ms) / 1000, tz=timezone(timedelta(hours=3))).strftime('%d.%m.%Y')
    except Exception:
        return ''


async def get_player_wallet_address(session, base, user_id, wl=None):
    """Настоящий адрес кошелька для чеканки NFT (ownerAddress в Getgems принимает только
    реальный адрес). С 17.11 сначала смотрим kошелёк, привязанный через TonConnect
    (linked_wallets/{pid}) — он надёжнее (игрок сам подтвердил в своём приложении кошелька),
    и нормализован в обычный UQ.../EQ... формат. Если не привязан — старый способ: последний
    адрес из публичного withdrawals_log (мог быть вписан вручную при выводе и быть неверным —
    это как раз случай с junk-адресами у тестовых аккаунтов)."""
    pid = f"tg_{user_id}"
    try:
        async with session.get(f"{base}/linked_wallets/{pid}.json{FB_AUTH}") as r:
            lw = await r.json()
        if isinstance(lw, dict) and lw.get('wallet'):
            return lw['wallet']
    except Exception as e:
        print(f"[get_player_wallet_address] linked_wallets {user_id}: {e}")
    if wl is None:
        async with session.get(f"{base}/withdrawals_log.json{FB_AUTH}") as r:
            wl = await r.json() or {}
    me = str(user_id)
    entries = [e for e in wl.values() if isinstance(e, dict) and str(e.get('user_id')) == me and e.get('wallet')]
    if not entries:
        return None
    entries.sort(key=lambda e: e.get('ts', 0), reverse=True)
    return entries[0]['wallet']


async def all_player_wallets_ever(session, base, user_id):
    """Все кошельки, которыми игрок КОГДА-ЛИБО пользовался (привязанный через TonConnect +
    каждый отдельный адрес из его выводов) — для find_nft_address_by_image: нужная NFT могла
    осесть на СТАРОМ кошельке, если игрок с тех пор привязал/вывел на новый, а саму NFT не
    переводил. get_player_wallet_address возвращает только ОДИН (самый свежий) — тут нужны все."""
    pid = f"tg_{user_id}"
    out = []
    try:
        async with session.get(f"{base}/linked_wallets/{pid}.json{FB_AUTH}") as r:
            lw = await r.json()
        if isinstance(lw, dict) and lw.get('wallet'):
            out.append(lw['wallet'])
    except Exception:
        pass
    try:
        async with session.get(f"{base}/withdrawals_log.json{FB_AUTH}") as r:
            wl = await r.json() or {}
    except Exception:
        wl = {}
    me = str(user_id)
    seen = set(out)
    entries = [e for e in wl.values() if isinstance(e, dict) and str(e.get('user_id')) == me and e.get('wallet')]
    entries.sort(key=lambda e: e.get('ts', 0), reverse=True)
    for e in entries:
        w = e['wallet']
        if w not in seen:
            seen.add(w)
            out.append(w)
    return out


async def find_nft_address_by_image(session, base, user_id, bid, tier):
    """Резервный поиск адреса уже начеканенной NFT игрока — для /nftindexbackfill, когда
    идемпотентный повтор чеканки через Getgems падает с 'used for other nft meta or owner
    address' (01.12: кошелёк игрока с момента ПЕРВОЙ чеканки успел смениться — новый вывод
    или новая привязка TonConnect, а саму NFT он не переводил, — Getgems отказывает, потому
    что requestId уже занят СТАРЫМ владельцем). Перебираем ВСЕ кошельки, которыми игрок
    когда-либо пользовался (all_player_wallets_ever), и в каждом ищем совпадение по картинке
    NFT (.../img/badges_nft/{bid}_{tier}.png) — она не меняется со временем, в отличие от
    текста названия (у самых старых чеканок 14.11 было не билингвально, см. "Первая выплата"
    без "/ First Payout")."""
    if not GETGEMS_COLLECTION:
        return None
    import aiohttp
    want_suffix = f"/{bid}_{tier}.png"
    for wallet in await all_player_wallets_ever(session, base, user_id):
        url = ("https://toncenter.com/api/v3/nft/items"
               f"?owner_address={wallet}&collection_address={GETGEMS_COLLECTION}&limit=1000")
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=8)) as r:
                if r.status != 200:
                    continue
                data = await r.json()
            items = data.get('nft_items') if isinstance(data, dict) else None
            if not isinstance(items, list):
                continue
            for it in items:
                uri = (it.get('content') or {}).get('uri') if isinstance(it, dict) else None
                if not uri:
                    continue
                try:
                    async with session.get(uri, timeout=aiohttp.ClientTimeout(total=8)) as mr:
                        if mr.status != 200:
                            continue
                        meta = await mr.json()
                except Exception:
                    continue
                img = meta.get('image') if isinstance(meta, dict) else None
                if img and img.endswith(want_suffix):
                    return it.get('address')
        except Exception as e:
            print(f"[nftindexbackfill] find_nft_address_by_image {wallet}/{bid}_{tier}: {e}")
    return None


async def mint_nft_badge(session, request_id, owner_address, name, description, image_url, attributes):
    """Один запрос на чеканку через Getgems minting API (mainnet). requestId уникален и
    идемпотентен — повторный вызов с тем же requestId не создаёт второй NFT, поэтому
    безопасно звать /nftmint повторно (уже начеканенные просто не трогаются — см. фильтр
    по nft=='pending' в вызывающем коде)."""
    import aiohttp
    url = f"https://api.getgems.io/public-api/minting/{GETGEMS_COLLECTION}"
    headers = {"authorization": GETGEMS_API_KEY, "content-type": "application/json"}
    body = {
        "requestId": request_id[:100],
        "ownerAddress": owner_address,
        "name": name,
        "description": description,
        "image": image_url,
        "attributes": attributes,
    }
    async with session.post(url, json=body, headers=headers, timeout=aiohttp.ClientTimeout(total=20)) as r:
        data = await r.json()
        if r.status == 200 and isinstance(data, dict) and data.get('success'):
            return data.get('response') or {}
        raise RuntimeError(f"HTTP {r.status}: {data}")


@dp.message(Command('nftmint'))
async def nftmint_command(message: types.Message):
    """Чеканит реальные NFT через Getgems API всем, у кого badges/{pid}(...)/nft == 'pending'
    и есть известный кошелёк (по withdrawals_log). Без «да» — только предпросмотр (сколько
    будет начеканено, у скольких нет кошелька, остаток на газовом кошельке). С «да» —
    чеканит по одному, помечает nft:'minted' + nftAddress/nftUrl при успехе; при ошибке
    оставляет 'pending' (можно повторить команду позже — requestId не даст задвоить)."""
    if message.from_user.id != ADMIN_ID:
        return
    if not GETGEMS_COLLECTION or not GETGEMS_API_KEY:
        await message.answer("❌ Не настроено: нет GETGEMS_COLLECTION/GETGEMS_API_KEY в переменных окружения Railway.")
        return
    confirm = len(message.text.strip().split()) > 1 and message.text.strip().split()[1].lower() in ('да', 'yes')

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/badges.json{FB_AUTH}") as r:
                all_badges = await r.json() or {}
            async with session.get(f"{base}/withdrawals_log.json{FB_AUTH}") as r:
                wl = await r.json() or {}
    except Exception as e:
        await message.answer(f"❌ Ошибка чтения: {e}")
        return

    # items: (uid, kind, badge_id, tier_or_none, named_key_or_none, firebase_path, name, description, image_url)
    items = []
    for pid, data in (all_badges or {}).items():
        if not isinstance(data, dict) or not pid.startswith('tg_'):
            continue
        uid = pid[3:]
        for bid, bdata in data.items():
            if bid == 'named':
                if not isinstance(bdata, dict):
                    continue
                for named_id, occs in bdata.items():
                    if not isinstance(occs, dict):
                        continue
                    ndef = NAMED_BADGE_META.get(named_id)
                    if not ndef:
                        continue
                    for key, occ in occs.items():
                        if isinstance(occ, dict) and occ.get('nft') == 'pending':
                            when = occ.get('earnedAt')
                            date_s = _fmt_date_msk(when) if when else ''
                            path = f"badges/{pid}/named/{named_id}/{key}.json"
                            nm = f"{ndef[0]} / {ndef[2]}"
                            desc = f"{ndef[1]} / {ndef[3]}"
                            items.append((uid, 'named', named_id, None, key, path, nm, desc,
                                          f"{NFT_IMG_BASE}{named_id}.png", date_s))
            else:
                nft_map = bdata.get('nft') if isinstance(bdata, dict) else None
                if not isinstance(nft_map, dict) or bid not in NFT_BADGE_META:
                    continue
                for tier_s, status in nft_map.items():
                    if status != 'pending':
                        continue
                    tier = _nft_tier_from_key(tier_s)
                    name, desc = nft_name_desc(bid, tier)
                    path = f"badges/{pid}/{bid}/nft/{tier_s}.json"
                    items.append((uid, 'tier', bid, tier, None, path, name, desc,
                                  f"{NFT_IMG_BASE}{bid}_{tier}.png", ''))

    if not items:
        await message.answer("Пока никому не положено (нет значков со статусом pending).")
        return

    try:
        async with aiohttp.ClientSession() as session:
            resolved = []
            no_wallet = []
            bad_wallet = []
            for it in items:
                uid = it[0]
                addr = await get_player_wallet_address(session, base, uid, wl=wl)
                if not addr:
                    no_wallet.append(it)
                elif wallet_key(addr).startswith('x_'):
                    # Не похоже на настоящий TON-адрес (wallet_key уже делает ту же проверку
                    # декодированием base64 — тот же признак, что виден в /nftqueue как "x_...").
                    # Раньше такие просто летели в Getgems и падали с "value is invalid" —
                    # пропускаем сразу, без похода в их API (повод — мусорные тестовые
                    # кошельки @elbanderass/@diskontisrael, 19.11).
                    bad_wallet.append(it)
                else:
                    resolved.append((it, addr))

            if not confirm:
                async with session.get(
                    f"https://api.getgems.io/public-api/minting/{GETGEMS_COLLECTION}/wallet-balance",
                    headers={"authorization": GETGEMS_API_KEY}
                ) as r:
                    bal = await r.json()
                nano = int((bal or {}).get('response', {}).get('balance', 0) or 0)
                ton = nano / 1e9
                need_ton = len(resolved) * 0.023
                lines = [f"🎨 Готово к чеканке: {len(resolved)} (без кошелька: {len(no_wallet)})",
                         f"Баланс газового кошелька: {ton:.3f} TON, нужно ~{need_ton:.3f} TON",
                         "", "Чтобы начеканить по-настоящему: /nftmint да"]
                if no_wallet:
                    lines.append(f"\n⚠️ Без кошелька — {len(no_wallet)} чел. (не /verify или нет вывода), им пока не отправить:")
                    for it in no_wallet[:30]:
                        lines.append(f"ID {it[0]} — {it[6]}")
                if bad_wallet:
                    lines.append(f"\n🚫 Кошелёк не похож на настоящий (пропускаются, не трогая Getgems) — {len(bad_wallet)}:")
                    for it in bad_wallet[:30]:
                        lines.append(f"ID {it[0]} — {it[6]}")
                await message.answer("\n".join(lines))
                return

            async def _gas_balance_ton():
                try:
                    async with session.get(
                        f"https://api.getgems.io/public-api/minting/{GETGEMS_COLLECTION}/wallet-balance",
                        headers={"authorization": GETGEMS_API_KEY}
                    ) as r:
                        bal = await r.json()
                    return int((bal or {}).get('response', {}).get('balance', 0) or 0) / 1e9
                except Exception:
                    return None

            balance_before = await _gas_balance_ton()
            minted, failed, already = [], [], []
            for it, addr in resolved:
                uid, kind, bid, tier, key, path, nm, desc, img, date_s = it
                if kind == 'tier':
                    req_id = f"t{uid}_{bid}_{tier}"
                    series_ru, _, series_en, _ = NFT_BADGE_META[bid]
                    label_ru, label_en = nft_tier_label(bid, tier)
                    attrs = [{"trait_type": "Серия / Series", "value": f"{series_ru} / {series_en}"},
                             {"trait_type": "Уровень / Tier", "value": f"{label_ru} / {label_en}"}]
                else:
                    req_id = f"n{uid}_{bid}_{key}"
                    attrs = [{"trait_type": "Медаль / Medal", "value": nm}]
                    if date_s:
                        attrs.append({"trait_type": "Дата / Date", "value": date_s})
                        nm = f"{nm} ({date_s})"  # дата видна и в названии NFT, не только в атрибуте
                try:
                    resp = await mint_nft_badge(session, req_id, addr, nm, desc, img, attrs)
                    if kind == 'tier':
                        # path — лист badges/{pid}/{bid}/nft/{tier}.json (простая строка-статус,
                        # чтобы /nftqueue/nftbackfill могли сравнивать её как строку).
                        async with session.put(f"{base}/{path}{FB_AUTH}", json='minted'):
                            pass
                        tier_addr = resp.get('address')
                        if tier_addr:
                            # 27.11: индекс + адрес — тот же приём, что у именных медалей (см. ниже),
                            # нужен для тарифных уровней внутри NFT_INCOME_RATE_OVERRIDES (например
                            # traveler_1..4) — composite-ключ "{bid}_{tier}", не просто bid, потому
                            # что у одного badge_id разные уровни могут стоить по-разному.
                            try:
                                async with session.put(f"{base}/badges/tg_{uid}/{bid}/nftAddr/{tier}.json{FB_AUTH}", json=tier_addr):
                                    pass
                                async with session.put(f"{base}/nft_item_badge/{nft_item_key(tier_addr)}.json{FB_AUTH}",
                                                        json=f"{bid}_{tier}"):
                                    pass
                            except Exception as e_idx:
                                print(f"[nftmint] tier nft_item_badge index write failed for {uid}/{bid}_{tier}: {e_idx}")
                    else:
                        minted_addr = resp.get('address')
                        patch = {'nft': 'minted', 'nftMintedAt': int(time_module.time() * 1000),
                                  'nftAddress': minted_addr, 'nftUrl': resp.get('url')}
                        async with session.patch(f"{base}/{path}{FB_AUTH}", json=patch):
                            pass
                        if minted_addr:
                            # Индекс "адрес конкретной NFT -> тип значка" (24.11) — нужен, чтобы
                            # /actions мог узнать по TON Center-ответу, что именно за NFT лежит на
                            # кошельке, и применить особый тариф дохода (NFT_INCOME_RATE_OVERRIDES),
                            # если он когда-нибудь появится для этого типа. Пишем для ВСЕХ именных
                            # медалей заранее — не только для тех, у кого сейчас есть особый тариф.
                            try:
                                async with session.put(f"{base}/nft_item_badge/{nft_item_key(minted_addr)}.json{FB_AUTH}", json=bid):
                                    pass
                            except Exception as e_idx:
                                print(f"[nftmint] nft_item_badge index write failed for {uid}/{bid}: {e_idx}")
                    minted.append((uid, nm))
                except Exception as e:
                    err = str(e)
                    if 'used for other nft meta or owner address' in err:
                        # requestId уже занят РОВНО этой же парой (игрок+значок+уровень) —
                        # значит это НЕ дубликат, а уже начеканенная раньше (до переделки
                        # формата хранения) NFT, которую Firebase из-за бага с массивом снова
                        # пометила 'pending'. Возвращаем 'minted', саму чеканку не повторяем.
                        try:
                            if kind == 'tier':
                                async with session.put(f"{base}/{path}{FB_AUTH}", json='minted'):
                                    pass
                            else:
                                async with session.patch(f"{base}/{path}{FB_AUTH}",
                                                          json={'nft': 'minted'}):
                                    pass
                            already.append((uid, nm))
                        except Exception as e2:
                            failed.append((uid, nm, f"не удалось исправить статус: {e2}"))
                    else:
                        failed.append((uid, nm, err))
                await asyncio.sleep(0.6)

            # Реальный расход за этот запуск — по факту изменения баланса газового кошелька
            # (не по оценке "~0.023 TON/штука" — на практике реальный расход оказался заметно
            # ниже), а не по числу успешных чеканок — так учитываются и штуки, оплаченные, но
            # сорвавшиеся где-то между запросом и подтверждением. Пишем в /finance автоматически,
            # без ручного /addexpense (16.11, по просьбе Саши).
            # Пауза перед проверкой "после" — чеканка асинхронная (сам mint-запрос отвечает
            # 'in_queue' раньше, чем транзакция реально спишется с газового кошелька), без
            # неё разница в балансе получалась ~0 и запись в /finance тихо не срабатывала
            # (поймано вживую 17.11 — Саша заметил, что чеканка для мапитома не записалась).
            # Пауза растёт с размером партии (09.12: партия 75 шт. не уложилась в фикс. 20 с,
            # расход тихо потерялся) — и при сбое/нулевой разнице шлём алерт, а не молчим,
            # чтобы было видно, что нужно добавить расход вручную через /addexpense.
            if minted and balance_before is not None:
                wait_s = min(90, 20 + len(minted) * 0.6)
                await asyncio.sleep(wait_s)
                balance_after = await _gas_balance_ton()
                spent_ton = (balance_before - balance_after) if balance_after is not None else None
                if spent_ton is not None and spent_ton > 0:
                    # По просьбе Саши (09.12) — без пересчёта в доллары по курсу TON_USD_RATE,
                    # только сама сумма в TON (курс пляшет, доллары тут не нужны).
                    await log_finance('expense', 'getgems', 0, ton=spent_ton,
                                       note=f"чеканка NFT: {len(minted)} новых, {spent_ton:.4f} TON",
                                       session=session)
                elif ADMIN_ID:
                    reason = "не удалось получить баланс после чеканки" if balance_after is None \
                        else f"баланс не уменьшился (было {balance_before:.4f}, стало {balance_after:.4f} TON)"
                    try:
                        await bot.send_message(
                            ADMIN_ID,
                            f"⚠️ Чеканка {len(minted)} NFT прошла, но расход в /finance НЕ записан: {reason}. "
                            f"Добавь вручную через /addexpense getgems <TON> (посмотри реальную разницу баланса в Getgems)."
                        )
                    except Exception:
                        pass

            lines = [f"✅ Начеканено: {len(minted)}"]
            for uid, nm in minted:
                lines.append(f"ID {uid} — {nm}")
            if already:
                lines.append(f"\nℹ️ Уже были начеканены раньше, статус исправлен на 'minted': {len(already)}")
                for uid, nm in already:
                    lines.append(f"ID {uid} — {nm}")
            if failed:
                lines.append(f"\n❌ Ошибки (остались 'pending', можно повторить /nftmint да): {len(failed)}")
                for uid, nm, err in failed:
                    lines.append(f"ID {uid} — {nm}: {err}")
            if bad_wallet:
                lines.append(f"\n🚫 Пропущено (кошелёк не похож на настоящий, Getgems не трогали) — {len(bad_wallet)}:")
                for it in bad_wallet[:30]:
                    lines.append(f"ID {it[0]} — {it[6]}")
            text = "\n".join(lines)
            if len(text) > 3500:
                await message.answer_document(types.BufferedInputFile(text.encode('utf-8'), filename='nftmint.txt'))
            else:
                await message.answer(text)
            if minted:
                news_html = ("🖼 Начеканена новая партия NFT! Если у тебя есть редкие значки или "
                             "выпадал «Счастливый билет» в лотерее — загляни в Настройки → «Кошелёк и NFT», "
                             "возможно твоя NFT уже там.\n———\n"
                             "🖼 A new batch of NFTs has been minted! If you've earned rare badges or won a "
                             "Lucky Ticket in the lottery — check Settings → \"Wallet & NFT\", yours might "
                             "already be there.")
                try:
                    await repost_to_news_topic(news_html, None, None, None, None)
                except Exception as e:
                    print(f"[nftmint] news repost failed: {e}")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('nftbackfill'))
async def nftbackfill_command(message: types.Message):
    """Разовая (но безопасно повторяемая) задним числом простановка nft/{tier}:'pending' у
    уже выданных значков, которые достигли своего уровня ДО того, как этот уровень вообще
    стал NFT-значимым (16.11 — "все картинки должны быть NFT", плюс миграция старого
    формата nft:'minted'/'pending' (одна строка на весь значок, до 16.11) в новый
    nft:{tier:status} — старый статус сохраняется под тем уровнем, на котором был
    записан (bdata['tier']), остальные уровни 1..max получают 'pending'. Для обычных
    серий заполняет ВСЕ уровни от 1 до уже достигнутого максимума. Без «да» — подсчёт."""
    if message.from_user.id != ADMIN_ID:
        return
    confirm = len(message.text.strip().split()) > 1 and message.text.strip().split()[1].lower() in ('да', 'yes')
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/badges.json{FB_AUTH}") as r:
                all_badges = await r.json() or {}
            to_patch = []  # (path, label, kind: 'tier_full'|'named', value_for_tier_full)
            for pid, data in (all_badges or {}).items():
                if not isinstance(data, dict) or not pid.startswith('tg_'):
                    continue
                uid = pid[3:]
                for bid, bdata in data.items():
                    if bid == 'named':
                        if not isinstance(bdata, dict):
                            continue
                        for named_id, occs in bdata.items():
                            if named_id not in NAMED_BADGE_META or not isinstance(occs, dict):
                                continue
                            for key, occ in occs.items():
                                if isinstance(occ, dict) and not occ.get('nft'):
                                    to_patch.append((f"badges/{pid}/named/{named_id}/{key}.json",
                                                      f"ID {uid} — {named_id} ({key})", 'named', None))
                    else:
                        if bid not in NFT_BADGE_META or not isinstance(bdata, dict):
                            continue
                        max_tier = int(bdata.get('tier') or 0)
                        if max_tier <= 0:
                            continue
                        existing = bdata.get('nft')
                        if isinstance(existing, dict):
                            nft_map = dict(existing)
                        elif isinstance(existing, str):
                            nft_map = {_nft_tier_key(max_tier): existing}  # старый формат — статус относился к max_tier
                        else:
                            # None, или список — Firebase превратил числовые ключи в массив
                            # (старый баг 16.11, уже исправлен префиксом "t"); ничего из этого
                            # не было реально начеканено, безопасно собрать заново с нуля.
                            nft_map = {}
                        added = False
                        for t in range(1, max_tier + 1):
                            key = _nft_tier_key(t)
                            if key not in nft_map:
                                nft_map[key] = 'pending'
                                added = True
                        if added or isinstance(existing, str) or isinstance(existing, list):  # менялась структура — надо перезаписать
                            new_tiers = [t for t in range(1, max_tier + 1) if _nft_tier_key(t) not in (existing if isinstance(existing, dict) else {})]
                            label = f"ID {uid} — {bid} ур.{','.join(map(str, new_tiers)) or max_tier}"
                            to_patch.append((f"badges/{pid}/{bid}/nft.json", label, 'tier_full', nft_map))

            if not to_patch:
                await message.answer("Нечего досчитывать — у всех подходящих значков уже есть метка nft.")
                return
            if not confirm:
                lines = [f"Найдено задним числом: {len(to_patch)} записей (значок×уровень/медаль) для обновления метки nft.",
                         "Чтобы проставить по-настоящему: /nftbackfill да"]
                text = "\n".join(lines + [l for _, l, _, _ in to_patch[:50]])
                if len(text) > 3500:
                    await message.answer_document(types.BufferedInputFile(text.encode('utf-8'), filename='nftbackfill_preview.txt'))
                else:
                    await message.answer(text)
                return

            now_ms = int(time_module.time() * 1000)
            done = 0
            for path, _label, kind, value in to_patch:
                try:
                    if kind == 'tier_full':
                        async with session.put(f"{base}/{path}{FB_AUTH}", json=value) as r2:
                            if r2.status in (200, 204):
                                done += 1
                    else:
                        async with session.patch(f"{base}/{path}{FB_AUTH}", json={'nft': 'pending', 'nftMarkedAt': now_ms}) as r2:
                            if r2.status in (200, 204):
                                done += 1
                except Exception as e:
                    print(f"[nftbackfill] {path}: {e}")
            await message.answer(f"✅ Обновлено записей: {done} из {len(to_patch)}. Проверь /nftqueue.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('nftindexbackfill'))
async def nftindexbackfill_command(message: types.Message):
    """Разовая (безопасно повторяемая) задним числом простановка индекса nft_item_badge/{ключ}
    для медалей, начеканенных ДО того, как /nftmint начал сам писать этот индекс (24.11 — именные,
    27.11 — уровневые вроде traveler_1..4, см. NFT_INCOME_RATE_OVERRIDES) — например, у @upasigospod
    GTA6-NFT была начеканена раньше и без неё продолжила бы получать обычный плоский доход вместо
    особого тарифа. Для именных — источник уже сохранённое поле nftAddress в badges/{pid}/named/...
    (пишется в /nftmint с самого начала этой фичи, 14.11). Для уровневых адрес раньше вообще не
    сохранялся — донаходим его, повторно (идемпотентно, тем же requestId) вызывая Getgems minting
    API: он не чеканит второй NFT, а просто возвращает уже существующий с его адресом. Без «да» —
    подсчёт, ничего не пишет и не зовёт Getgems."""
    if message.from_user.id != ADMIN_ID:
        return
    confirm = len(message.text.strip().split()) > 1 and message.text.strip().split()[1].lower() in ('да', 'yes')
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/badges.json{FB_AUTH}") as r:
                all_badges = await r.json() or {}
            async with session.get(f"{base}/nft_item_badge.json{FB_AUTH}") as r:
                existing_index = await r.json() or {}
            if not isinstance(existing_index, dict):
                existing_index = {}

            to_write = []  # (index_key, named_id, label) — именные, адрес уже известен
            to_remint = []  # (pid, uid, bid, tier, label) — уровневые, адрес нужно донайти через Getgems
            for pid, data in (all_badges or {}).items():
                if not isinstance(data, dict) or not pid.startswith('tg_'):
                    continue
                uid = pid[3:]
                named = data.get('named')
                if isinstance(named, dict):
                    for named_id, occs in named.items():
                        if named_id not in NAMED_BADGE_META or not isinstance(occs, dict):
                            continue
                        for key, occ in occs.items():
                            if not isinstance(occ, dict) or occ.get('nft') != 'minted':
                                continue
                            addr = occ.get('nftAddress')
                            if not addr:
                                continue
                            idx_key = nft_item_key(addr)
                            if idx_key in existing_index:
                                continue
                            to_write.append((idx_key, named_id, f"ID {uid} — {named_id} ({key})"))
                for bid, bdata in data.items():
                    if bid == 'named' or not isinstance(bdata, dict):
                        continue
                    composite_prefix = f"{bid}_"
                    has_rate = any(k.startswith(composite_prefix) for k in NFT_INCOME_RATE_OVERRIDES)
                    if not has_rate:
                        continue
                    nft_map = bdata.get('nft')
                    addr_map = bdata.get('nftAddr') if isinstance(bdata.get('nftAddr'), dict) else {}
                    if not isinstance(nft_map, dict):
                        continue
                    for tier_s, status in nft_map.items():
                        if status != 'minted' or addr_map.get(tier_s):
                            continue
                        tier = _nft_tier_from_key(tier_s)
                        if f"{bid}_{tier}" not in NFT_INCOME_RATE_OVERRIDES:
                            continue
                        to_remint.append((pid, uid, bid, tier, tier_s, f"ID {uid} — {bid} ур.{tier}"))

            if not to_write and not to_remint:
                await message.answer("Нечего досчитывать — индекс уже актуален у всех.")
                return
            if not confirm:
                lines = [f"Именных без индекса: {len(to_write)}. Уровневых без сохранённого адреса "
                         f"(нужен повторный запрос к Getgems): {len(to_remint)}.",
                         "Чтобы сделать по-настоящему: /nftindexbackfill да"]
                text = "\n".join(lines + [l for _, _, l in to_write[:30]] + [l for *_, l in to_remint[:30]])
                if len(text) > 3500:
                    await message.answer_document(types.BufferedInputFile(text.encode('utf-8'), filename='nftindexbackfill_preview.txt'))
                else:
                    await message.answer(text)
                return

            done = 0
            for idx_key, named_id, _label in to_write:
                try:
                    async with session.put(f"{base}/nft_item_badge/{idx_key}.json{FB_AUTH}", json=named_id) as r2:
                        if r2.status in (200, 204):
                            done += 1
                except Exception as e:
                    print(f"[nftindexbackfill] {idx_key}: {e}")

            remint_done, remint_failed = 0, 0
            for pid, uid, bid, tier, tier_s, _label in to_remint:
                try:
                    req_id = f"t{uid}_{bid}_{tier}"
                    nm, desc = nft_name_desc(bid, tier)
                    series_ru, _, series_en, _ = NFT_BADGE_META[bid]
                    label_ru, label_en = nft_tier_label(bid, tier)
                    attrs = [{"trait_type": "Серия / Series", "value": f"{series_ru} / {series_en}"},
                             {"trait_type": "Уровень / Tier", "value": f"{label_ru} / {label_en}"}]
                    img = f"{NFT_IMG_BASE}{bid}_{tier}.png"
                    addr = await get_player_wallet_address(session, base, uid)
                    if not addr:
                        remint_failed += 1
                        continue
                    try:
                        resp = await mint_nft_badge(session, req_id, addr, nm, desc, img, attrs)
                        tier_addr = resp.get('address')
                    except Exception as e_mint:
                        if 'used for other nft meta or owner address' in str(e_mint):
                            # Кошелёк сменился с первой чеканки (новый вывод/новая привязка
                            # TonConnect) — Getgems не отдаёт адрес при конфликте владельца,
                            # ищем NFT по всем кошелькам игрока по картинке (find_nft_address_by_image).
                            tier_addr = await find_nft_address_by_image(session, base, uid, bid, tier)
                        else:
                            raise
                    if not tier_addr:
                        remint_failed += 1
                        continue
                    async with session.put(f"{base}/badges/{pid}/{bid}/nftAddr/{tier_s}.json{FB_AUTH}", json=tier_addr):
                        pass
                    async with session.put(f"{base}/nft_item_badge/{nft_item_key(tier_addr)}.json{FB_AUTH}",
                                            json=f"{bid}_{tier}") as r2:
                        if r2.status in (200, 204):
                            remint_done += 1
                        else:
                            remint_failed += 1
                except Exception as e:
                    remint_failed += 1
                    print(f"[nftindexbackfill] remint {pid}/{bid}_{tier}: {e}")

            await message.answer(f"✅ Именных записано: {done} из {len(to_write)}. "
                                 f"Уровневых донайдено: {remint_done} из {len(to_remint)} (сбоев: {remint_failed}). "
                                 f"Новый тариф подхватится у держателей при ближайшей проверке кошелька "
                                 f"(раз в {NFT_HOLDINGS_CHECK_INTERVAL_MS // 3600000} ч).")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('giftall'))
async def giftall_command(message: types.Message):
    """Подарок всем, кто заходил за последние N дней: монеты (через pending_rewards — как /addcoins,
    игрок получает при заходе) и бустеры (через pending_boosts — начинают действовать с момента
    захода). Без «да» — только подсчёт. Повторно в тот же день не начисляет (gifts_log/{ключ})."""
    if message.from_user.id != ADMIN_ID:
        return
    parts = message.text.strip().split()
    try:
        amount = int(parts[1])
        days = int(parts[2]) if len(parts) > 2 else 30
    except (IndexError, ValueError):
        await message.answer("Использование:\n<code>/giftall МОНЕТ [ДНЕЙ]</code> — подсчёт\n"
                             "<code>/giftall МОНЕТ ДНЕЙ да</code> — начислить\n\n"
                             "Пример: <code>/giftall 5000 30 да</code> — 5 000 монет и бустеры всем, кто заходил за 30 дней.",
                             parse_mode="HTML")
        return
    confirm = len(parts) > 3 and parts[3].lower() in ('да', 'yes')
    if amount < 0 or amount > 100000 or days < 1 or days > 365:
        await message.answer("❌ Монет 0–100 000, дней 1–365.")
        return
    import aiohttp
    from datetime import datetime, timezone, timedelta
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time_module.time() * 1000)
    key = "gift_" + datetime.now(timezone(timedelta(hours=3))).strftime('%Y%m%d')
    try:
        async with aiohttp.ClientSession() as session:
            lb = await get_leaderboard_cached(session, base, max_age_ms=300000)
            async with session.get(f"{base}/banned.json{FB_AUTH}") as r:
                banned = await r.json() or {}
            pids = [pid for pid, v in (lb or {}).items()
                    if isinstance(v, dict) and pid.startswith('tg_') and now_ms - int(v.get('ts') or 0) <= days * 86400000
                    and not is_ban_active(banned.get(pid[3:]), now_ms)]
            usd = len(pids) * amount / 100000 * usdt_per_unit()
            if not confirm:
                await message.answer(f"🎁 Подарок: {amount:,} монет + бустеры ({', '.join(GIFT_BOOSTS)})\n"
                                     f"Получат: {len(pids):,} игроков (заходили за {days} дн., без забаненных)\n"
                                     f"Всего монет: {len(pids) * amount:,} — если все выведут на Пруду, до ${usd:,.0f}\n\n"
                                     f"Начислить: /giftall {amount} {days} да")
                return
            async with session.get(f"{base}/gifts_log/{key}.json{FB_AUTH}") as r:
                if await r.json():
                    await message.answer(f"⚠️ Подарок {key} сегодня уже начислен — второй раз не начисляю.")
                    return
            await session.put(f"{base}/gifts_log/{key}.json{FB_AUTH}",
                              json={'amount': amount, 'days': days, 'players': len(pids), 'ts': now_ms})
            failed = 0
            for i in range(0, len(pids), 400):
                chunk = pids[i:i + 400]
                body_r = {f"{pid}/{key}": amount for pid in chunk} if amount > 0 else {}
                body_b = {f"{pid}/{b}": True for pid in chunk for b in GIFT_BOOSTS}
                for path, body in (('pending_rewards', body_r), ('pending_boosts', body_b)):
                    if not body:
                        continue
                    for attempt in range(3):
                        async with session.patch(f"{base}/{path}.json{FB_AUTH}", json=body) as w:
                            if w.status == 200:
                                break
                        await asyncio.sleep(1 + attempt)
                    else:
                        failed += len(chunk)
        await message.answer(f"✅ Подарок начислен: {len(pids):,} игроков × {amount:,} монет + бустеры.\n"
                             f"Игроки получат его при следующем заходе в игру."
                             + (f"\n⚠️ Не записалось для {failed} — повтори позже или напиши Claude." if failed else ""))
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('givepurchase'))
async def givepurchase_command(message: types.Message):
    """/givepurchase ID ПАКЕТ — выдать оплаченный пакет монет вручную (21.10.2026), если запись покупки не
    прошла. Как настоящая покупка: pending_purchases → в баланс, но НЕ в totalEarned (турнир недели) —
    /addcoins для этого не годится, он идёт в «Заработано» и сдвинул бы турнир."""
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()[1:]
    if len(args) < 2 or not args[0].isdigit() or args[1] not in COIN_PACKS:
        await message.answer("Использование: <code>/givepurchase ID ПАКЕТ</code>\nПакеты: " +
                             ", ".join(f"{k} ({v[0]}⭐ → {v[1]:,}×множитель)" for k, v in COIN_PACKS.items()), parse_mode="HTML")
        return
    user_id, pack_id = args[0], args[1]
    stars, base_coins = COIN_PACKS[pack_id]
    mult = await get_location_mult(user_id)
    coins_amount = base_coins * mult
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time_module.time() * 1000)
    async with aiohttp.ClientSession() as session:
        async with session.put(f"{base}/pending_purchases/tg_{user_id}/manual_{now_ms}.json{FB_AUTH}",
                               json={'coins': coins_amount, 'stars': stars, 'pack': pack_id, 'ts': now_ms, 'manual': True}) as resp:
            ok = resp.status in (200, 204)
    if not ok:
        await message.answer(f"❌ Не записалось (Firebase {resp.status}) — попробуй ещё раз через минуту.")
        return
    try:
        await bot.send_message(int(user_id),
            f"✅ Покупка зачислена: 💰 {coins_amount:,} монет — открой игру.\n✅ Your purchase is credited: 💰 {coins_amount:,} coins — open the game.".replace(',', ' '),
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))]]))
    except Exception as e:
        print(f"[givepurchase] notify {user_id}: {e}")
    await message.answer(f"✅ ID {user_id}: {coins_amount:,} монет ({stars}⭐, ×{mult}) — придут при входе в игру, игроку написал.")


@dp.message(Command('takecoins'))
async def takecoins_command(message: types.Message):
    """
    /takecoins ID СУММА [КОШЕЛЁК] [да] — списать монеты вручную (21.10.2026). С кошельком — это ручной
    вывод: запись в withdrawals_log (видно в /playerinfo и «Истории выплат»), кошелёк за игроком, лимит
    Пруда, расход в /finance, 10% рефереру — как у обычного вывода, только без комиссии ⭐. USDT Саша
    отправляет сам. Без «да» — только предпросмотр. Повод: вывод @Sepehr1olia не прошёл из-за сбоя записи.
    """
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()[1:]
    confirm = bool(args) and args[-1].lower() in ('да', 'yes')
    if confirm:
        args = args[:-1]
    if len(args) < 2 or not args[0].isdigit():
        await message.answer("Использование:\n<code>/takecoins ID СУММА</code> — просто списать монеты\n"
                             "<code>/takecoins ID СУММА КОШЕЛЁК</code> — ручной вывод (списать + записать вывод)\n"
                             "Сначала покажу, что будет; выполнить — то же самое и в конце <code>да</code>.", parse_mode="HTML")
        return
    user_id = args[0]
    try:
        amount = int(args[1])
    except ValueError:
        await message.answer("❌ Сумма должна быть целым числом")
        return
    if amount <= 0:
        await message.answer("❌ Сумма должна быть больше нуля")
        return
    wallet = args[2] if len(args) > 2 else ''
    balance = await get_coin_balance(user_id)
    usdt_amount = 0
    owner_note = ''
    if wallet:
        mult = await get_location_mult(user_id)
        usdt_amount = round(amount / await get_exchange_rate(user_id, mult) * usdt_per_unit(), 5)
        other = await wallet_owner_other(user_id, wallet)
        if other:
            owner_note = f"\n⚠️ Этот кошелёк уже записан за другим игроком: ID {other}"
    what = (f"ручной вывод: {amount:,} монет → ${usdt_amount} USDT\n👛 {wallet}" if wallet
            else f"списание {amount:,} монет (без вывода)")
    if not confirm:
        await message.answer(f"🔎 ID {user_id}: на балансе {balance:,.2f} монет\nБудет: {what}{owner_note}\n\n"
                             f"Выполнить: <code>/takecoins {user_id} {amount}{(' ' + wallet) if wallet else ''} да</code>",
                             parse_mode="HTML")
        return
    st = await deduct_coin_balance_status(user_id, amount)
    if st != 'ok':
        await message.answer("❌ Не списано: " + ("на балансе меньше этой суммы." if st == 'insufficient'
                                                  else "сбой записи в базу — попробуй ещё раз через минуту."))
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time_module.time() * 1000)
    problems = []
    try:
        async with aiohttp.ClientSession() as session:
            await session.post(f"{base}/action_logs/tg_{user_id}.json{FB_AUTH}", json={
                "ts": now_ms, "coins_before": balance, "coins_after": round((balance or 0) - amount, 2),
                "n_actions": 1, "src": "admin_take",
                "details": [f"Админ списал {amount} монет" + (f" — ручной вывод USDT → {wallet}" if wallet else "")]})
            if wallet:
                async with session.post(f"{base}/withdrawals_log.json{FB_AUTH}", json={
                        "amount": amount, "usdt": usdt_amount, "currency": "usdt", "wallet": wallet,
                        "ts": now_ms, "user_id": str(user_id), "manual": True}) as r:
                    if r.status != 200:
                        problems.append(f"запись вывода в withdrawals_log ({r.status})")
                await session.delete(f"{base}/pending_exchanges/tg_{user_id}.json{FB_AUTH}")
                async with session.get(f"{base}/referrals/used/{user_id}.json{FB_AUTH}") as r:
                    referrer_id = await r.json()
                if referrer_id and not await user_is_banned(referrer_id):  # 08.11: забаненному рефереру бонусы не начисляем — его доля пропадает
                    await session.put(f"{base}/ref_bonuses/tg_{referrer_id}/ref_bonus_{user_id}_{now_ms}.json{FB_AUTH}",
                                      json={"amount": round(amount * 0.1 * 100) / 100, "from": f"ID:{user_id}"})
    except Exception as e:
        problems.append(f"запись истории: {e}")
    if wallet:
        await wallet_claim(user_id, wallet)
        await award_withdrawal_badges(user_id, usdt_amount, now_ms)
        if await get_location_mult(user_id) == 1 and await change_pond_withdrawn(user_id, amount) != 'ok':
            problems.append(f"счётчик лимита Пруда (+{amount}) — pond_withdrawn/tg_{user_id}")
        if usdt_amount > 0:
            await log_finance('expense', 'withdrawal_usdt', usdt_amount, note=f"ручной вывод USDT → {wallet}")
    text = f"✅ Списано {amount:,} монет у ID {user_id} (было {balance:,.2f})."
    if wallet:
        text += (f"\n💸 Вывод записан. Отправь ${usdt_amount} USDT на\n<code>{wallet}</code>\n"
                 f"потом можно уведомить игрока: <code>/pay {user_id} {usdt_amount}</code>")
    if problems:
        text += "\n⚠️ Не записалось: " + "; ".join(problems)
    await message.answer(text, parse_mode="HTML")


@dp.message(Command('addcoins'))
async def addcoins_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    text = message.text.strip().split()
    if len(text) < 3:
        await message.answer(
            "Использование:\n<code>/addcoins @username СУММА</code>\n\nПример:\n<code>/addcoins @nikolanaz 500</code>",
            parse_mode="HTML"
        )
        return
    username = text[1].lstrip('@').lower()
    try:
        amount = int(text[2])
    except ValueError:
        await message.answer("❌ Сумма должна быть числом")
        return

    import aiohttp
    try:
        base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                data = await resp.json()

        user_id = None
        if data:
            for v in data.values():
                if str(v.get('username', '')).lower() == username:
                    user_id = str(v.get('userId'))
                    break

        if not user_id:
            found_names = [str(v.get('username', '')) for v in data.values() if v.get('username')] if data else []
            await message.answer(f"❌ Игрок @{username} не найден.\nИмена в базе: {', '.join(found_names[:10])}")
            return

        # Записываем в pending_rewards — игра заберёт при следующем входе
        async with aiohttp.ClientSession() as session:
            await session.put(
                f"{base}/pending_rewards/tg_{user_id}/admin_compensation.json{FB_AUTH}",
                json=amount
            )

        # Уведомляем игрока
        try:
            await bot.send_message(
                int(user_id),
                f"🎁 <b>Администратор начислил тебе {amount} монет!</b>\n\n"
                f"Зайди в игру чтобы получить их 👇",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                    InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
                ]])
            )
        except Exception:
            pass

        await message.answer(f"✅ @{username} (ID: {user_id}) получит 🪙{amount} монет при следующем входе в игру")

    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('addknife'))
async def addknife_command(message: types.Message):
    """
    Зеркалит /addcoins, но для ножей — те не идут через pending_rewards (тот узел сервер
    трактует строго как монеты, см. claim_bonuses в process_actions), а через отдельный
    pending_knives/{pid}/{локация}, который клиент разбирает сам в checkPendingKnives()
    (index.html) и раскладывает по нужной локации в knifeByLoc — начисление приходит при
    следующем входе в игру, то же самое поведение, что и у /addcoins.
    """
    if message.from_user.id != ADMIN_ID:
        return
    text = message.text.strip().split()
    if len(text) < 3:
        await message.answer(
            "Использование:\n<code>/addknife @username КОЛИЧЕСТВО [локация]</code>\n\n"
            "Локация необязательна — по умолчанию берётся текущая локация игрока.\n"
            f"Доступные локации: {', '.join(LOCATION_MULT.keys())}\n\n"
            "Пример:\n<code>/addknife @nikolanaz 5</code>\n<code>/addknife @nikolanaz 5 river</code>",
            parse_mode="HTML"
        )
        return
    username = text[1].lstrip('@').lower()
    try:
        amount = int(text[2])
    except ValueError:
        await message.answer("❌ Количество должно быть числом")
        return
    if amount <= 0:
        await message.answer("❌ Количество должно быть больше нуля")
        return

    location = None
    if len(text) > 3:
        location = text[3].lower()
        if location not in LOCATION_MULT:
            await message.answer(f"❌ Неизвестная локация «{location}». Доступные: {', '.join(LOCATION_MULT.keys())}")
            return

    import aiohttp
    try:
        base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                data = await resp.json()

        user_id = None
        if data:
            for v in data.values():
                if str(v.get('username', '')).lower() == username:
                    user_id = str(v.get('userId'))
                    break

        if not user_id:
            found_names = [str(v.get('username', '')) for v in data.values() if v.get('username')] if data else []
            await message.answer(f"❌ Игрок @{username} не найден.\nИмена в базе: {', '.join(found_names[:10])}")
            return

        if not location:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/saves/tg_{user_id}/loc.json{FB_AUTH}") as resp:
                    location = (await resp.json()) or 'pond'
            if location not in LOCATION_MULT:
                location = 'pond'

        # Читаем и прибавляем к уже накопленному в pending_knives — если ножи начислялись
        # несколько раз подряд, а игрок ещё не заходил, начисления должны сложиться, а не
        # затереть друг друга.
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/pending_knives/tg_{user_id}/{location}.json{FB_AUTH}") as resp:
                existing = await resp.json()
            existing = existing if isinstance(existing, (int, float)) else 0
            await session.put(
                f"{base}/pending_knives/tg_{user_id}/{location}.json{FB_AUTH}",
                json=existing + amount
            )

        # Уведомляем игрока
        try:
            await bot.send_message(
                int(user_id),
                f"🔪 <b>Администратор начислил тебе {amount} нож(ей) на локации «{location}»!</b>\n\n"
                f"Зайди в игру чтобы получить их 👇",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                    InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
                ]])
            )
        except Exception:
            pass

        await message.answer(f"✅ @{username} (ID: {user_id}) получит 🔪{amount} ножей на локации «{location}» при следующем входе в игру")

    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('resettournamentplayer'))
async def reset_tournament_player_command(message: types.Message):
    """
    Обнуляет прирост ОДНОГО игрока в текущем турнире недели, не трогая его баланс,
    totalEarned или бан — просто поднимает его личный tournament/baseline/{pid} до
    актуального totalEarned, так что его дельта в турнирном зачёте с этого момента
    становится 0. Дальнейший честный прогресс в турнире продолжит засчитываться —
    это не исключение из турнира навсегда, а именно обнуление уже накрученного.
    Использовать при подтверждённой находке жульничества в конкретном заходе (см.
    защиту earned_delta в /sync — реальный случай: ID 5460036614, +324,844 totalEarned
    за 5.5ч при снаряжении, не позволяющем такой доход органически).
    """
    if message.from_user.id != ADMIN_ID:
        return
    text = message.text.strip().split()
    if len(text) < 2:
        await message.answer(
            "Использование:\n<code>/resettournamentplayer @username</code> или <code>/resettournamentplayer ID</code>",
            parse_mode="HTML"
        )
        return
    arg = text[1].lstrip('@')

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                lb = await resp.json()

            uid = None
            if arg.isdigit():
                uid = arg
            elif lb:
                username = arg.lower()
                for v in lb.values():
                    if str(v.get('username', '')).lower() == username:
                        uid = str(v.get('userId'))
                        break
            if not uid:
                await message.answer(f"❌ Игрок @{arg} не найден в лидерборде. Попробуй по ID.")
                return

            pid = f"tg_{uid}"
            async with session.get(f"{base}/saves/{pid}/totalEarned.json{FB_AUTH}") as resp:
                current_total_earned = await resp.json()
            current_total_earned = float(current_total_earned or 0)

            async with session.get(f"{base}/tournament.json{FB_AUTH}") as resp:
                tourn = await resp.json()
            if not tourn or not tourn.get('active'):
                await message.answer("❌ Турнир недели сейчас не активен.")
                return

            old_baseline = (tourn.get('baseline') or {}).get(pid, 0)
            await session.patch(f"{base}/tournament.json{FB_AUTH}", json={
                f"baseline/{pid}": current_total_earned
            })

        removed_delta = round(current_total_earned - float(old_baseline or 0))
        await message.answer(
            f"✅ Обнулён прирост в турнире для ID {uid} (было baseline {old_baseline:,.0f}, "
            f"стало {current_total_earned:,.0f}). Списано {removed_delta:,} монет турнирного зачёта.\n"
            f"Баланс, totalEarned и бан игрока НЕ затронуты — только позиция в турнире."
        )
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('unlimitedenergy'))
async def unlimitedenergy_command(message: types.Message):
    """Включает/выключает безлимитную энергию игроку (тапы никогда не тратят энергию,
    регенерация по времени идёт как обычно) — /unlimitedenergy on|off @username|ID.
    Список хранится в config/unlimited_energy_ids (переживает рестарт бота, см.
    unlimited_energy_load), текущее множество в памяти (UNLIMITED_ENERGY_USER_IDS)
    обновляется сразу же, без ожидания следующего старта."""
    if message.from_user.id != ADMIN_ID:
        return
    parts = message.text.strip().split()
    if len(parts) < 3 or parts[1].lower() not in ('on', 'off'):
        current = ', '.join(str(u) for u in sorted(UNLIMITED_ENERGY_USER_IDS)) or '—'
        await message.answer(
            "Использование:\n<code>/unlimitedenergy on @username</code>\n<code>/unlimitedenergy off 123456789</code>\n\n"
            f"Сейчас безлимитная энергия у: {current}",
            parse_mode="HTML"
        )
        return
    turn_on = parts[1].lower() == 'on'
    arg = parts[2].lstrip('@')
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        user_id = None
        if arg.isdigit():
            user_id = arg
        else:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                    data = await resp.json()
            if data:
                for v in data.values():
                    if str(v.get('username', '')).lower() == arg.lower():
                        user_id = str(v.get('userId'))
                        break
        if not user_id:
            await message.answer(f"❌ Игрок {arg} не найден (ищем по username в leaderboard — если это ID, пришли числом).")
            return

        url = f"{base}/config/unlimited_energy_ids/{user_id}.json{FB_AUTH}"
        async with aiohttp.ClientSession() as session:
            if turn_on:
                await session.put(url, json=True)
            else:
                await session.delete(url)
        if turn_on:
            UNLIMITED_ENERGY_USER_IDS.add(int(user_id))
        else:
            UNLIMITED_ENERGY_USER_IDS.discard(int(user_id))
        await message.answer(f"✅ Безлимитная энергия для {user_id}: {'включена' if turn_on else 'выключена'}.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('addenergy'))
async def addenergy_command(message: types.Message):
    """
    Ручная компенсация энергии — в первую очередь для случаев, когда оплата Stars за
    заполнение энергии (boost_id == 'energyFull' в successful_payment) прошла, а энергия
    по какой-то причине не была выдана (реальный случай: игрок ID 829362447, 3 оплаты
    подряд — до фикса successful_payment такие сбои глушились молча, без всякого следа).
    Пишет energy тем же путём, что и сама покупка — напрямую в saves, до максимума
    (100 обычным игрокам, 150 с Premium).
    """
    if message.from_user.id != ADMIN_ID:
        return
    text = message.text.strip().split()
    if len(text) < 2:
        await message.answer(
            "Использование:\n<code>/addenergy @username</code> или <code>/addenergy 123456789</code>\n\n"
            "Заполняет энергию игрока до максимума (100 или 150 с Premium).",
            parse_mode="HTML"
        )
        return
    arg = text[1].lstrip('@')
    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        user_id = None
        if arg.isdigit():
            user_id = arg
        else:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                    data = await resp.json()
            if data:
                for v in data.values():
                    if str(v.get('username', '')).lower() == arg.lower():
                        user_id = str(v.get('userId'))
                        break

        if not user_id:
            await message.answer(f"❌ Игрок {arg} не найден (ищем по username в leaderboard — если это ID, пришли числом).")
            return

        pid = f"tg_{user_id}"
        max_energy = 150 if await is_premium(user_id) else 100
        async with aiohttp.ClientSession() as session:
            presp = await session.patch(f"{base}/saves/{pid}.json{FB_AUTH}", json={
                "energy": max_energy,
                "lastEnergyUpdate": int(time.time() * 1000)
            })
            if presp.status not in (200, 204):
                await message.answer(f"❌ Не удалось записать: {presp.status} {await presp.text()}")
                return

        try:
            await bot.send_message(
                int(user_id),
                "⚡ <b>Администратор восполнил тебе энергию до максимума!</b>",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                    InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
                ]])
            )
        except Exception:
            pass

        await message.answer(f"✅ ID {user_id}: энергия заполнена до {max_energy}.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('referrals'))
async def referrals_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    await message.answer("⏳ Загружаю данные реферальной системы...")
    import aiohttp
    from io import BytesIO
    from datetime import datetime, timezone
    try:
        base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
        async with aiohttp.ClientSession() as session:
            # Получаем структуру referrals/by
            async with session.get(f"{base}/referrals/by.json{FB_AUTH}") as resp:
                by_data = await resp.json()
            # Получаем leaderboard для имён
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                lb_data = await resp.json()

        # Строим словарь userId -> username
        id_to_name = {}
        if lb_data:
            for v in lb_data.values():
                uid = str(v.get('userId', ''))
                username = v.get('username', '')
                first_name = v.get('firstName', '')
                if username:
                    id_to_name[uid] = f"@{username}"
                elif first_name:
                    id_to_name[uid] = first_name
                else:
                    id_to_name[uid] = f"ID:{uid}"

        lines = []
        total_refs = 0
        if by_data:
            # Сортируем по количеству рефералов
            sorted_refs = sorted(by_data.items(), key=lambda x: len(x[1]) if isinstance(x[1], dict) else 0, reverse=True)
            for referrer_id, referrals in sorted_refs:
                if not isinstance(referrals, dict):
                    continue
                referrer_name = id_to_name.get(referrer_id, f"ID:{referrer_id}")
                ref_list = []
                for ref_id in referrals.keys():
                    ref_name = id_to_name.get(ref_id, f"ID:{ref_id}")
                    ref_list.append(ref_name)
                total_refs += len(ref_list)
                lines.append(f"{referrer_name} ({len(ref_list)} реф.):")
                for r in ref_list:
                    lines.append(f"  └ {r}")
                lines.append("")

        now = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')
        header = f"FishFarm — Реферальная система\nДата: {now}\nВсего приглашений: {total_refs}\n{'='*40}\n\n"
        content = header + ("\n".join(lines) if lines else "Рефералов пока нет.")
        filename = f"fishfarm_referrals_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M')}.txt"
        await message.answer_document(
            types.BufferedInputFile(content.encode('utf-8'), filename=filename),
            caption=f"👥 Всего приглашений: {total_refs}"
        )
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('starttournament'))
async def starttournament_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    await message.answer("⏳ Запускаю турнир...")
    import aiohttp, time
    from datetime import datetime, timezone, timedelta
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    started_at = int(time.time() * 1000)
    ends_at = started_at + 48 * 3600 * 1000  # 48 часов

    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                players = await resp.json()

            baseline = {}
            if players:
                for pid, v in players.items():
                    baseline[pid] = v.get('totalEarned', 0)

            await session.put(f"{base}/tournament.json{FB_AUTH}", json={
                "active": True,
                "startedAt": started_at,
                "endsAt": ends_at,
                "baseline": baseline
            })
            _TOURN_BASE_CACHE["checkedAt"] = 0  # новый турнир — перечитать список baseline

        ends_dt = datetime.fromtimestamp(ends_at / 1000, tz=timezone(timedelta(hours=3)))
        await message.answer(
            f"✅ Турнир запущен!\n🏆 Гонка на 48 часов — до {ends_dt.strftime('%d.%m.%Y %H:%M')} МСК\n"
            f"Игроки увидят баннер и таблицу турнира в разделе 🏆 Лидеры."
        )

        if not players:
            return

        text = (
            "🏆 <b>ТУРНИР НЕДЕЛИ НАЧАЛСЯ!</b>\n\n"
            "Заработай как можно больше монет за 48 часов! 🪙⚡\n\n"
            f"Призовой фонд — {sum(WEEKLY_TOURNAMENT_PRIZES)} Stars ⭐ на троих:\n"
            f"🥇 1 место — {WEEKLY_TOURNAMENT_PRIZES[0]}⭐\n"
            f"🥈 2 место — {WEEKLY_TOURNAMENT_PRIZES[1]}⭐\n"
            f"🥉 3 место — {WEEKLY_TOURNAMENT_PRIZES[2]}⭐\n"
            "\n"
            "Заходи в игру и проверь свою позицию в разделе 🏆 Лидеры!\n\n"
            "🇬🇧 <b>WEEKLY TOURNAMENT HAS STARTED!</b>\n\n"
            "Earn as many coins as you can in 48 hours! 🪙⚡\n\n"
            f"Prize pool — {sum(WEEKLY_TOURNAMENT_PRIZES)} Stars ⭐ for the top 3:\n"
            f"🥇 1st place — {WEEKLY_TOURNAMENT_PRIZES[0]}⭐\n"
            f"🥈 2nd place — {WEEKLY_TOURNAMENT_PRIZES[1]}⭐\n"
            f"🥉 3rd place — {WEEKLY_TOURNAMENT_PRIZES[2]}⭐\n"
            "\n"
            "Open the game and check your spot in the 🏆 Leaders section!"
        )
        keyboard = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
        ]])
        sent = 0
        for i, v in enumerate(players.values()):
            user_id = v.get('userId')
            if not user_id:
                continue
            try:
                await bot.send_message(user_id, text, parse_mode="HTML", reply_markup=keyboard)
                sent += 1
            except Exception:
                pass
            await asyncio.sleep(0.05)
        await message.answer(f"📨 Анонс отправлен {sent} игрокам.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('fixlbuid'))
async def fixlbuid_command(message: types.Message):
    """
    Точечный фикс: если запись leaderboard/{pid} существует, но в ней нет userId
    (например, из-за старого частичного PATCH, который создал узел только с одним
    полем) — /tournamentstats и другие места молча пропускают такого игрока.
    Эта команда просто дописывает userId, не трогая totalEarned/coins.
    Использование: /fixlbuid 8791844749
    """
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2 or not args[1].isdigit():
        await message.answer("Использование:\n<code>/fixlbuid 8791844749</code>", parse_mode="HTML")
        return
    target_id = args[1]
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            lb_url = f"{base}/leaderboard/tg_{target_id}.json{FB_AUTH}"
            async with session.get(lb_url) as resp:
                lb_entry = await resp.json()
            if not lb_entry:
                await message.answer(f"❌ Записи leaderboard/tg_{target_id} не существует вообще — тут нужен полноценный /actions от игрока, а не точечный фикс.")
                return
            if lb_entry.get('userId'):
                await message.answer(f"У {target_id} userId уже на месте ({lb_entry.get('userId')}), ничего не делал.")
                return
            await session.patch(lb_url, json={"userId": int(target_id)})
        await message.answer(f"✅ {target_id}: userId проставлен в leaderboard. totalEarned/coins не трогал.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('addtotalearned'))
async def addtotalearned_command(message: types.Message):
    """
    Ручное разовое доначисление totalEarned (и синхронизация leaderboard) на заданную
    сумму — для случаев, когда пропущенный доход посчитан вручную (например, по
    скриншотам чата), а не автоматически по флагам в базе. coins НЕ трогает.
    Использование: /addtotalearned 8791844749 2800
    """
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 3 or not args[1].isdigit():
        await message.answer("Использование:\n<code>/addtotalearned 8791844749 2800</code>", parse_mode="HTML")
        return
    target_id = args[1]
    try:
        amount = float(args[2])
    except ValueError:
        await message.answer("❌ Сумма должна быть числом.")
        return
    if amount <= 0 or amount > 1_000_000:
        await message.answer("❌ Некорректная сумма.")
        return

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            save_url = f"{base}/saves/tg_{target_id}.json{FB_AUTH}"
            new_total_earned = None
            for attempt in range(6):
                async with session.get(save_url, headers={"X-Firebase-ETag": "true"}) as r:
                    etag = r.headers.get("ETag")
                    sv = await r.json()
                sv = sv or {}
                merged = dict(sv)
                new_total_earned = round((float(sv.get('totalEarned', 0) or 0) + amount) * 100) / 100
                merged['totalEarned'] = new_total_earned
                headers = {"If-Match": etag} if etag else {}
                async with session.put(save_url, json=merged, headers=headers) as put_resp:
                    if put_resp.status == 412:
                        continue
                    if put_resp.status not in (200, 204):
                        await message.answer(f"❌ saves PUT failed: {put_resp.status}")
                        return
                    break

            await tournament_baseline_ensure(session, base, f"tg_{target_id}", float(sv.get('totalEarned', 0) or 0))
            try:
                await session.patch(f"{base}/leaderboard/tg_{target_id}.json{FB_AUTH}", json={
                    "totalEarned": round(new_total_earned),
                    "coins": round(float(merged.get('coins', 0) or 0)),
                    "userId": int(target_id)
                })
            except Exception:
                pass

        await message.answer(
            f"✅ {target_id}: totalEarned +{amount:,.0f} → теперь {new_total_earned:,.0f}\n"
            f"Лидерборд обновлён. coins не трогали."
        )
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('fixmissedref'))
async def fixmissedref_command(message: types.Message):
    """
    Одноразовая ручная компенсация для игроков, задетых багом: бонус +1000 за прокачку
    удочки реферала до ур.2 раньше писался ТОЛЬКО в coins, не в totalEarned — из-за
    этого доход был реальным (баланс рос), но невидимым для лидерборда/турниров.
    Баг исправлен для новых начислений; эта команда добивает totalEarned+leaderboard
    задним числом для уже накопленных, но не учтённых бонусов.
    НЕ трогает coins (он уже корректен) — только totalEarned и leaderboard.
    Использование: /fixmissedref 8791844749
    """
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2 or not args[1].isdigit():
        await message.answer("Использование:\n<code>/fixmissedref 8791844749</code>", parse_mode="HTML")
        return
    referrer_id = args[1]
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            # Список рефералов этого игрока
            async with session.get(f"{base}/referrals/by/{referrer_id}.json{FB_AUTH}") as resp:
                refs = await resp.json()
            if not refs:
                await message.answer(f"У {referrer_id} нет рефералов в базе.")
                return

            # Считаем, сколько из них реально принесли бонус за удочку ур.2
            rewarded_count = 0
            for ref_uid in refs.keys():
                async with session.get(f"{base}/referrals/rod2_rewarded/{ref_uid}.json{FB_AUTH}") as resp:
                    flag = await resp.json()
                if flag:
                    rewarded_count += 1

            if rewarded_count == 0:
                await message.answer(f"У {referrer_id} нет начислений за удочку ур.2 — доначислять нечего.")
                return

            missing_amount = rewarded_count * 1000

            # Доначисляем totalEarned (ETag-защищённо, coins НЕ трогаем — он уже верный)
            save_url = f"{base}/saves/tg_{referrer_id}.json{FB_AUTH}"
            new_total_earned = None
            for attempt in range(6):
                async with session.get(save_url, headers={"X-Firebase-ETag": "true"}) as r:
                    etag = r.headers.get("ETag")
                    sv = await r.json()
                sv = sv or {}
                merged = dict(sv)
                new_total_earned = round((float(sv.get('totalEarned', 0) or 0) + missing_amount) * 100) / 100
                merged['totalEarned'] = new_total_earned
                headers = {"If-Match": etag} if etag else {}
                async with session.put(save_url, json=merged, headers=headers) as put_resp:
                    if put_resp.status == 412:
                        continue
                    if put_resp.status not in (200, 204):
                        await message.answer(f"❌ saves PUT failed: {put_resp.status}")
                        return
                    break

            # Синхронизируем лидерборд тем же значением
            await tournament_baseline_ensure(session, base, f"tg_{referrer_id}", float(sv.get('totalEarned', 0) or 0))
            try:
                await session.patch(f"{base}/leaderboard/tg_{referrer_id}.json{FB_AUTH}", json={
                    "totalEarned": round(new_total_earned),
                    "coins": round(float(merged.get('coins', 0) or 0)),
                    "userId": int(referrer_id)
                })
            except Exception:
                pass

        await message.answer(
            f"✅ Готово для {referrer_id}:\n"
            f"Найдено начислений за удочку ур.2: {rewarded_count} × 1000 = {missing_amount:,} монет\n"
            f"totalEarned доначислен, лидерборд обновлён.\n"
            f"coins не трогали — он уже был корректным."
        )
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


async def _settle_weekly_tournament(session, base, t):
    """
    Подводит итоги «турнира недели» (общеигровой, /starttournament, 48ч) — та же выборка
    и сортировка, что в /tournamentstats (прирост totalEarned от baseline), плюс призовые
    из WEEKLY_TOURNAMENT_PRIZES (1/2/3 место). Раньше турнир просто «протухал» по endsAt
    без какого-либо автоматического подведения итогов — Саша каждый раз проверял
    /tournamentstats вручную и сам решал, кому и сколько отправить звёзд.

    Ставит active=False ПЕРВЫМ отдельным PATCH, до рассылки — если рассылка ниже упадёт
    (сеть/Telegram), фоновая задача (weekly_tournament_loop) не увидит снова active=True
    и не попытается подвести итоги повторно на следующей минуте, то есть не разошлёт
    объявление и не задвоит расход в finance_log.
    """
    async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
        players = await resp.json()
    players = players or {}
    baseline = t.get('baseline') or {}

    results = []
    for pid, v in players.items():
        if not isinstance(v, dict):
            continue
        uid = v.get('userId')
        if not uid:
            continue
        delta = (v.get('totalEarned', 0) or 0) - (baseline.get(pid, 0) or 0)
        if delta <= 0:
            continue
        username = v.get('username')
        first_name = v.get('firstName')
        display = f"@{username}" if username else (first_name or f"ID:{uid}")
        results.append((display, delta, uid))

    await session.patch(f"{base}/tournament.json{FB_AUTH}",
                         json={"active": False, "settledAt": int(time_module.time() * 1000)})

    if not results:
        text = "🏆 Турнир недели завершён — никто не заработал монет за время турнира, приз не выплачивается."
        if ADMIN_ID:
            try:
                await bot.send_message(ADMIN_ID, text)
            except Exception:
                pass
        await notify_support_group(text)
        return

    results.sort(key=lambda x: x[1], reverse=True)
    results = await tournament_drop_banned(results, lambda x: x[2], 3)
    medals = ['🥇', '🥈', '🥉']
    top = results[:3]
    lines = []
    total_stars = 0
    for i, (name, delta, _uid) in enumerate(top):
        prize = WEEKLY_TOURNAMENT_PRIZES[i] if i < len(WEEKLY_TOURNAMENT_PRIZES) else 0
        total_stars += prize
        lines.append(f"{medals[i]} {name} — {delta:,} монет — {prize}⭐")

    text = "🏆 Турнир недели завершён! Нужно вручную отправить звёзды победителям:\n" + "\n".join(lines)
    if ADMIN_ID:
        try:
            await bot.send_message(ADMIN_ID, text)
        except Exception:
            pass
    for i, (name, delta, w_uid) in enumerate(top):
        prize = WEEKLY_TOURNAMENT_PRIZES[i] if i < len(WEEKLY_TOURNAMENT_PRIZES) else 0
        await notify_star_payout(w_uid, name, prize, f"турнир недели, {i + 1} место ({delta:,} монет)")
        try:
            _tp_pid = f"tg_{w_uid}"
            _tp_now = int(time_module.time() * 1000)
            _tp_counts = await bump_badge_stats(_tp_pid, {'prizeCount': 1})
            await check_counter_badges(_tp_pid, _tp_counts, _tp_now)
            _tp_key = t.get('startedAt') or t.get('endsAt') or _tp_now
            await award_named_badge(_tp_pid, f'tour_place_{i + 1}', _tp_key,
                                     {'place': i + 1, 'delta': delta, 'name': name}, _tp_now)
        except Exception as e:
            print(f"[badges] tour_place {w_uid}: {e}")

    if total_stars > 0:
        top_names = ", ".join(n for n, _, _ in top)
        await log_finance('expense', 'weekly_tournament', total_stars * STAR_TO_USD,
                           note=f"турнир недели, топ-3: {top_names}", stars=total_stars, session=session)

    # 26.10.2026: автоматической рассылки итогов игрокам НЕТ (Саша передумал после 23.10) — он сам пересылает
    # сводку сюда, Claude составляет текст, рассылка вручную через /broadcast.


@dp.message(Command('stoptournament'))
async def stoptournament_command(message: types.Message):
    """
    Досрочная остановка турнира недели. Раньше просто гасила active=False без подведения
    итогов ("Итоги — командой /tournamentstats"), но сам турнир и так завершается
    автоматически через 48ч (weekly_tournament_loop) с полным подведением итогов и
    уведомлением — эта команда теперь делает ТО ЖЕ САМОЕ, просто раньше срока.
    """
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/tournament.json{FB_AUTH}") as resp:
                t = await resp.json()
            if not isinstance(t, dict) or not t.get('active'):
                await message.answer("Турнир сейчас не активен — нечего останавливать.")
                return
            await message.answer("⏳ Останавливаю турнир и подвожу итоги...")
            await _settle_weekly_tournament(session, base, t)
        await message.answer("✅ Турнир остановлен досрочно, итоги и суммы отправлены тебе и в группу поддержки.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('tournamentstats'))
async def tournamentstats_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    await message.answer("⏳ Загружаю рейтинг турнира...")
    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/tournament.json{FB_AUTH}") as resp:
                t = await resp.json()
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                players = await resp.json()

        if not t or not players:
            await message.answer("Турнир ещё не запускался или нет игроков.")
            return

        baseline = t.get('baseline') or {}

        results = []
        for pid, v in players.items():
            uid = v.get('userId')
            if not uid:
                continue  # без настоящего Telegram ID — не легитимный игрок, пропускаем
            earned_now = v.get('totalEarned', 0)
            start_earned = baseline.get(pid, 0)
            delta = earned_now - start_earned
            if delta <= 0:
                continue
            username = v.get('username')
            first_name = v.get('firstName')
            if username:
                display = f"@{username}"
            elif first_name:
                display = first_name
            else:
                display = f"ID:{uid}"
            results.append((display, delta, uid))

        if not results:
            await message.answer("Пока никто не поймал рыбу в рамках турнира.")
            return

        results.sort(key=lambda x: x[1], reverse=True)
        results = await tournament_drop_banned(results, lambda x: x[2], 15)
        medals = ['🥇', '🥈', '🥉']
        lines = []
        for i, (name, delta, _uid) in enumerate(results[:15]):
            medal = medals[i] if i < 3 else f"{i+1}."
            lines.append(f"{medal} {name} — {delta:,} монет")

        status = "🟢 Активен" if t.get('active') and t.get('endsAt', 0) > int(time.time() * 1000) else "🔴 Завершён"
        text = f"🏆 Турнир недели — {status}\n\n" + "\n".join(lines)
        await message.answer(text)
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


FINANCE_CATEGORY_LABELS = {
    'stars_payment': '⭐ Оплаты Stars',
    'withdrawal_usdt': '💵 Выводы USDT',
    'jackpot': '🎰 Джекпот',
    'clan_tournament': '🏆 Клановые турниры — выплаты',
    'clan_tournament_refund': '↩️ Клановые турниры — возвраты',
    'weekly_tournament': '🏆 Турнир недели',
    'big_fishing': '🎣 Большая рыбалка',
    'clan_month': '🛡 Клан месяца',
}


@dp.message(Command('finance'))
async def finance_command(message: types.Message):
    """
    Отчёт по доходам/расходам бизнеса в USD (с 1 октября 2026 ведём именно так — см.
    log_finance выше для того, откуда берутся строки). Все суммы в Stars переведены в
    USD по курсу STAR_TO_USD (оценочный, см. константу) на момент события; USDT-выводы
    учтены как есть, без пересчёта. Ручные расходы (хостинг и т.п.) — через /addexpense.
    Использование:
      /finance — за всё время
      /finance today — сегодня (по календарным суткам МСК)
      /finance week — последние 7 дней
      /finance month — последние 30 дней (скользящее окно, НЕ календарный месяц)
      /finance month N — календарный месяц номер N (1-12) текущего года, например
      "/finance month 9" — весь сентябрь с 1 по 30 число включительно. Если N больше
      текущего месяца (просишь месяц, который в этом году ещё не наступил), берём этот
      месяц ПРОШЛОГО года — так удобнее спрашивать декабрь в январе следующего года.
    """
    if message.from_user.id != ADMIN_ID:
        return
    raw = message.text.strip()[len('/finance'):].strip()
    tokens = raw.split()
    now_ms = int(time_module.time() * 1000)
    cutoff_end = None  # None = без верхней границы (до текущего момента)

    if not tokens:
        cutoff = 0
        period_label = "за всё время"
    elif tokens[0].lower() == 'today':
        # Начало суток по МСК (UTC+3) — тот же сдвиг, что и у дневного бонуса в /actions.
        cutoff = ((now_ms + 3 * 3600000) // 86400000) * 86400000 - 3 * 3600000
        period_label = "сегодня"
    elif tokens[0].lower() == 'week':
        cutoff = now_ms - 7 * 86400000
        period_label = "за 7 дней"
    elif tokens[0].lower() == 'month' and len(tokens) > 1 and tokens[1].isdigit():
        month_num = int(tokens[1])
        if not (1 <= month_num <= 12):
            await message.answer("❌ Номер месяца должен быть от 1 до 12.")
            return
        from datetime import datetime, timezone, timedelta
        tz = timezone(timedelta(hours=3))  # МСК/Израиль — тот же сдвиг, что и везде в боте
        now_local = datetime.fromtimestamp(now_ms / 1000, tz=tz)
        year = now_local.year
        if month_num > now_local.month:
            year -= 1  # месяц ещё не наступил в этом году — значит, спрашивают прошлогодний
        start_local = datetime(year, month_num, 1, tzinfo=tz)
        end_local = datetime(year + 1, 1, 1, tzinfo=tz) if month_num == 12 else datetime(year, month_num + 1, 1, tzinfo=tz)
        cutoff = int(start_local.timestamp() * 1000)
        cutoff_end = int(end_local.timestamp() * 1000)
        month_names = ['январь', 'февраль', 'март', 'апрель', 'май', 'июнь',
                        'июль', 'август', 'сентябрь', 'октябрь', 'ноябрь', 'декабрь']
        period_label = f"{month_names[month_num - 1]} {year}"
    elif tokens[0].lower() == 'month':
        cutoff = now_ms - 30 * 86400000
        period_label = "за 30 дней"
    else:
        cutoff = 0
        period_label = "за всё время"

    await message.answer("⏳ Считаю...")
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/finance_log.json{FB_AUTH}") as resp:
                log = await resp.json()
    except Exception as e:
        await message.answer(f"❌ Ошибка чтения finance_log: {e}")
        return

    log = log or {}
    income_by_cat, expense_by_cat = {}, {}
    income_ton_by_cat, expense_ton_by_cat = {}, {}
    total_income = total_expense = 0.0
    for entry in log.values():
        if not isinstance(entry, dict):
            continue
        ts = entry.get('ts', 0)
        if ts < cutoff or (cutoff_end is not None and ts >= cutoff_end):
            continue
        amt = float(entry.get('amountUsd', 0) or 0)
        ton_amt = entry.get('ton')
        cat = entry.get('category', '?')
        if entry.get('type') == 'income':
            income_by_cat[cat] = income_by_cat.get(cat, 0) + amt
            total_income += amt
            if ton_amt is not None:
                income_ton_by_cat[cat] = income_ton_by_cat.get(cat, 0) + float(ton_amt)
        elif entry.get('type') == 'expense':
            expense_by_cat[cat] = expense_by_cat.get(cat, 0) + amt
            total_expense += amt
            if ton_amt is not None:
                expense_ton_by_cat[cat] = expense_ton_by_cat.get(cat, 0) + float(ton_amt)

    def _fmt(by_cat, ton_by_cat=None):
        lines_ = []
        for cat, amt in sorted(by_cat.items(), key=lambda x: -x[1]):
            label = FINANCE_CATEGORY_LABELS.get(cat, cat)
            has_ton = bool(ton_by_cat and cat in ton_by_cat)
            if has_ton and amt == 0:
                # Только TON, без пересчёта в доллары (09.12, просьба Саши — getgems
                # пишется без оценки по курсу TON_USD_RATE, он слишком пляшет).
                lines_.append(f"  {label} — {ton_by_cat[cat]:,.4f} TON")
            else:
                # Сумма в $ — по курсу TON_USD_RATE на момент записи (оценочно, курс пляшет).
                # Сумма в TON — настоящая, без пересчёта, чтобы прикинуть по курсу на сегодня самому.
                ton_suffix = f" ({ton_by_cat[cat]:,.4f} TON)" if has_ton else ""
                lines_.append(f"  {label} — ${amt:,.2f}{ton_suffix}")
        return lines_ or ["  (нет данных)"]

    lines = [f"💰 <b>Финансовый отчёт — {period_label}</b>", ""]
    lines.append(f"📈 Доход: ${total_income:,.2f}")
    lines.extend(_fmt(income_by_cat, income_ton_by_cat))
    lines.append("")
    lines.append(f"📉 Расход: ${total_expense:,.2f}")
    lines.extend(_fmt(expense_by_cat, expense_ton_by_cat))
    lines.append("")
    net = total_income - total_expense
    sign = "✅" if net >= 0 else "⚠️"
    lines.append(f"{sign} Итого: ${net:,.2f}")

    await message.answer("\n".join(lines), parse_mode="HTML")


@dp.message(Command('addexpense'))
async def addexpense_command(message: types.Message):
    """
    Ручное добавление расхода в finance_log — для того, что бот не видит сам: хостинг
    (Railway, Claude, Firebase), другие подписки/сервисы, разовые траты.
    Использование: /addexpense категория сумма_в_usd [заметка]
    """
    if message.from_user.id != ADMIN_ID:
        return
    parts = message.text.strip().split(maxsplit=3)
    if len(parts) < 3:
        await message.answer(
            "Использование: <code>/addexpense категория сумма [заметка]</code>\n"
            "Например: <code>/addexpense railway 5 хостинг бота, сентябрь</code>",
            parse_mode="HTML")
        return
    category = parts[1].lower()
    try:
        amount = float(parts[2])
    except ValueError:
        await message.answer("❌ Сумма должна быть числом (в USD).")
        return
    if amount <= 0:
        await message.answer("❌ Сумма должна быть больше нуля.")
        return
    note = parts[3] if len(parts) > 3 else ''
    await log_finance('expense', category, amount, note=note)
    await message.answer(f"✅ Записано в расходы: ${amount:.2f} ({category})" + (f" — {note}" if note else ""))


@dp.message(Command('addincome'))
async def addincome_command(message: types.Message):
    """Ручное добавление дохода в finance_log — на случай, если что-то не учлось автоматически."""
    if message.from_user.id != ADMIN_ID:
        return
    parts = message.text.strip().split(maxsplit=3)
    if len(parts) < 3:
        await message.answer(
            "Использование: <code>/addincome категория сумма [заметка]</code>",
            parse_mode="HTML")
        return
    category = parts[1].lower()
    try:
        amount = float(parts[2])
    except ValueError:
        await message.answer("❌ Сумма должна быть числом (в USD).")
        return
    if amount <= 0:
        await message.answer("❌ Сумма должна быть больше нуля.")
        return
    note = parts[3] if len(parts) > 3 else ''
    await log_finance('income', category, amount, note=note)
    await message.answer(f"✅ Записано в доходы: ${amount:.2f} ({category})" + (f" — {note}" if note else ""))


@dp.message(Command('clantournaments'))
async def clantournaments_command(message: types.Message):
    """
    Список всех незавершённых клановых турниров (funding/open/matching/running) с ID —
    чтобы найти зависший турнир и продвинуть его вручную через /clanforce.
    """
    if message.from_user.id != ADMIN_ID:
        return
    await message.answer("⏳ Загружаю список клановых турниров...")
    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/clan_tournaments.json{FB_AUTH}") as resp:
                all_t = await resp.json()
            all_t = all_t or {}
            now_ms = int(time.time() * 1000)
            active = {tid: t for tid, t in all_t.items() if isinstance(t, dict) and t.get('status') not in ('settled', 'expired')}
            if not active:
                await message.answer("Активных клановых турниров сейчас нет.")
                return

            status_labels = {
                'funding': '🟡 Сбор взносов',
                'open': '🔵 В списке (ждёт соперника)',
                'matching': '🟠 Соперник собирает состав',
                'running': '🟢 Гонка идёт',
            }
            deadline_field = {
                'funding': 'fundingDeadline',
                'open': 'listExpiresAt',
                'matching': 'matchingDeadline',
                'running': 'matchEndsAt',
            }
            lines = []
            for tid, t in sorted(active.items(), key=lambda kv: kv[1].get('number', 0) or 0):
                status = t.get('status', '?')
                label = status_labels.get(status, status)
                number = t.get('number')
                num_str = f"#{number}" if number else tid[:8]
                init_name = t.get('initiatorClanName', '?')
                acc_name = t.get('acceptedByClanName')
                amount = t.get('amountPerPerson', 0)
                vs = f"«{init_name}» vs «{acc_name}»" if acc_name else f"«{init_name}» (ждёт соперника)"
                field = deadline_field.get(status)
                time_left = ""
                if field and t.get(field):
                    left_ms = t[field] - now_ms
                    if left_ms > 0:
                        time_left = f" · осталось ~{max(1, left_ms // 3600000)}ч"
                    else:
                        time_left = " · ⚠️ дедлайн прошёл, ждёт фоновой проверки (или зависла — можно /clanforce)"

                participants_a = t.get('participantsA') or {}
                participants_b = t.get('participantsB') or {}
                players_line = ""
                if status in ('matching', 'running'):
                    players_line = f"\n👥 {len(participants_a)} vs {len(participants_b)}"
                elif status in ('funding', 'open'):
                    players_line = f"\n👥 {len(participants_a)} игроков собрано"

                score_line = ""
                if status == 'running':
                    try:
                        live = await _tournament_live_catches(session, base, t)
                        score_a = sum(live.get(p, 0) for p in participants_a.keys())
                        score_b = sum(live.get(p, 0) for p in participants_b.keys())
                        if score_a == int(score_a):
                            score_a = int(score_a)
                        if score_b == int(score_b):
                            score_b = int(score_b)
                        if score_a == score_b:
                            lead = "🤝 ничья"
                        elif score_a > score_b:
                            lead = f"впереди «{init_name}»"
                        else:
                            lead = f"впереди «{acc_name}»"
                        score_line = f"\n⚡ {score_a} : {score_b} — {lead}"
                    except Exception:
                        score_line = ""
                lines.append(f"{label} {num_str} — {vs} — ⭐{amount}/чел{time_left}{players_line}{score_line}\nID: <code>{tid}</code>")
            text = "🛡️ Активные клановые турниры:\n\n" + "\n\n".join(lines) + "\n\nПринудительно продвинуть: /clanforce ID"
            await message.answer(text, parse_mode="HTML")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('bigfishingstatus'))
async def bigfishingstatus_command(message: types.Message):
    """
    Статус текущего раунда «Большой рыбалки» — сколько собрано в наборе, либо живой топ-5
    по улову, если раунд уже идёт.
    """
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/big_fishing/current.json{FB_AUTH}") as resp:
                bf = await resp.json()
            if not isinstance(bf, dict):
                await message.answer("Раунд «Большой рыбалки» ещё ни разу не создавался (появится с первым /noads... то есть с первым вступлением игрока).")
                return
            status = bf.get('status', '?')
            number = bf.get('number')
            participants = bf.get('participants') or {}
            if status == 'recruiting':
                await message.answer(f"🎣 «Большая рыбалка» #{number} — идёт набор: {len(participants)}/{BIG_FISHING_MAX_SLOTS} мест "
                                      f"(банк {len(participants) * BIG_FISHING_ENTRY_FEE}⭐).")
                return
            if status == 'active':
                baseline = bf.get('catchBaseline') or {}
                ends_at = bf.get('endsAt', 0)
                now_ms = int(time.time() * 1000)
                left_h = max(0, (ends_at - now_ms) // 3600000)

                async def _fetch(p):
                    async with session.get(f"{base}/leaderboard/{p}/caught.json{FB_AUTH}") as r:
                        v = await r.json()
                        return p, max(0, int(v or 0) - int(baseline.get(p, 0) or 0))

                results = await asyncio.gather(*[_fetch(p) for p in participants.keys()])
                ranked = sorted(results, key=lambda kv: -kv[1])[:5]
                lines = [f"{i+1}. {_tour_payer_label(participants.get(p, {}))} — {c} 🐟" for i, (p, c) in enumerate(ranked)]
                await message.answer(f"🎣 «Большая рыбалка» #{number} — идёт (осталось ~{left_h}ч).\n\nТоп-5:\n" + "\n".join(lines))
                return
            await message.answer(f"🎣 «Большая рыбалка» #{number} — статус: {status}.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('clanforce'))
async def clanforce_command(message: types.Message):
    """
    Принудительно продвигает конкретный клановый турнир по его текущему статусу —
    той же самой логикой/функциями, что использует фоновая clan_tournament_loop, только
    не дожидаясь дедлайна. Для зависшего турнира (что-то не сработало автоматически)
    вместо ручного вмешательства в Firebase.
    """
    if message.from_user.id != ADMIN_ID:
        return
    parts = message.text.strip().split(maxsplit=1)
    if len(parts) < 2:
        await message.answer(
            "Использование:\n<code>/clanforce ID_турнира</code>\n\n"
            "Продвигает турнир по текущему статусу той же логикой, что и фоновая проверка "
            "(funding→open, open→expired, matching→running/open, running→settled) — не дожидаясь дедлайна.\n"
            "Список турниров и их ID: /clantournaments",
            parse_mode="HTML"
        )
        return
    tournament_id = parts[1].strip()
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/clan_tournaments/{tournament_id}.json{FB_AUTH}") as resp:
                t = await resp.json()
            if not isinstance(t, dict):
                await message.answer("❌ Турнир с таким ID не найден.")
                return
            status = t.get('status')
            if status == 'funding':
                await _fixate_tournament(session, base, tournament_id)
                await message.answer(f"✅ Турнир {tournament_id} зафиксирован и опубликован в общий список (funding → open).")
            elif status == 'open':
                await _expire_open_tournament(session, base, tournament_id)
                await message.answer(f"✅ Турнир {tournament_id} принудительно закрыт как просроченный (open → expired), возврат разослан.")
            elif status == 'matching':
                required = t.get('requiredCount', 0)
                participants_b = t.get('participantsB') or {}
                if required and len(participants_b) >= required:
                    await _start_tournament_race(session, base, tournament_id)
                    await message.answer(f"✅ Турнир {tournament_id} запущен (matching → running).")
                else:
                    await _expire_matching_window(session, base, tournament_id)
                    await message.answer(f"✅ Окно сбора соперника для турнира {tournament_id} принудительно закрыто (matching → open), возврат разослан.")
            elif status == 'running':
                await _settle_tournament(session, base, tournament_id)
                await message.answer(f"✅ Турнир {tournament_id} принудительно завершён (running → settled), итоги и выплаты разосланы.")
            else:
                await message.answer(f"Турнир {tournament_id} уже в терминальном статусе «{status}» — действий не требуется.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('traffic'))
async def traffic_command(message: types.Message):
    """Сколько бот скачал из Firebase с момента запуска — по разделам базы, с прогнозом
    на сутки. /traffic reset — обнулить счётчик."""
    global _TRAFFIC_SINCE
    if message.from_user.id != ADMIN_ID:
        return
    if 'reset' in (message.text or ''):
        _TRAFFIC.clear()
        _TRAFFIC_SINCE = time_module.time()
        await message.answer("🔄 Счётчик трафика обнулён.")
        return
    hours = max((time_module.time() - _TRAFFIC_SINCE) / 3600, 1 / 60)
    total = sum(v[1] for v in _TRAFFIC.values())
    lines = [f"📊 Трафик Firebase (бот) за {hours:.1f} ч: {total / 1048576:,.1f} МБ",
             f"≈ {total / hours * 24 / 1073741824:,.2f} ГБ в сутки при таком темпе", ""]
    for key, (calls, size) in sorted(_TRAFFIC.items(), key=lambda kv: -kv[1][1])[:15]:
        avg = size / calls / 1024 if calls else 0
        share = size / total * 100 if total else 0
        lines.append(f"{share:4.1f}% · {size / 1048576:,.1f} МБ · {calls:,} запр. · ~{avg:,.1f} КБ\n   {key}")
    if not _TRAFFIC:
        lines.append("Пока ничего не скачано.")
    lines.append("\nℹ️ Считается только бот, не игра у игроков. С момента последнего перезапуска бота.")
    await message.answer('\n'.join(lines))


# Игра перестала сама слать lottery_coins/grant_* 19.08.2026 (лотерея ушла на сервер).
# До этой даты (+2 дня на старые версии в кэше Telegram) такие записи в action_logs —
# честные призы; после — только подделанные запросы. Используется в /scanexploits.
LEGACY_PRIZE_CLIENT_GONE_MS = 1787259600000  # 21.08.2026 00:00 МСК


SUSPICIOUS_LABELS = {  # suspicious_actions/{pid}: счётчик → понятное название (26.10.2026, просьба Саши)
    'legacyPrize': 'старые команды призов лотереи (накрутка!)',
    'rareCap': 'Осетрина сверх доли',
    'speciesCap': 'продажа вида рыбы сверх доли улова',
    'syncClaims': 'игра заявляла больше монет/рыбы, чем на сервере',
}


def describe_suspicious(a):
    """«Осетрина сверх доли ×3, … · последний раз 25.10» — по записи suspicious_actions/{pid}."""
    if not isinstance(a, dict):
        return ''
    parts = [f"{SUSPICIOUS_LABELS.get(k, k)} ×{int(v)}" for k, v in a.items()
             if k not in ('firstTs', 'lastTs') and isinstance(v, (int, float)) and v]
    if not parts:
        return ''
    from datetime import datetime, timezone, timedelta
    last = a.get('lastTs') or 0
    when = datetime.fromtimestamp(last / 1000, tz=timezone(timedelta(hours=3))).strftime('%d.%m %H:%M') if last else '?'
    return ', '.join(parts) + f" · последний раз {when}"


@dp.message(Command('scanexploits'))
async def scanexploits_command(message: types.Message):
    """
    Ищет по журналу действий (action_logs) ВСЕХ игроков старые команды призов лотереи
    (LEGACY_CLIENT_PRIZE_ACTIONS) после того, как игра перестала их слать, — то есть
    накрутку через дыру, закрытую 05.10.2026. Плюс новые попытки из suspicious_actions.
    Долго (тысячи запросов к Firebase) — работает фоном и присылает итог отдельным сообщением.
    """
    if message.from_user.id != ADMIN_ID:
        return
    await message.answer("⏳ Сканирую журнал действий всех игроков — это займёт несколько минут, пришлю итог отдельным сообщением.")
    _spawn_bg(_scanexploits_run(message.chat.id))


async def _scanexploits_run(chat_id):
    import aiohttp, re
    from datetime import datetime, timezone, timedelta
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    pattern = re.compile(r'^(' + '|'.join(LEGACY_CLIENT_PRIZE_ACTIONS) + r')(?: x(\d+))?$')
    msk = timezone(timedelta(hours=3))
    started = time_module.time()
    found = {}  # pid -> {'n': всего команд, 'entries': записей, 'maxPerEntry', 'byType': {}, 'first', 'last'}
    scanned = 0
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/action_logs.json?shallow=true{FB_AUTH.replace('?', '&')}") as resp:
                pids = list((await resp.json() or {}).keys())
            sem = asyncio.Semaphore(8)

            async def scan(pid):
                nonlocal scanned
                async with sem:
                    try:
                        async with session.get(f"{base}/action_logs/{pid}.json{FB_AUTH}") as r:
                            logs = await r.json()
                    except Exception:
                        return
                scanned += 1
                if not isinstance(logs, dict):
                    return
                for entry in logs.values():
                    if not isinstance(entry, dict) or (entry.get('ts') or 0) < LEGACY_PRIZE_CLIENT_GONE_MS:
                        continue
                    hits = 0
                    for d in entry.get('details') or []:
                        m = pattern.match(str(d).strip())
                        if not m:
                            continue
                        n = int(m.group(2) or 1)
                        hits += n
                        f = found.setdefault(pid, {'n': 0, 'entries': 0, 'maxPerEntry': 0, 'byType': {}, 'first': entry['ts'], 'last': entry['ts']})
                        f['byType'][m.group(1)] = f['byType'].get(m.group(1), 0) + n
                    if hits:
                        f = found[pid]
                        f['n'] += hits
                        f['entries'] += 1
                        f['maxPerEntry'] = max(f['maxPerEntry'], hits)
                        f['first'] = min(f['first'], entry['ts'])
                        f['last'] = max(f['last'], entry['ts'])

            await asyncio.gather(*[scan(p) for p in pids])

            async with session.get(f"{base}/suspicious_actions.json{FB_AUTH}") as resp:
                attempts = await resp.json() or {}
            names = {}
            for pid in set(found) | set(attempts if isinstance(attempts, dict) else {}):
                try:
                    async with session.get(f"{base}/leaderboard/{pid}.json{FB_AUTH}") as resp:
                        lb = await resp.json() or {}
                except Exception:
                    lb = {}
                uname = lb.get('username')
                names[pid] = f"@{uname}" if uname else (lb.get('playerName') or lb.get('firstName') or '')
    except Exception as e:
        await bot.send_message(chat_id, f"❌ Сканирование прервалось: {e}")
        return

    fmt_d = lambda ms: datetime.fromtimestamp(ms / 1000, tz=msk).strftime('%d.%m %H:%M')
    lines = [f"🔎 Проверено игроков: {scanned} из {len(pids)} за {int(time_module.time() - started)} с.",
             f"Ищу старые команды призов лотереи после {fmt_d(LEGACY_PRIZE_CLIENT_GONE_MS)} (тогда игра перестала их слать сама)."]
    if not found:
        lines.append("\n✅ В журнале действий накрутки через старые команды не найдено.")
    else:
        lines.append(f"\n🚨 Найдено игроков: {len(found)}")
        for pid, f in sorted(found.items(), key=lambda kv: kv[1]['n'], reverse=True):
            types_s = ', '.join(f"{k} ×{v}" for k, v in sorted(f['byType'].items(), key=lambda kv: -kv[1]))
            lines.append(f"\n• {names.get(pid) or ''} ID {pid[3:]} — {types_s}\n"
                         f"  записей: {f['entries']}, максимум за раз: {f['maxPerEntry']}, {fmt_d(f['first'])} – {fmt_d(f['last'])}")
    if isinstance(attempts, dict) and attempts:
        lines.append(f"\n🛡 Автоотметки сервера — лишнее уже отклонено ({len(attempts)}). Накрутка — только «старые команды призов»:")
        for pid, a in sorted(attempts.items(), key=lambda kv: (-int((kv[1] or {}).get('legacyPrize') or 0),
                                                               -int((kv[1] or {}).get('lastTs') or 0))):
            desc = describe_suspicious(a)
            if desc:
                lines.append(f"• {names.get(pid) or ''} ID {pid[3:]} — {desc}")
    lines.append("\nℹ️ В журнале хранится не вся история, а последние записи каждого игрока — очень старые действия могли не сохраниться.")

    chunk = ''
    for line in lines:
        if len(chunk) + len(line) + 1 > 3900:
            await bot.send_message(chat_id, chunk)
            chunk = ''
        chunk += line + '\n'
    if chunk:
        await bot.send_message(chat_id, chunk)


@dp.message(Command('clanxp'))
async def clanxp_command(message: types.Message):
    """Ручная поправка опыта клана: /clanxp ID_клана ±число (например, -250).
    Без числа — просто показывает опыт и уровень клана."""
    if message.from_user.id != ADMIN_ID:
        return
    parts = message.text.strip().split()
    if len(parts) < 2:
        await message.answer("Использование:\n<code>/clanxp ID_клана</code> — посмотреть опыт\n"
                             "<code>/clanxp ID_клана -250</code> — поправить опыт (можно и +)", parse_mode="HTML")
        return
    clan_id = parts[1]
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/clans/{clan_id}/name.json{FB_AUTH}") as resp:
                name = await resp.json()
            if name is None:
                await message.answer("❌ Клан не найден (ID — из /clanslist).")
                return
            if len(parts) >= 3:
                try:
                    delta = float(parts[2].replace(',', '.'))
                except ValueError:
                    await message.answer("❌ Число должно быть вида -250 или 100.")
                    return
                res = await clan_add_xp(session, base, clan_id, flat=delta)
                if res is None:
                    await message.answer("❌ Не удалось записать опыт, попробуй ещё раз.")
                    return
            async with session.get(f"{base}/clan_xp/{clan_id}.json{FB_AUTH}") as resp:
                xd = await resp.json() or {}
        xp = float(xd.get('xp') or 0)
        month_xp = float((xd.get('months') or {}).get(_msk_month_key(int(time_module.time() * 1000))) or 0)
        prefix = f"✅ Опыт изменён на {parts[2]}.\n" if len(parts) >= 3 else ""
        await message.answer(f"{prefix}🛡 «{name}»: {xp:,.1f} XP, уровень {clan_effective_level_of(xd)} (по опыту {clan_level_for_xp(xp)}, битв завершено {int(xd.get('battles') or 0)}), за этот месяц {month_xp:,.1f} XP")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


_PUSH_CHARS = '-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz'


def push_key_prefix(ts_ms):
    """Первые 8 символов push-ключа Firebase для момента ts_ms — для выборки action_logs по времени."""
    out = []
    for _ in range(8):
        out.append(_PUSH_CHARS[ts_ms % 64])
        ts_ms //= 64
    return ''.join(reversed(out))


SYNC_ABUSE_SCAN_FROM_MS = 1789419600000  # 15.09.2026 00:00 МСК
SYNC_ABUSE_PEAK_PER_MIN = 20             # честная игра шлёт /sync не чаще раза в 8 с (~7/мин)


@dp.message(Command('syncabusers'))
async def syncabusers_command(message: types.Message):
    """Ищет тех, кто выжимал /sync скриптом до 07.10 (каждую секунду, по +15..+35 монет).
    Кандидаты — из лидерборда (заработано от 30 000); у каждого читается action_logs с 15.09
    и считаются записи [sync]: сколько, сколько монет дали, пик запросов в минуту. Честная
    игра — до ~7/мин, скрипт — 60+. Трафик ~50–100 МБ (≈$0.1) — запускать вручную, редко."""
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp
    from urllib.parse import quote
    from datetime import datetime, timezone, timedelta
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time_module.time() * 1000)
    await message.answer("⏳ Ищу выжимавших /sync (лог с 15.09 у всех, кто заработал от 30 000)… Это займёт пару минут.")
    try:
        async with aiohttp.ClientSession() as session:
            lb = await get_leaderboard_cached(session, base, max_age_ms=600000)
            cands = [(pid, v) for pid, v in (lb or {}).items()
                     if isinstance(v, dict) and float(v.get('totalEarned') or 0) >= 30000
                     and int(v.get('ts') or 0) >= SYNC_ABUSE_SCAN_FROM_MS]
            q = (f'orderBy={quote(chr(34) + "$key" + chr(34))}'
                 f'&startAt={quote(chr(34) + push_key_prefix(SYNC_ABUSE_SCAN_FROM_MS) + chr(34))}'
                 f'&endAt={quote(chr(34) + push_key_prefix(now_ms) + "zzzzzzzzzzzz" + chr(34))}')
            sep = '&' if '?' in FB_AUTH else '?'
            sem = asyncio.Semaphore(6)
            found = []

            async def scan(pid, v):
                async with sem:
                    try:
                        async with session.get(f"{base}/action_logs/{pid}.json{FB_AUTH}{sep}{q}") as r:
                            logs = await r.json() if r.status == 200 else None
                    except Exception as e:
                        print(f"[syncabusers] {pid}: {e}")
                        return
                if not isinstance(logs, dict):
                    return
                n = 0
                gain = 0.0
                per_min = {}
                per_day = {}
                claims = 0
                for e in logs.values():
                    if not isinstance(e, dict) or e.get('src') != 'sync':
                        continue
                    d = float(e.get('coins_after', 0) or 0) - float(e.get('coins_before', 0) or 0)
                    if d == 0 and any('ПОДОЗРИТЕЛЬНО' in str(x) for x in (e.get('details') or [])):
                        claims += 1
                        continue
                    n += 1
                    gain += d
                    ts = int(e.get('ts') or 0)
                    per_min[ts // 60000] = per_min.get(ts // 60000, 0) + 1
                    day = datetime.fromtimestamp(ts / 1000, tz=timezone(timedelta(hours=3))).strftime('%d.%m')
                    per_day[day] = per_day.get(day, 0) + d
                peak = max(per_min.values()) if per_min else 0
                if peak >= SYNC_ABUSE_PEAK_PER_MIN or claims:
                    top_day = max(per_day, key=per_day.get) if per_day else '—'
                    found.append({'pid': pid, 'uid': v.get('userId'), 'user': v.get('username') or v.get('playerName') or '',
                                  'n': n, 'gain': gain, 'peak': peak, 'claims': claims, 'day': top_day,
                                  'coins': float(v.get('coins') or 0), 'te': float(v.get('totalEarned') or 0)})

            await asyncio.gather(*(scan(pid, v) for pid, v in cands))
        found.sort(key=lambda x: -x['gain'])
        lines = [f"🔎 /sync-скрипты: проверено {len(cands)} игроков (заработано от 30 000, заходили с 15.09).",
                 f"Подозрительных: {len(found)}. Пик — запросов /sync в минуту (честная игра ≤ 7).", ""]
        for x in found:
            who = f"@{x['user']}" if x['user'] else f"ID {x['uid']}"
            lines.append(f"• {who} (ID {x['uid']}): /sync {x['n']:,} раз, {x['gain']:+,.0f} монет, пик {x['peak']}/мин"
                         + (f", попыток подделки {x['claims']}" if x['claims'] else "")
                         + f"\n   на руках {x['coins']:,.0f}, заработано {x['te']:,.0f} · больше всего {x['day']} → /actionlog {x['uid']} {x['day']}")
        if not found:
            lines.append("Никого ✅")
        text = "\n".join(lines)
        if len(text) > 3800:
            await message.answer_document(
                types.BufferedInputFile(text.encode('utf-8'), filename="syncabusers.txt"),
                caption="\n".join(lines[:2]) + "\nСписок в файле. Топ: " + ", ".join(
                    (f"@{x['user']}" if x['user'] else str(x['uid'])) + f" {x['gain']:+,.0f}" for x in found[:5]))
        else:
            await message.answer(text)
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('clandisband'))
async def clandisband_command(message: types.Message):
    """Админ распускает клан (например, капитан забанен). Без «да» — только показывает состав.
    Та же очистка, что у капитанского /clan_disband: clanId у участников, clans/{id}, clan_xp/{id}."""
    if message.from_user.id != ADMIN_ID:
        return
    parts = message.text.strip().split()
    if len(parts) < 2:
        await message.answer("Использование:\n<code>/clandisband ID_клана</code> — показать состав\n"
                             "<code>/clandisband ID_клана да</code> — распустить\n\nID есть в /clanslist и /bancleanup.",
                             parse_mode="HTML")
        return
    clan_id = parts[1]
    confirm = len(parts) > 2 and parts[2].lower() in ('да', 'yes')
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time_module.time() * 1000)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as r:
                clan = await r.json()
            if not isinstance(clan, dict):
                await message.answer("❌ Клан не найден.")
                return
            members = clan.get('members') or {}
            rows = []
            for mpid, m in members.items():
                m = m if isinstance(m, dict) else {}
                muid = m.get('userId') or mpid.replace('tg_', '')
                async with session.get(f"{base}/banned/{muid}.json{FB_AUTH}") as br:
                    ban = is_ban_active(await br.json(), now_ms)
                who = f"@{m['username']}" if m.get('username') else f"ID {muid}"
                cap = " 👑" if str(clan.get('captainId')) == str(muid) else ""
                rows.append(f"• {who}{cap}{' 🚫 забанен' if ban else ''}")
            if not confirm:
                await message.answer(f"Клан «{clan.get('name', clan_id)}» ({clan_id})\nУчастников: {len(members)}\n"
                                     + "\n".join(rows) + f"\n\nРаспустить: /clandisband {clan_id} да")
                return
            has_unresolved, _, _ = await _clan_unresolved_tournament_info(session, base, clan_id)
            if has_unresolved:
                await message.answer("❌ У клана незавершённая клановая битва с оплаченными взносами — дождись её конца (/clantournaments).")
                return
            notified = 0
            for mpid, m in members.items():
                try:
                    async with session.get(f"{base}/saves/{mpid}.json{FB_AUTH}", headers={"X-Firebase-ETag": "true"}) as mresp:
                        metag = mresp.headers.get("ETag")
                        msv = await mresp.json()
                    if isinstance(msv, dict):
                        msv['clanId'] = None
                        msv['clanName'] = None
                        await session.put(f"{base}/saves/{mpid}.json{FB_AUTH}", json=msv,
                                          headers={"If-Match": metag} if metag else {})
                    await session.patch(f"{base}/leaderboard/{mpid}.json{FB_AUTH}", json={'clanId': None, 'clanLevel': None})
                except Exception as me:
                    print(f"[clandisband] {mpid}: {me}")
                muid = (m or {}).get('userId') if isinstance(m, dict) else None
                if muid and str(muid) != str(clan.get('captainId')):
                    try:
                        await bot.send_message(int(muid), f"ℹ️ Клан «{clan.get('name', '')}» распущен администрацией. "
                                                          f"Ты можешь вступить в другой клан или создать свой.")
                        notified += 1
                    except Exception:
                        pass
            await session.delete(f"{base}/clans/{clan_id}.json{FB_AUTH}")
            await session.delete(f"{base}/clan_xp/{clan_id}.json{FB_AUTH}")
            _clan_ctx_invalidate(clan_id)
        await message.answer(f"✅ Клан «{clan.get('name', clan_id)}» распущен. Участников освобождено: {len(members)}, "
                             f"уведомлено: {notified}.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('clanslist'))
async def clanslist_command(message: types.Message):
    """Список всех созданных в игре кланов — название, состав, капитан, дата создания."""
    if message.from_user.id != ADMIN_ID:
        return
    await message.answer("⏳ Загружаю список кланов...")
    import aiohttp
    from datetime import datetime, timezone
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/clans.json{FB_AUTH}") as resp:
                all_clans = await resp.json()
        all_clans = all_clans or {}
        clans_list = [(cid, c) for cid, c in all_clans.items() if isinstance(c, dict)]
        if not clans_list:
            await message.answer("Кланов пока никто не создал.")
            return
        clans_list.sort(key=lambda kv: kv[1].get('createdAt', 0), reverse=True)

        lines = []
        for cid, c in clans_list:
            name = c.get('name', '?')
            members = c.get('members') or {}
            captain_label = '?'
            for m in members.values():
                if isinstance(m, dict) and m.get('role') == 'captain':
                    captain_label = ('@' + m['username']) if m.get('username') else (m.get('name') or '?')
                    break
            count = c.get('membersCount', len(members) or 1)
            maxm = c.get('maxMembers', 2)
            created = c.get('createdAt')
            created_str = datetime.fromtimestamp(created / 1000).strftime('%d.%m.%Y') if created else '?'
            lines.append(f"🛡️ «{name}» — {count}/{maxm} · капитан {captain_label} · с {created_str}\nID: {cid}")

        # Одним файлом (06.11, просьба Саши): раньше список резался на десятки сообщений
        now_utc = datetime.now(timezone.utc)
        content = (f"FishFarm — Список кланов\nДата: {now_utc.strftime('%Y-%m-%d %H:%M UTC')}\n"
                   f"Всего: {len(clans_list)}\n{'='*40}\n\n" + "\n\n".join(lines))
        await message.answer_document(
            types.BufferedInputFile(content.encode('utf-8'),
                                    filename=f"fishfarm_clans_{now_utc.strftime('%Y%m%d_%H%M')}.txt"),
            caption=f"🛡️ Кланов: {len(clans_list)}")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.my_chat_member()
async def bot_added_to_chat(event: types.ChatMemberUpdated):
    """
    Бота добавили в группу/канал — шлём админу chat_id (нужен для /addsocial).
    Заменяет команду /getchatid (убрана 13.10 по просьбе Саши: отвечала кому угодно).
    """
    try:
        if event.chat.type == 'private' or not ADMIN_ID:
            return
        if event.new_chat_member.status not in ('member', 'administrator'):
            return
        if event.old_chat_member.status in ('member', 'administrator'):
            return
        who = f"@{event.from_user.username}" if event.from_user and event.from_user.username else str(event.from_user.id if event.from_user else '?')
        await bot.send_message(ADMIN_ID, f"➕ Бота добавили в «{event.chat.title or ''}» ({who}).\n"
                                         f"🆔 Chat ID: <code>{event.chat.id}</code> — для /addsocial", parse_mode="HTML")
    except Exception as e:
        print(f"[bot_added_to_chat] {e}")


@dp.message(Command('addsocial'))
async def addsocial_command(message: types.Message):
    """
    Добавить социальное задание (вступи в группу за монеты).
    Формат: /addsocial ССЫЛКА|CHAT_ID|НАГРАДА|НАЗВАНИЕ
    Пример: /addsocial https://t.me/+abc123|-1001234567890|100|Крипто-канал XYZ
    Бот ОБЯЗАТЕЛЬНО должен уже быть добавлен в группу — иначе проверка вступления не сработает.
    """
    if message.from_user.id != ADMIN_ID:
        return
    raw = message.text[len('/addsocial'):].strip()
    parts = raw.split('|')
    if len(parts) < 4:
        await message.answer(
            "Использование:\n<code>/addsocial ССЫЛКА|CHAT_ID|НАГРАДА|НАЗВАНИЕ</code>\n\n"
            "Пример:\n<code>/addsocial https://t.me/+abc123|-1001234567890|100|Крипто-канал XYZ</code>\n\n"
            "CHAT_ID бот пришлёт тебе сам, когда его добавят в группу рекламодателя.",
            parse_mode="HTML"
        )
        return
    link = parts[0].strip()
    try:
        chat_id = int(parts[1].strip())
    except ValueError:
        await message.answer("❌ CHAT_ID должен быть числом (обычно отрицательным для групп). Его присылает бот, когда его добавляют в группу.")
        return
    try:
        reward = float(parts[2].strip())
    except ValueError:
        await message.answer("❌ Награда должна быть числом.")
        return
    label = parts[3].strip()

    import aiohttp, time
    from datetime import datetime, timezone, timedelta
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time.time() * 1000)
    task_id = f"task_{int(time.time())}"
    expires_at = now_ms + SOCIAL_TASK_LIFETIME_MS
    try:
        # Проверяем, что бот реально в этой группе, прежде чем сохранять задание
        await bot.get_chat(chat_id)
    except Exception as e:
        await message.answer(f"❌ Бот не может получить доступ к этой группе (добавлен ли он туда?): {e}")
        return
    try:
        async with aiohttp.ClientSession() as session:
            await session.put(f"{base}/social_tasks/{task_id}.json{FB_AUTH}", json={
                "link": link, "chat_id": chat_id, "reward": reward, "label": label, "active": True,
                "expires_at": expires_at
            })
        until = datetime.fromtimestamp(expires_at/1000, tz=timezone.utc).strftime('%d.%m.%Y')
        await message.answer(f"✅ Задание добавлено: {label} (+{reward}🪙)\nID: <code>{task_id}</code>\nАктивно до {until} (30 суток)", parse_mode="HTML")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('addsocialbot'))
async def addsocialbot_command(message: types.Message):
    """
    Соц.задание за переход/старт в БОТЕ партнёра (взаимный кросс-промо), а не за
    вступление в группу/канал. getChatMember тут не подходит — Telegram не даёт узнать,
    нажимал ли произвольный пользователь /start у чужого бота. Поэтому проверка идёт
    через API партнёра: он должен поднять у себя эндпоинт в ТОЧНО ТОМ ЖЕ формате, что
    и наш собственный /api/check (GET ?apiKey=...&telegramId=... -> {"completed": bool}),
    и прислать нам его URL + ключ. Это симметрично тому, что мы уже даём партнёрам сами.
    Формат: /addsocialbot ССЫЛКА_НА_БОТА|VERIFY_URL|VERIFY_KEY|НАГРАДА|НАЗВАНИЕ
    Пример: /addsocialbot https://t.me/PartnerBot?start=fishfarm|https://partner.com/api/check|SECRET123|150|Партнёр XYZ
    """
    if message.from_user.id != ADMIN_ID:
        return
    raw = message.text[len('/addsocialbot'):].strip()
    parts = raw.split('|')
    if len(parts) < 5:
        await message.answer(
            "Использование:\n<code>/addsocialbot ССЫЛКА_НА_БОТА|VERIFY_URL|VERIFY_KEY|НАГРАДА|НАЗВАНИЕ</code>\n\n"
            "Пример:\n<code>/addsocialbot https://t.me/PartnerBot?start=fishfarm|https://partner.com/api/check|SECRET123|150|Партнёр XYZ</code>\n\n"
            "VERIFY_URL — эндпоинт ПАРТНЁРА, который отвечает {\"completed\": true/false} по\n"
            "GET-запросу ?apiKey=VERIFY_KEY&telegramId=ID — попроси у партнёра сделать так же,\n"
            "как наш собственный /api/check (он написан именно под такой обмен).",
            parse_mode="HTML"
        )
        return
    link = parts[0].strip()
    verify_url = parts[1].strip()
    verify_key = parts[2].strip()
    try:
        reward = float(parts[3].strip())
    except ValueError:
        await message.answer("❌ Награда должна быть числом.")
        return
    label = parts[4].strip()

    import aiohttp, time
    from datetime import datetime, timezone
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time.time() * 1000)
    task_id = f"task_{int(time.time())}"
    expires_at = now_ms + SOCIAL_TASK_LIFETIME_MS
    try:
        async with aiohttp.ClientSession() as session:
            await session.put(f"{base}/social_tasks/{task_id}.json{FB_AUTH}", json={
                "type": "bot", "link": link, "verify_url": verify_url, "verify_key": verify_key,
                "reward": reward, "label": label, "active": True, "expires_at": expires_at
            })
        until = datetime.fromtimestamp(expires_at/1000, tz=timezone.utc).strftime('%d.%m.%Y')
        await message.answer(f"✅ Бот-задание добавлено: {label} (+{reward}🪙)\nID: <code>{task_id}</code>\nАктивно до {until} (30 суток)", parse_mode="HTML")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('addsociallink'))
async def addsociallink_command(message: types.Message):
    """
    Простое кросс-промо БЕЗ проверки — считаем сам переход, а не подтверждённое
    выполнение условия у партнёра. Награда выдаётся сразу по клику "Забрать", один раз
    на игрока (защита от повторного клейма остаётся та же, что и у остальных соц.заданий —
    просто без шага верификации через getChatMember/API партнёра).
    Формат: /addsociallink ССЫЛКА|НАГРАДА|НАЗВАНИЕ
    Пример: /addsociallink https://t.me/PartnerBot|100|Партнёр XYZ
    """
    if message.from_user.id != ADMIN_ID:
        return
    raw = message.text[len('/addsociallink'):].strip()
    parts = raw.split('|')
    if len(parts) < 3:
        await message.answer(
            "Использование:\n<code>/addsociallink ССЫЛКА|НАГРАДА|НАЗВАНИЕ</code>\n\n"
            "Пример:\n<code>/addsociallink https://t.me/PartnerBot|100|Партнёр XYZ</code>\n\n"
            "Без проверки: награда выдаётся сразу по клику, один раз на игрока. "
            "Для проверки реального выполнения через API партнёра используй /addsocialbot.",
            parse_mode="HTML"
        )
        return
    link = parts[0].strip()
    try:
        reward = float(parts[1].strip())
    except ValueError:
        await message.answer("❌ Награда должна быть числом.")
        return
    label = parts[2].strip()

    import aiohttp, time
    from datetime import datetime, timezone
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time.time() * 1000)
    task_id = f"task_{int(time.time())}"
    expires_at = now_ms + SOCIAL_TASK_LIFETIME_MS
    try:
        async with aiohttp.ClientSession() as session:
            await session.put(f"{base}/social_tasks/{task_id}.json{FB_AUTH}", json={
                "type": "link", "link": link, "reward": reward, "label": label, "active": True,
                "expires_at": expires_at
            })
        until = datetime.fromtimestamp(expires_at/1000, tz=timezone.utc).strftime('%d.%m.%Y')
        await message.answer(f"✅ Задание-ссылка добавлено (без проверки): {label} (+{reward}🪙)\nID: <code>{task_id}</code>\nАктивно до {until} (30 суток)", parse_mode="HTML")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('campaignstats'))
async def campaignstats_command(message: types.Message):
    """
    Окупаемость рекламных площадок (ссылки ?start=campaign_НАЗВАНИЕ). По каждой кампании:
    клики, новые игроки, сколько дошли до игры / 500 рыб / Реки, сколько заплатили звёздами
    и сколько вывели USDT — итог в долларах. Без аргумента — все кампании, с аргументом —
    одна (плюс список игроков). Читает лидерборд (кэш), журнал выплат и по 2 маленьких узла
    на игрока — запускать по необходимости, не каждую минуту.
    """
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/campaign_sources.json{FB_AUTH}") as resp:
                data = await resp.json() or {}
            async with session.get(f"{base}/campaign_clicks.json{FB_AUTH}") as resp:
                clicks = await resp.json() or {}
            if args[1:]:
                data = {args[1]: data.get(args[1])} if isinstance(data.get(args[1]), dict) else {}
                if not data:
                    await message.answer(f"Кампания <code>{args[1]}</code> не найдена.", parse_mode="HTML")
                    return
            if not data:
                await message.answer("Пока нет данных ни по одной кампании.\n"
                                     "Ссылка для площадки: <code>https://t.me/" + (await bot.get_me()).username +
                                     "?start=campaign_НАЗВАНИЕ</code>", parse_mode="HTML")
                return
            lb = await get_leaderboard_cached(session, base, max_age_ms=600000)
            async with session.get(f"{base}/withdrawals_log.json{FB_AUTH}") as resp:
                wl = await resp.json() or {}
            usdt_by_uid = {}
            for w in wl.values():
                if isinstance(w, dict) and w.get('currency') == 'usdt' and w.get('user_id'):
                    usdt_by_uid[str(w['user_id'])] = usdt_by_uid.get(str(w['user_id']), 0) + float(w.get('usdt') or 0)
            sem = asyncio.Semaphore(8)

            async def player(uid):
                pid = f"tg_{uid}"
                lbv = (lb or {}).get(pid) or {}
                async with sem:
                    async with session.get(f"{base}/stars_payments/{pid}.json{FB_AUTH}") as r:
                        sp = await r.json()
                    async with session.get(f"{base}/saves/{pid}/ulocs.json{FB_AUTH}") as r:
                        ulocs = await r.json()
                stars = sum(float(p.get('amount') or 0) for p in (sp or {}).values() if isinstance(p, dict)) if isinstance(sp, dict) else 0
                return {'uid': uid, 'user': lbv.get('username') or '', 'played': bool(lbv),
                        'caught': float(lbv.get('caught') or 0), 'river': isinstance(ulocs, list) and len(ulocs) > 1,
                        'stars': stars, 'usdt': usdt_by_uid.get(str(uid), 0.0)}

            lines = ["📊 Рекламные кампании (доход = звёзды × $" + str(STAR_TO_USD) + ", без рекламы AdsGram)\n"]
            for name, users in sorted(data.items(), key=lambda kv: -len(kv[1] or {})):
                if not isinstance(users, dict) or not users:
                    continue
                ps = await asyncio.gather(*(player(uid) for uid in users))
                n = len(ps)
                played = sum(p['played'] for p in ps)
                active = sum(p['caught'] > 0 for p in ps)
                f500 = sum(p['caught'] >= 500 for p in ps)
                river = sum(p['river'] for p in ps)
                payers = sum(p['stars'] > 0 for p in ps)
                stars = sum(p['stars'] for p in ps)
                usdt = sum(p['usdt'] for p in ps)
                net = stars * STAR_TO_USD - usdt
                lines.append(f"<b>{name}</b> — кликов {int(clicks.get(name) or 0)}, игроков {n}\n"
                             f"   играли {played} · ловили {active} · 500+ рыб {f500} · Река {river}\n"
                             f"   платили {payers} чел. {stars:,.0f}⭐ (${stars * STAR_TO_USD:.2f}) · вывели ${usdt:.2f}\n"
                             f"   {'✅' if net >= 0 else '🔻'} итог ${net:+.2f}" + (f" · ${net / n:+.3f} на игрока" if n else ""))
                if args[1:]:
                    for p in sorted(ps, key=lambda p: -(p['stars'] * STAR_TO_USD - p['usdt']))[:30]:
                        who = f"@{p['user']}" if p['user'] else f"ID {p['uid']}"
                        lines.append(f"   • {who}: рыб {p['caught']:,.0f}{' 🏞' if p['river'] else ''}, "
                                     f"{p['stars']:,.0f}⭐, вывел ${p['usdt']:.2f}")
            if not args[1:]:
                lines.append("\nПо одной кампании с игроками: /campaignstats НАЗВАНИЕ")
        chunk = ""
        for ln in lines:  # режем по строкам, чтобы не разорвать <b>…</b>
            if len(chunk) + len(ln) > 3800:
                await message.answer(chunk, parse_mode="HTML")
                chunk = ""
            chunk += ln + "\n"
        if chunk:
            await message.answer(chunk, parse_mode="HTML")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('listsocial'))
async def listsocial_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/social_tasks.json{FB_AUTH}") as resp:
                tasks = await resp.json()
        if not tasks:
            await message.answer("Нет социальных заданий.")
            return
        now_ms = int(time_module.time() * 1000)
        lines = ["📋 Социальные задания:\n"]
        for tid, t in tasks.items():
            expires_at = t.get('expires_at')
            expired = bool(expires_at) and now_ms >= expires_at
            if expired:
                status = "⏳"
            else:
                status = "🟢" if t.get('active') else "🔴"
            kind = "🤖" if t.get('type') == 'bot' else "🔗" if t.get('type') == 'link' else "👥"
            until = ""
            if expires_at:
                from datetime import datetime, timezone
                until = f" — до {datetime.fromtimestamp(expires_at/1000, tz=timezone.utc).strftime('%d.%m.%Y')}"
                if expired:
                    until += " (истёк)"
            lines.append(f"{status}{kind} `{tid}` — {t.get('label')} (+{t.get('reward')}🪙){until}")
        await message.answer("\n".join(lines), parse_mode="HTML")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('removesocial'))
async def removesocial_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2:
        await message.answer("Использование:\n<code>/removesocial task_ID</code>\n\nID смотри через /listsocial", parse_mode="HTML")
        return
    task_id = args[1]
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            await session.delete(f"{base}/social_tasks/{task_id}.json{FB_AUTH}")
        await message.answer(f"✅ Задание {task_id} удалено.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('renewsocial'))
async def renewsocial_command(message: types.Message):
    """
    Продлевает СУЩЕСТВУЮЩЕЕ соц.задание (тот же task_id) на новый срок — в отличие от
    создания заново через /addsocial.../addsocialbot/addsociallink, НЕ сбрасывает историю
    клеймов (saves/{pid}/socialClaimed/{task_id}): кто уже получил награду за это задание
    раньше, повторно её не получит — продлеваем именно же активность задания для тех, кто
    ещё не выполнил, а не даём всем забрать награду второй раз.
    Формат: /renewsocial task_ID [дней]  (по умолчанию 30 суток)
    """
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2:
        await message.answer(
            "Использование:\n<code>/renewsocial task_ID [дней]</code>\n\n"
            "ID смотри через /listsocial. По умолчанию — 30 суток от текущего момента.\n"
            "Клеймы, которые уже были сделаны по этому заданию, не сбрасываются — "
            "кто уже забрал награду, повторно её не получит.",
            parse_mode="HTML"
        )
        return
    task_id = args[1]
    days = 30
    if len(args) > 2:
        try:
            days = int(args[2])
            if days <= 0:
                raise ValueError
        except ValueError:
            await message.answer("❌ Срок должен быть положительным числом дней.")
            return

    import aiohttp, time
    from datetime import datetime, timezone
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/social_tasks/{task_id}.json{FB_AUTH}") as resp:
                task = await resp.json()
            if not task or not isinstance(task, dict):
                await message.answer(f"❌ Задание <code>{task_id}</code> не найдено. ID смотри через /listsocial.", parse_mode="HTML")
                return
            now_ms = int(time.time() * 1000)
            expires_at = now_ms + days * 86400000
            await session.patch(f"{base}/social_tasks/{task_id}.json{FB_AUTH}", json={
                "active": True, "expires_at": expires_at
            })
        until = datetime.fromtimestamp(expires_at/1000, tz=timezone.utc).strftime('%d.%m.%Y')
        await message.answer(
            f"✅ Задание <code>{task_id}</code> продлено до {until} ({days} суток).\n"
            f"Уже выполнившие его раньше повторно награду не получат.",
            parse_mode="HTML"
        )
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('comm'))
async def comm_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    # Список вырос больше лимита Telegram (4096 символов) — шлём частями по строкам (19.10.2026).
    text = (
        "🛠 <b>Команды администратора:</b>\n\n"
        "/players — список всех игроков (файл .txt)\n"
        "/audit — найти аккаунты с накрученным балансом (сверка с реальным временем)\n"
        "/selftest — автопроверка формул экономики на сервере (без клика по игре)\n"
        "/referrals — реферальная система (файл .txt)\n"
        "/addcoins @username СУММА — начислить монеты игроку\n"
        "/addknife @username КОЛИЧЕСТВО [локация] — начислить ножей на склад (по умолчанию — текущая локация игрока)\n"
        "/addenergy @username — вручную заполнить энергию до максимума (компенсация за не выданную оплаченную покупку)\n"
        "/syncerrors — список игроков с ошибками синхронизации\n"
        "/playerinfo @username — развёрнутая статистика игрока\n"
        "/actionlog @username [ДД.MM] — журнал действий игрока (по МСК-дате, опционально)\n"
        "/maintenance on|off — включить/выключить технические работы\n"
        "/checkgroup — проверить, видит ли бот группу поддержки и может ли туда писать (дубли выплат/джекпота/возвратов)\n"
        "/premium @username [дни] — проверить/выдать/отозвать Premium\n"
        "/breakref @username — разорвать реферальную связь (для круговых цепочек)\n"
        "/breakref_all @username — разорвать ВСЕ реферальные связи этого реферера разом\n"
        "/ban_referrals @username — забанить всех рефералов этого реферера разом (фермы ботов)\n"
        "/ban_ids 111 222 333 — забанить конкретный список ID (если рефералы вперемешку — боты и настоящие)\n"
        "/tempban 111 @username [дней] — временный бан на N дней (по умолч. 7), ID и/или @username, прогресс не трогает, разбан сам по истечении\n"
        "/unban 123456789 — досрочно снять бан (постоянный или временный), ID или @username\n"
        "/banlist — список всех активных банов (постоянные + временные с датой окончания)\n"
        "/langstats — сколько игроков на ru/en (по кэшу языка Telegram-клиента)\n"
        "/deplist — список всех активных банковских вкладов по игрокам (скоро закроются — вверху)\n"
        "/ban @username — удалить игрока и заблокировать вход\n"
        "/noads @username|ID [off] — исключить/вернуть межстраничную рекламу во время рыбалки\n"
        "/pay @username|ID СУММА — уведомить игрока о выплате GRAM\n"
        "/paystars @username СУММА — уведомить о выплате Stars (джекпот)\n"
        "/broadcaststop — остановить идущую рассылку (после перезапуска бота рассылка продолжается сама)\n"
        "/broadcast ТЕКСТ — рассылка всем игрокам (+ копия в тему News чата, если задана /setnews)\n"
        "/adsgramurl — адрес для Reward URL в AdsGram; /adsstats — подтверждения рекламы; /adsstrict on|off — строгий режим\n"
        "/setnews — написать в теме News чата игроков: туда будут дублироваться рассылки; /setnews off — выключить\n"
        "/startvote ... — запустить голосование игроков (формат — см. /startvote без аргументов)\n"
        "/voteresults — текущий счёт активного/последнего голосования\n"
        "/pushcomeback ТЕКСТ — пуш только тем, кто заходил 1-3 дня назад\n"
        "/verify @ник|ID — отметить игрока проверенным (✅ в заявках на вывод), /unverify — снять\n"
        "/addsocial ССЫЛКА|CHAT_ID|НАГРАДА|НАЗВАНИЕ — добавить соц.задание (группа/канал)\n"
        "/addsocialbot ССЫЛКА|VERIFY_URL|VERIFY_KEY|НАГРАДА|НАЗВАНИЕ — соц.задание за бота-партнёра\n"
        "/addsociallink ССЫЛКА|НАГРАДА|НАЗВАНИЕ — соц.задание-ссылка БЕЗ проверки (сразу по клику)\n"
        "/listsocial — список соц.заданий\n"
        "/removesocial ID — удалить соц.задание\n"
        "/renewsocial ID [дней] — продлить соц.задание (тот же ID, без сброса уже сделанных клеймов, по умолчанию 30 суток)\n"
        "/campaignstats [НАЗВАНИЕ] — статистика по рекламным кампаниям\n"
        "/starttournament — запустить турнир недели (48ч, рассылка всем)\n"
        "/stoptournament — остановить турнир досрочно\n"
        "/tournamentstats — рейтинг турнира\n"
        "/clanslist — список всех созданных кланов (состав, капитан, дата)\n"
        "/clanxp ID ±N — посмотреть или поправить опыт клана\n"
        "/scanexploits — найти накрутку через старые команды лотереи (по журналу всех игроков)\n"
        "/traffic — сколько бот качает из Firebase по разделам (/traffic reset — обнулить)\n"
        "/clantournaments — список активных клановых турниров (ID, статус, дедлайн)\n"
        "/clanforce ID — принудительно продвинуть зависший клановый турнир\n"
        "/bigfishingstatus — статус «Большой рыбалки» (набор или живой топ-5)\n"
        "/finance [today|week|month|month N] — отчёт по доходу/расходу в USD (с 1 октября 2026); month N — календарный месяц N (1-12)\n"
        "/addexpense категория сумма [заметка] — ручной расход (хостинг и т.п.)\n"
        "/addincome категория сумма [заметка] — ручной доход\n"
        "/comm — список команд\n\n"
        "🎮 <b>Команды для всех:</b>\n\n"
        "/start — запустить игру\n\n"
        "💬 Чат игроков: https://t.me/+cLBHDCmOkaA3NWQy"
    )
    chunk = ''
    for line in text.split('\n'):
        if len(chunk) + len(line) + 1 > 3800:
            await message.answer(chunk, parse_mode="HTML")
            chunk = ''
        chunk += line + '\n'
    if chunk.strip():
        await message.answer(chunk, parse_mode="HTML")


def is_ban_active(value, now_ms):
    """
    banned/{id} теперь хранит либо True (бан навсегда, как раньше — /ban, /ban_ids,
    /ban_referrals), либо число — unix-время в мс, до которого действует временный бан
    (/tempban). Формат сохранён обратно совместимым: старые постоянные баны (просто True)
    продолжают работать как есть, ничего мигрировать не нужно.
    """
    if value is True:
        return True
    if isinstance(value, (int, float)):
        return now_ms < value
    return False


_BAN_CACHE = {}           # str(uid) -> (проверено_ms, значение banned/{uid})
BAN_CACHE_TTL_MS = 600000


async def user_is_banned(user_id):
    """Бан на сервере (с 08.10.2026). Раньше banned/{uid} проверяла только сама игра (экран «Доступ
    ограничен») и несколько клановых действий — забаненный со скриптом мог дальше слать /actions,
    /sync, крутить лотерею, брать энергию и заказывать вывод. Кэш 10 мин; /ban, /tempban, /unban
    сбрасывают его сразу. Сбой чтения = «не забанен» (не ломаем игру честным)."""
    import aiohttp
    key = str(user_id)
    now_ms = int(time_module.time() * 1000)
    cached = _BAN_CACHE.get(key)
    if cached and (cached[1] is True or now_ms - cached[0] < BAN_CACHE_TTL_MS):
        return is_ban_active(cached[1], now_ms)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/banned/{key}.json{FB_AUTH}") as r:
                val = await r.json() if r.status == 200 else None
    except Exception as e:
        print(f"[user_is_banned] {key}: {e}")
        return False
    _BAN_CACHE[key] = (now_ms, val)
    return is_ban_active(val, now_ms)


def banned_response():
    return web.json_response({'error': 'account banned'}, status=403, headers=CORS)


LOC_NAMES = {'pond': '🌿 Пруд', 'river': '🏞 Река', 'tropics': '🌴 Тропики', 'deep': '🌊 Глубины', 'space': '🚀 Космос'}
UPG_NAMES = {'rod': 'Удочка', 'net': 'Сеть', 'boat': 'Лодка', 'sonar': 'Сонар'}
TRANSPORT_NAMES = {'bike': '🚲 Велосипед', 'moped': '🛵 Мопед', 'car': '🚗 Машина', 'truck': '🚛 Грузовик', 'rentalTruck': '🚛🚚 Грузовик с прицепом'}


def describe_action(act):
    """
    Человекочитаемая метка одного действия — для /actionlog при крупных списаниях/начислениях
    (см. summarize_actions_for_log). Не претендует на полноту по всем типам действий,
    только по тем, что реально могут дать разовую трату/начисление от 10,000 монет —
    для мелочи (тапы, продажа) подробности не нужны, там и так всё понятно по сумме.
    """
    t = act.get('type')
    if t == 'unlock_location':
        return f"🗺 разлочка {LOC_NAMES.get(act.get('loc'), act.get('loc'))}"
    if t == 'buy_upgrade':
        return f"⬆️ апгрейд {UPG_NAMES.get(act.get('upg'), act.get('upg'))}"
    if t == 'buy_transport':
        return f"🚚 покупка {TRANSPORT_NAMES.get(act.get('transport'), act.get('transport'))}"
    if t == 'repair_transport':
        return f"🔧 ремонт {TRANSPORT_NAMES.get(act.get('transport'), act.get('transport'))}"
    if t == 'buy_supplies':
        return f"🧂🔪 заказ соль={act.get('salt', 0)}/нож={act.get('knife', 0)}"
    if t == 'admin_grant':
        return f"👑 админ-начисление +{act.get('amount', 0)}"
    if t == 'bulk_sell':
        return f"💰 оптовая продажа {act.get('kind', '?')} x{act.get('qty', '?')}"
    if t == 'open_deposit':
        return f"🏦 открыт вклад {act.get('amount', '?')} на {act.get('termDays', '?')}д"
    if t == 'close_deposit':
        return f"🏦 закрыт вклад {act.get('id', '?')}"
    return t or '?'


def summarize_actions_for_log(actions, delta):
    """
    Разбивка по типам действий для /actionlog — теперь добавляется в КАЖДУЮ запись,
    независимо от суммы изменения за запрос. Раньше показывалась только при сумме от
    10,000 монет (в любую сторону), и это дважды мешало разобрать реально подозрительные
    случаи — единичное действие на скромную сумму (например, ровно -5,000 одним запросом)
    оставалось без объяснения просто потому, что не дотягивало до порога. Обычный тап/
    продажа пачкой по-прежнему видны одной строкой по сумме, детали здесь не мешают —
    просто дают точный источник, а не только цифру.
    """
    counts = {}
    for act in actions:
        if not isinstance(act, dict):
            continue
        label = describe_action(act)
        counts[label] = counts.get(label, 0) + 1
    return [f"{label} x{n}" if n > 1 else label for label, n in counts.items()]


@dp.message(Command('syncerrors'))
async def syncerrors_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    await message.answer("⏳ Загружаю список ошибок синхронизации...")
    import aiohttp, time
    from datetime import datetime, timezone, timedelta
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/sync_errors.json{FB_AUTH}") as resp:
                errors = await resp.json()
            if not errors:
                await message.answer("✅ Ошибок синхронизации нет — все игроки сохраняются нормально.")
                return

            # Гостевые pid (p_...) — это сессии без настоящего Telegram-контекста (открыли
            # игру не в Telegram, tg.initDataUnsafe.user не пойман, см. getPlayerId() в
            # index.html). Firebase Rules намеренно не дают им писать в saves/ — то же
            # самое всё равно отклонит и backend без настоящего init_data. Это ожидаемо и
            # никогда не станет реальной проблемой, поэтому не засоряем ими диагностику.
            errors = {pid: info for pid, info in errors.items() if not pid.startswith('p_')}
            if not errors:
                await message.answer("✅ Ошибок синхронизации у реальных игроков нет (есть только ожидаемые отказы у гостевых сессий вне Telegram).")
                return

            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                lb = await resp.json()

        id_to_name = {}
        if lb:
            for v in lb.values():
                pid_key = f"tg_{v.get('userId')}"
                username = v.get('username', '')
                first_name = v.get('firstName', '')
                if username:
                    id_to_name[pid_key] = f"@{username}"
                elif first_name:
                    id_to_name[pid_key] = first_name

        lines = [f"⚠️ Игроков с ошибками синхронизации: {len(errors)}\n"]
        items = sorted(errors.items(), key=lambda x: x[1].get('ts', 0), reverse=True)
        for pid, info in items[:30]:
            name = id_to_name.get(pid, pid)
            ts = info.get('ts', 0)
            msg = info.get('message', '—')
            if ts:
                dt = datetime.fromtimestamp(ts / 1000, tz=timezone(timedelta(hours=3)))
                time_str = dt.strftime('%d.%m %H:%M')
            else:
                time_str = '?'
            lines.append(f"👤 {name} — {time_str} МСК\n   {msg[:100]}")

        await message.answer("\n".join(lines))
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.callback_query(F.data.startswith('vfy:'))
async def verify_button(cb: types.CallbackQuery):
    """Кнопка «✅ Отметить проверенным» под заявкой на вывод."""
    if cb.from_user.id != ADMIN_ID:
        await cb.answer()
        return
    uid = cb.data.split(':', 1)[1]
    try:
        await verify_player(uid, True)
        label, ok = await verify_status(uid)
        await cb.answer("✅ Отмечен проверенным")
        try:
            text = cb.message.text or ''
            lines = text.split('\n')
            if len(lines) > 1 and lines[1].startswith('👤'):
                name = lines[1].split(' ')[1] if len(lines[1].split(' ')) > 1 else ''
                lines[1] = f"👤 {name} {label}"
            await cb.message.edit_text('\n'.join(lines),
                                       reply_markup=verify_keyboard(uid, ok, _paid_btn_from_markup(getattr(cb.message, 'reply_markup', None))))
        except Exception:
            pass
    except Exception as e:
        await cb.answer(f"❌ Ошибка: {e}", show_alert=True)


@dp.callback_query(F.data.startswith('paid:'))
async def paid_button_press(cb: types.CallbackQuery):
    """«💸 Выплачено» — сначала переспрашиваем (случайное нажатие = ложное уведомление игроку)."""
    if cb.from_user.id != ADMIN_ID:
        await cb.answer()
        return
    uid, amount, rid, kind = _parse_paid(cb.data)
    tail = ':s' if kind == 's' else ''
    await cb.answer()
    await cb.message.edit_reply_markup(reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text=f"✅ Да, {_paid_amount_text(amount, kind)}", callback_data=f"paidok:{uid}:{amount}:{rid}{tail}"),
        InlineKeyboardButton(text="↩️ Отмена", callback_data=f"paidno:{uid}:{amount}:{rid}{tail}"),
    ]]))


@dp.callback_query(F.data.startswith('paidno:'))
async def paid_cancel(cb: types.CallbackQuery):
    if cb.from_user.id != ADMIN_ID:
        await cb.answer()
        return
    uid, amount, rid, kind = _parse_paid(cb.data)
    await cb.answer("Отменено")
    _, ok = await verify_status(uid)
    await cb.message.edit_reply_markup(reply_markup=verify_keyboard(uid, ok, paid_button(uid, amount, rid, kind)))


@dp.callback_query(F.data.startswith('paidok:'))
async def paid_confirm(cb: types.CallbackQuery):
    """Подтверждено: уведомление игроку (как /pay), запись в paid_log, заявка удаляется из группы."""
    if cb.from_user.id != ADMIN_ID:
        await cb.answer()
        return
    import aiohttp
    uid, usdt, rid, kind = _parse_paid(cb.data)
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    # Защита от двойного уведомления (двойное нажатие, повтор колбэка Telegram).
    flag_url = f"{base}/paid_log/{uid}_{rid}{'s' if kind == 's' else ''}.json{FB_AUTH}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(flag_url) as r:
                already = await r.json()
            if already:
                await cb.answer("Уже отмечено выплаченным", show_alert=True)
                try:
                    await cb.message.delete()
                except Exception:
                    pass
                return
            rec = {'uid': str(uid), 'ts': int(time_module.time() * 1000)}
            rec['stars' if kind == 's' else 'usdt'] = usdt
            await session.put(flag_url, json=rec)
    except Exception as e:
        await cb.answer(f"❌ Не записалось в базу: {e}. Попробуй ещё раз.", show_alert=True)
        return
    try:
        if kind == 's':
            await send_stars_notice(uid, usdt)
        else:
            await send_payout_notice(uid, usdt)
    except Exception as e:
        # Игрок заблокировал бота и т.п. — выплата всё равно отмечена, заявку оставляем с пометкой.
        await cb.answer("⚠️ Отмечено, но уведомление игроку не дошло (наверное, заблокировал бота)", show_alert=True)
        try:
            await cb.message.edit_text((cb.message.text or '') + f"\n\n💸 Выплачено, но уведомление не дошло: {e}",
                                       reply_markup=None)
        except Exception:
            pass
        return
    await cb.answer(f"✅ Игрок уведомлён о выплате {_paid_amount_text(usdt, kind)}")
    _spawn_bg(post_public_payout(uid, usdt, kind))
    try:
        await cb.message.delete()
    except Exception:
        # Старое сообщение (>48 ч) бот может не суметь удалить — тогда хотя бы помечаем.
        try:
            await cb.message.edit_text((cb.message.text or '') + "\n\n💸 Выплачено, игрок уведомлён.", reply_markup=None)
        except Exception:
            pass


@dp.callback_query(F.data.startswith('vinfo:'))
async def verify_info_button(cb: types.CallbackQuery):
    """Кнопка «🔍 Проверить» — присылает /playerinfo игрока."""
    if cb.from_user.id != ADMIN_ID:
        await cb.answer()
        return
    await cb.answer("⏳ Собираю данные…")
    uid = cb.data.split(':', 1)[1]
    msg = _AdminMsgProxy(cb.message, cb.from_user, f"/playerinfo {uid}")
    await playerinfo_command(msg)


class _AdminMsgProxy:
    """Минимальная «обёртка-сообщение» для вызова админ-команды из кнопки."""
    def __init__(self, message, from_user, text):
        self._m, self.from_user, self.text = message, from_user, text
        self.chat = message.chat

    async def answer(self, *a, **k):
        return await self._m.answer(*a, **k)

    async def answer_document(self, *a, **k):
        return await self._m.answer_document(*a, **k)


async def _verify_cmd(message, on):
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    cmd = '/verify' if on else '/unverify'
    if len(args) < 2:
        await message.answer(f"Использование: <code>{cmd} @ник</code> или <code>{cmd} ID</code>", parse_mode="HTML")
        return
    arg = args[1].lstrip('@')
    uid = int(arg) if arg.isdigit() else None
    if uid is None:
        import aiohttp
        async with aiohttp.ClientSession() as session:
            lb = await get_leaderboard_cached(session, "https://fishfarm-3a4f8-default-rtdb.firebaseio.com")
        for v in (lb or {}).values():
            if isinstance(v, dict) and str(v.get('username', '')).lower() == arg.lower():
                uid = v.get('userId')
                break
    if not uid:
        await message.answer(f"❌ Игрок @{arg} не найден в рейтинге. Попробуй по ID.")
        return
    await verify_player(uid, on)
    if on:
        label, _ = await verify_status(uid)
        await message.answer(f"👤 {args[1]} (ID {uid}) — {label}. Следующие заявки придут с ✅.")
    else:
        await message.answer(f"👤 {args[1]} (ID {uid}) — отметка снята, заявки снова придут с ❌.")


@dp.message(Command('verify'))
async def verify_command(message: types.Message):
    await _verify_cmd(message, True)


@dp.message(Command('unverify'))
async def unverify_command(message: types.Message):
    await _verify_cmd(message, False)


@dp.message(Command('playerinfo'))
async def playerinfo_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2:
        await message.answer("Использование:\n<code>/playerinfo @username</code> или <code>/playerinfo 123456789</code> (по ID)", parse_mode="HTML")
        return
    arg = args[1].lstrip('@')
    import aiohttp, time
    from datetime import datetime, timezone, timedelta
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            if arg.isdigit():
                uid = int(arg)
                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                    lb = await resp.json()
                lb_entry = None
                if lb:
                    for v in lb.values():
                        if v.get('userId') == uid:
                            lb_entry = v
                            break
                username = (lb_entry.get('username') if lb_entry and lb_entry.get('username') else None)
            else:
                username = arg.lower()
                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                    lb = await resp.json()
                uid = None
                lb_entry = None
                if lb:
                    for v in lb.values():
                        if str(v.get('username', '')).lower() == username:
                            uid = v.get('userId')
                            lb_entry = v
                            break
                if not uid:
                    await message.answer(f"❌ Игрок @{username} не найден в лидерборде. Попробуй по ID.")
                    return

            pid = f"tg_{uid}"
            async with session.get(f"{base}/saves/{pid}.json{FB_AUTH}") as resp:
                sv = await resp.json()
            if not sv:
                await message.answer(f"❌ Нет сохранения для ID {uid}.")
                return

            async with session.get(f"{base}/referrals/used/{uid}.json{FB_AUTH}") as resp:
                referrer_id = await resp.json()

            async with session.get(f"{base}/known_starts/{uid}.json{FB_AUTH}") as resp:
                known_start = await resp.json()

            async with session.get(f"{base}/premium/{pid}.json{FB_AUTH}") as resp:
                premium_until = await resp.json()

            async with session.get(f"{base}/referrals/by/{uid}.json{FB_AUTH}") as resp:
                referred_by_him = await resp.json()
            async with session.get(f"{base}/suspicious_actions/{pid}.json{FB_AUTH}") as resp:
                suspicious = await resp.json()

            # Суммарно выведено за всё время — считаем по withdrawals_log, где теперь
            # (с добавлением user_id в запись при каждом выводе) можно фильтровать по игроку.
            # Выводы ДО этого изменения не будут учтены — там user_id ещё не писался.
            # С 26.09.2026 (переход на USDT по итогам голосования) новые записи несут
            # currency:"usdt" и поле "usdt"; более старые записи без currency — это
            # исторические выводы в GRAM по рыночному курсу НА МОМЕНТ отправки, их нельзя
            # задним числом пересчитать в доллары (курс GRAM тогда был другим) — поэтому
            # считаем и показываем ОТДЕЛЬНО, а не одной смешанной суммой.
            async with session.get(f"{base}/withdrawals_log.json{FB_AUTH}") as resp:
                withdrawals = await resp.json()
            total_gram_withdrawn = 0.0
            total_usdt_withdrawn = 0.0
            gram_withdrawal_count = 0
            usdt_withdrawal_count = 0
            if isinstance(withdrawals, dict):
                for w in withdrawals.values():
                    if isinstance(w, dict) and str(w.get('user_id', '')) == str(uid):
                        if w.get('currency') == 'usdt':
                            total_usdt_withdrawn += float(w.get('usdt', 0) or 0)
                            usdt_withdrawal_count += 1
                        else:
                            total_gram_withdrawn += float(w.get('gram', 0) or 0)
                            gram_withdrawal_count += 1
            withdrawal_count = gram_withdrawal_count + usdt_withdrawal_count

            async with session.get(f"{base}/banned/{uid}.json{FB_AUTH}") as resp:
                ban_val = await resp.json()

        display_name = f"@{username}" if username else "без ника"
        lines = [f"👤 {display_name} (ID: {uid})"]

        registered_at = known_start.get('registered_at') if isinstance(known_start, dict) else None
        if registered_at:
            reg_dt = datetime.fromtimestamp(registered_at / 1000, tz=timezone(timedelta(hours=3)))
            lines.append(f"📅 Регистрация: {reg_dt.strftime('%d.%m.%Y %H:%M')} МСК")
        else:
            lines.append("📅 Регистрация: неизвестна (игрок зашёл до внедрения этого учёта)")

        loc = sv.get('loc', 'pond')
        ulocs = sv.get('ulocs', ['pond'])
        loc_names_str = ', '.join(LOC_NAMES.get(l, l) for l in ulocs)
        lines.append(f"📍 Сейчас: {LOC_NAMES.get(loc, loc)}")
        lines.append(f"🗺 Разлочено: {loc_names_str}")

        upg_levels = sv.get('upgLevels') or {}
        # Автодоход считаем здесь же, а не только в конце (где is_prem пересчитывается для
        # блока Premium) — заранее, чтобы строка прокачки сразу показывала цифру монет/мин
        # по каждой локации, без необходимости отдельно лезть в LOCATION_MULT/AUTO_PER_LEVEL руками.
        _is_prem_for_auto = bool(premium_until) and premium_until > int(time_module.time() * 1000)
        if upg_levels:
            lines.append("")
            lines.append("🎣 Прокачка по локациям:")
            for loc_id in ulocs:
                lv = upg_levels.get(loc_id, {})
                parts = [f"{UPG_NAMES.get(k,k)} {lv.get(k,0)}" for k in ['rod', 'net', 'boat', 'sonar']]
                auto_per_min = sum(AUTO_PER_LEVEL.get(k, 0) * int(lv.get(k, 0) or 0) for k in ('net', 'boat', 'sonar'))
                auto_per_min = auto_per_min * LOCATION_MULT.get(loc_id, 1) * (PREMIUM_AUTO_MULT if _is_prem_for_auto else 1)
                lines.append(f"  {LOC_NAMES.get(loc_id, loc_id)}: " + ", ".join(parts) + f" — 🔄 {auto_per_min:.1f} монет/мин")

        transport = sv.get('transport', 'bike')
        # Старые аккаунты хранят это под именами utrans/dur (до переименования полей в
        # клиенте) — без фолбэка сюда показывался бы "куплен только bike" даже у игрока
        # с реально купленным транспортом (см. тот же фикс в /actions выше).
        dur = sv.get('durability') or sv.get('dur') or {}
        dur_str = ", ".join(f"{k}:{v}%" for k, v in dur.items()) if dur else "—"
        owned = sv.get('unlockedTransports') or sv.get('utrans') or ['bike']
        owned_str = ", ".join(owned) if owned else "bike"
        lines.append("")
        lines.append(f"🚛 Куплено: {owned_str}")
        lines.append(f"🚛 Сейчас выбран: {transport} ({dur_str})")

        coins = sv.get('coins', 0)
        total_earned = sv.get('totalEarned', 0)
        caught = sv.get('caught', 0)
        lines.append(f"🪙 Баланс: {coins:,.0f} · Всего заработано: {total_earned:,.0f} · Поймано: {caught:,}")
        if usdt_withdrawal_count:
            lines.append(f"💵 Выведено USDT (TON): ${total_usdt_withdrawn:,.2f} ({usdt_withdrawal_count} вывод(ов))")
        if gram_withdrawal_count:
            lines.append(f"💎 Выведено GRAM (до перехода на USDT): {total_gram_withdrawn:,.5f} ({gram_withdrawal_count} вывод(ов))")
        if not withdrawal_count:
            lines.append("💵 Выведено: 0 (выводов не было)")

        # Оплаты звёздами — отдельный узел (stars_payments/{pid}, append-only лог, пишется
        # в successful_payment на КАЖДЫЙ платёж), не входит в saves/{pid}, поэтому без
        # явного запроса невидим здесь же, как и эскроу доставки ниже.
        try:
            async with aiohttp.ClientSession() as ssession:
                async with ssession.get(f"{base}/stars_payments/{pid}.json{FB_AUTH}") as sresp:
                    stars_data = await sresp.json()
        except Exception:
            stars_data = None
        if isinstance(stars_data, dict) and stars_data:
            total_stars = sum(float(p.get('amount', 0) or 0) for p in stars_data.values() if isinstance(p, dict))
            lines.append(f"⭐ Оплачено звёзд всего: {total_stars:,.0f}⭐ ({len(stars_data)} платеж(ей))")
        else:
            lines.append("⭐ Оплачено звёзд всего: 0 (оплат не было)")
        if float((sv or {}).get('purchasedCoins') or 0) > 0:
            lines.append(f"💰 Куплено монет: {float(sv.get('purchasedCoins') or 0):,.0f} за {int(sv.get('purchasedStars') or 0)}⭐ (не входят в «Заработано»)")

        now_ms = int(time.time() * 1000)
        is_prem = bool(premium_until) and premium_until > now_ms
        if is_prem:
            until_dt = datetime.fromtimestamp(premium_until / 1000, tz=timezone(timedelta(hours=3)))
            lines.append(f"💎 Premium: активен до {until_dt.strftime('%d.%m.%Y %H:%M')} МСК")
        else:
            lines.append("💎 Premium: не активен")

        # NFT-доход (17.11) — кошелёк и количество берём из того же sv (кэш nftCount,
        # обновляется раз в NFT_HOLDINGS_CHECK_INTERVAL_MS), привязку смотрим отдельно,
        # т.к. это другой узел (linked_wallets, не saves). Своя сессия — к этому месту
        # функции исходная `session` (из `async with aiohttp.ClientSession()` выше) уже
        # закрыта, использовать её тут давало "Session is closed" (поймано вживую 17.11).
        async with aiohttp.ClientSession() as _lw_session:
            async with _lw_session.get(f"{base}/linked_wallets/{pid}.json{FB_AUTH}") as _lw_resp:
                _lw = await _lw_resp.json()
        _lw_wallet = (_lw or {}).get('wallet') if isinstance(_lw, dict) else None
        if _lw_wallet:
            nft_count = int(sv.get('nftCount') or 0)
            nft_per_day = round(nft_daily_income(nft_count, sv.get('nftSpecial')) * 1000) / 1000
            lines.append(f"🖼 NFT на кошельке: {nft_count} (+{nft_per_day:g} монет/сутки) — {_lw_wallet}")
        else:
            lines.append("🖼 NFT: кошелёк не привязан (TonConnect)")

        # Энергия — раньше не показывалась здесь вообще, хотя sv её и так уже содержит.
        # Из-за этого расследование жалоб вида "оплатил заполнение энергии, не сработало"
        # (см. ID 829362447) приходилось вести вслепую, не видя текущего числа. Считаем
        # с тем же реgenом, что и сервер в /actions и compute_earning_ceiling.
        max_energy = 150 if is_prem else 100
        raw_energy = sv.get('energy')
        raw_energy = max_energy if raw_energy is None else float(raw_energy)
        last_energy_update = sv.get('lastEnergyUpdate') or 0
        if last_energy_update:
            regen_sec = max(0, (now_ms - last_energy_update) / 1000)
            current_energy = energy_now(raw_energy, regen_sec, max_energy)
            upd_dt = datetime.fromtimestamp(last_energy_update / 1000, tz=timezone(timedelta(hours=3)))
            lines.append(f"⚡ Энергия: {current_energy:.1f}/{max_energy} (сохранено {raw_energy:.1f}, обновлено {upd_dt.strftime('%d.%m %H:%M')} МСК)")
        else:
            lines.append(f"⚡ Энергия: {raw_energy:.1f}/{max_energy} (нет времени обновления)")

        if ban_val is True:
            lines.append("🚫 Бан: НАВСЕГДА")
        elif isinstance(ban_val, (int, float)) and ban_val > now_ms:
            ban_until_dt = datetime.fromtimestamp(ban_val / 1000, tz=timezone(timedelta(hours=3)))
            lines.append(f"🚫 Бан: временный, до {ban_until_dt.strftime('%d.%m.%Y %H:%M')} МСК")
        else:
            lines.append("✅ Бан: нет")
        sus_desc = describe_suspicious(suspicious)
        if sus_desc:
            lines.append(f"⚠️ Автоотметки (лишнее отклонено): {sus_desc}")

        if referrer_id:
            lines.append(f"👥 Пришёл по рефералке от ID: {referrer_id}")
        else:
            lines.append("👥 Реферер: нет")
        ref_count = len(referred_by_him) if isinstance(referred_by_him, dict) else 0
        lines.append(f"👥 Сам пригласил рефералов: {ref_count}")

        lottery_stats = sv.get('lotteryStats') or {}
        if isinstance(lottery_stats, dict) and lottery_stats:
            ad_spins = lottery_stats.get('adSpins', 0)
            star_spins = lottery_stats.get('starSpins', 0)
            prem_spins = lottery_stats.get('premiumSpins', 0)
            total_spins = ad_spins + star_spins + prem_spins
            wins = lottery_stats.get('wins') or {}
            wins_str = ", ".join(f"{k}:{v}" for k, v in wins.items()) if wins else "—"
            lines.append(
                f"🎰 Лотерея: {total_spins} круток (реклама:{ad_spins}, ⭐:{star_spins}, premium:{prem_spins})\n"
                f"   Выигрыши по типам: {wins_str}"
            )

        daily_day = sv.get('dailyDay', 0)
        daily_last = sv.get('dailyLastClaim', 0)
        if daily_last:
            days_ago = round((now_ms - daily_last) / 86400000, 1)
            lines.append(f"🎁 Стрик бонуса: день {daily_day} (последний раз {days_ago}д назад)")
        else:
            lines.append("🎁 Стрик бонуса: ни разу не забирал")

        quests = sv.get('quests') or []
        quest_progress = sv.get('questProgress') or {}
        done = sum(1 for q in quests if quest_progress.get(q, 0) > 0)
        lines.append(f"📋 Квесты сегодня: {len(quests)} заданий в списке")

        # Эскроу доставки — отдельный узел (escrow/{pid}), не входит в saves/{pid}, поэтому
        # без явного запроса эта зависшая (или просто ожидающая) сумма невидима в /playerinfo.
        try:
            async with aiohttp.ClientSession() as esession:
                async with esession.get(f"{base}/escrow/{pid}.json{FB_AUTH}") as eresp:
                    escrow_data = await eresp.json()
        except Exception:
            escrow_data = None
        if escrow_data:
            e_a = float(escrow_data.get('a', 0) or 0)
            e_b = float(escrow_data.get('b', 0) or 0)
            if e_a > 0 or e_b > 0:
                parts = []
                if e_a > 0:
                    a_since = escrow_data.get('aSince') or 0
                    a_age = round((now_ms - a_since) / 3600000, 1) if a_since else '?'
                    parts.append(f"обычная: 🪙{e_a:,.0f} (висит {a_age}ч)")
                if e_b > 0:
                    b_since = escrow_data.get('bSince') or 0
                    b_age = round((now_ms - b_since) / 3600000, 1) if b_since else '?'
                    parts.append(f"водитель: 🪙{e_b:,.0f} (висит {b_age}ч)")
                lines.append(f"📦 Эскроу доставки: {' · '.join(parts)}")

        boosts = sv.get('boosts') or {}
        active_boosts = []
        for k, v in boosts.items():
            if isinstance(v, (int, float)) and v > now_ms:
                mins_left = round((v - now_ms) / 60000)
                active_boosts.append(f"{k} ({mins_left}мин)")
        lines.append(f"⚡ Активные бустеры: {', '.join(active_boosts) if active_boosts else 'нет'}")

        last_seen = sv.get('lastSeen', 0)
        if last_seen:
            last_dt = datetime.fromtimestamp(last_seen / 1000, tz=timezone(timedelta(hours=3)))
            lines.append(f"🕐 Последнее сохранение: {last_dt.strftime('%d.%m.%Y %H:%M')} МСК")

        await message.answer("\n".join(lines))
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('actionlog'))
async def actionlog_command(message: types.Message):
    """
    Показывает записи action_logs/{pid} — снимки coins_before/coins_after на каждый
    вызов /actions. Нужно для поиска гонки записи (два параллельных запроса от одного
    игрока читают один и тот же стартовый баланс и перезаписывают друг друга — в логе
    это видно как два запроса с почти одинаковым ts, где coins_after одного не
    совпадает с coins_before следующего).
    Без даты — последние 40 записей. С датой (ДД.ММ, по МСК) — все записи за этот день.
    Примеры: /actionlog @username
             /actionlog @username 26.08
    """
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2:
        await message.answer(
            "Использование:\n<code>/actionlog @username</code> или <code>/actionlog 123456789</code> (по ID)\n"
            "С датой (МСК): <code>/actionlog @username 26.08</code>",
            parse_mode="HTML"
        )
        return
    arg = args[1].lstrip('@')
    import aiohttp
    from datetime import datetime, timezone, timedelta
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"

    day_start_ms = day_end_ms = None
    if len(args) >= 3:
        try:
            day, month = args[2].split('.')
            year = datetime.now(timezone(timedelta(hours=3))).year
            day_start = datetime(year, int(month), int(day), 0, 0, 0, tzinfo=timezone(timedelta(hours=3)))
            day_end = day_start + timedelta(days=1)
            day_start_ms = int(day_start.timestamp() * 1000)
            day_end_ms = int(day_end.timestamp() * 1000)
        except Exception:
            await message.answer("❌ Дата должна быть в формате ДД.ММ, например 26.08")
            return

    try:
        async with aiohttp.ClientSession() as session:
            if arg.isdigit():
                uid = int(arg)
            else:
                username = arg.lower()
                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                    lb = await resp.json()
                uid = None
                if lb:
                    for v in lb.values():
                        if str(v.get('username', '')).lower() == username:
                            uid = v.get('userId')
                            break
                if not uid:
                    await message.answer(f"❌ Игрок @{username} не найден в лидерборде. Попробуй по ID.")
                    return

            pid = f"tg_{uid}"
            async with session.get(f"{base}/action_logs/{pid}.json{FB_AUTH}") as resp:
                logs = await resp.json()

            if not logs:
                await message.answer(f"Логов по ID {uid} пока нет.")
                return

            items = sorted(logs.values(), key=lambda x: x.get('ts', 0))

            if day_start_ms is not None:
                # Ищем расхождения по ПОЛНОЙ истории (чтобы поймать и стык с предыдущим
                # днём), но показываем только записи за запрошенную дату.
                to_show = [e for e in items if day_start_ms <= e.get('ts', 0) < day_end_ms]
                if not to_show:
                    await message.answer(f"За {args[2]} записей по ID {uid} не найдено.")
                    return
                header = f"📜 Лог /actions для ID {uid} за {args[2]} ({len(to_show)} записей):\n"
            else:
                to_show = items[-40:]
                header = f"📜 Лог /actions для ID {uid} (последние {min(len(items), 40)} из {len(items)}):\n"

            # prev_after считаем от записи ПЕРЕД первой показанной — так стык суток
            # тоже проверяется на расхождение, а не только записи внутри одного дня.
            first_shown_ts = to_show[0].get('ts', 0)
            prev_after = None
            for e in items:
                if e.get('ts', 0) >= first_shown_ts:
                    break
                prev_after = e.get('coins_after')

            all_lines = []
            for entry in to_show:
                ts = entry.get('ts', 0)
                dt = datetime.fromtimestamp(ts / 1000, tz=timezone(timedelta(hours=3)))
                before = entry.get('coins_before', 0)
                after = entry.get('coins_after', 0)
                n = entry.get('n_actions', '?')
                src = entry.get('src')  # 'lottery_ad'/'lottery_premium'/'lottery_star'/'sync' — помечаем
                # отдельно, чтобы честные призы лотереи и легитимный /sync-прирост не путались с
                # подозрительными скачками при аудите. prize есть только у лотерейных записей —
                # у 'sync' его нет, и раньше тут печаталось буквально "[sync:None]".
                if src:
                    _prize = entry.get('prize')
                    src_label = f" [{src}:{_prize}]" if _prize is not None else f" [{src}]"
                else:
                    src_label = ""
                # Этот запрос начал считать НЕ от того баланса, на котором закончился
                # предыдущий ПОКАЗАННЫЙ запрос — т.е. в это время обрабатывались два (и
                # более) запроса от сервера ОДНОВРЕМЕННО. Само по себе это НЕ обязательно
                # второе устройство/читер: один и тот же телефон может прислать две
                # параллельные посылки, например обычный debounce-flush и отдельный
                # мгновенный flush поимки Осетрины (она не ждёт общего debounce). Деньги
                # при этом не теряются и не дублируются — списание/начисление идёт через
                # ETag с retry, здесь просто виден порядок строк в логе, не совпадающий
                # с порядком реальной записи в Firebase (10.12, уточнено после разбора
                # @mapitom — ложная тревога по одному устройству).
                mismatch = " ⚠️ ПАРАЛЛЕЛЬНЫЙ ЗАПРОС" if (prev_after is not None and abs(before - prev_after) > 0.01) else ""
                details = entry.get('details')
                details_str = f"\n   └ {', '.join(details)}" if details else ""
                all_lines.append(f"{dt.strftime('%d.%m %H:%M:%S')} · было {before:,.0f} → стало {after:,.0f} ({n} действ.){src_label}{mismatch}{details_str}")
                prev_after = after

            # Telegram режет сообщения длиннее 4096 символов — за активный день может
            # набраться и 500+ записей, что легко превышает лимит. Вместо обрезки (раньше
            # теряли часть дня молча/с ошибкой) разбиваем на несколько сообщений подряд —
            # видно ВСЁ, просто несколькими сообщениями.
            # ВАЖНО: резать по ЧИСЛУ строк (было — ровно 50) недостаточно — если у многих
            # записей длинные "└ детали" (гранты/депозиты/апгрейды с описанием), даже 50
            # коротких на вид строк всё равно может суммарно перевалить за 4096 символов.
            # Подтверждённый случай: /actionlog @StarCash_support упал с "message is too
            # long" при формально соблюдённом лимите в 50 строк. Режем по факту длины текста.
            SAFE_CHUNK_CHARS = 3500  # с запасом от 4096 — под префикс/заголовок тоже нужно место
            chunks = []
            current = []
            current_len = 0
            for line in all_lines:
                line_len = len(line) + 1  # +1 на перевод строки при склейке
                if current and current_len + line_len > SAFE_CHUNK_CHARS:
                    chunks.append(current)
                    current = []
                    current_len = 0
                current.append(line)
                current_len += line_len
            if current:
                chunks.append(current)

            # Сводка по источникам — сколько монет пришло через /sync, лотерею и обычные
            # действия. Видно сразу, без чтения сотен строк (выжимание /sync до 07.10).
            by_src = {}
            for entry in to_show:
                key = entry.get('src') or 'actions'
                cnt, gain = by_src.get(key, (0, 0.0))
                by_src[key] = (cnt + 1, gain + float(entry.get('coins_after', 0) or 0) - float(entry.get('coins_before', 0) or 0))
            src_names = {'actions': 'действия игры', 'sync': '/sync'}
            summary = "📊 Итого по источникам:\n" + "\n".join(
                f"• {src_names.get(k, k)}: {c} запис., {g:+,.0f} монет" for k, (c, g) in
                sorted(by_src.items(), key=lambda kv: -abs(kv[1][1])))

            if len(chunks) > 3:
                # Много сообщений подряд упираются в лимит Telegram (Flood control) — длинный
                # лог шлём одним файлом, в чат — только заголовок и сводку.
                content = header + "\n" + summary + "\n\n" + "\n".join(all_lines)
                await message.answer_document(
                    types.BufferedInputFile(content.encode('utf-8'), filename=f"actionlog_{uid}.txt"),
                    caption=(header + summary)[:1000])
            else:
                for i, chunk in enumerate(chunks):
                    prefix = header if i == 0 else f"📜 (продолжение {i+1}/{len(chunks)})\n"
                    await message.answer(prefix + "\n".join(chunk))
                await message.answer(summary)
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('checkgroup'))
async def checkgroup_command(message: types.Message):
    """
    Диагностика доступа бота к группе поддержки — специально на случай вроде недавней
    передачи прав на группу другому аккаунту, после которой дубли заявок на выплату
    (USDT/джекпот/возвраты за турниры) могли молча перестать приходить, потому что каждая
    такая отправка раньше была обёрнута в свой тихий try/except (см. notify_support_group
    и комментарий у SUPPORT_GROUP_ID). Проверяет три вещи по очереди: виден ли сам чат,
    какой у бота там статус/права, и проходит ли РЕАЛЬНАЯ отправка сообщения — вместо того,
    чтобы гадать по одному логу. Использует _support_group_chat_id (актуальный ID в памяти
    процесса, а не всегда исходную константу) — после автолечения миграции в supergroup
    проверяет уже новый ID, а не всегда бьётся в старый несуществующий чат.
    """
    if message.from_user.id != ADMIN_ID:
        return
    global _support_group_broken, _support_group_chat_id
    check_id = _support_group_chat_id
    lines = [f"🔍 Диагностика группы поддержки (ID {check_id}):\n"]

    try:
        chat = await bot.get_chat(check_id)
        lines.append(f"✅ Чат найден: «{chat.title}» (тип: {chat.type})")
    except Exception as e:
        lines.append(f"❌ Чат НЕ найден по этому ID: {type(e).__name__}: {e}")
        lines.append(
            "\nПохоже, у бота вообще нет доступа к этому chat_id — либо его кикнули из "
            "группы, либо группа поменяла ID (например, мигрировала в supergroup). В этом "
            "случае SUPPORT_GROUP_ID в коде нужно обновить на актуальный — узнать новый ID "
            "можно, добавив бота в группу заново и прочитав chat_id из любого сообщения там."
        )
        await message.answer("\n".join(lines))
        return

    try:
        me = await bot.get_me()
        member = await bot.get_chat_member(check_id, me.id)
        status = member.status
        lines.append(f"👤 Статус бота в группе: {status}")
        if status in ('left', 'kicked'):
            lines.append("❌ Бот больше не состоит в группе (вышел или его кикнули).")
        elif status == 'administrator' and getattr(member, 'can_post_messages', True) is False:
            lines.append("❌ Бот администратор, но право «Отправлять сообщения» у него отключено.")
        elif status == 'restricted' and not getattr(member, 'can_send_messages', True):
            lines.append("❌ Бот ограничен в правах — отправка сообщений запрещена.")
        else:
            lines.append("✅ Статус выглядит рабочим.")
    except Exception as e:
        lines.append(f"⚠️ Не удалось проверить права бота в группе: {type(e).__name__}: {e}")

    test_text = "🔧 Тестовое сообщение от /checkgroup — если ты видишь это в группе, дубли выплат снова доходят."
    try:
        await bot.send_message(check_id, test_text)
        lines.append("✅ Тестовое сообщение отправлено — проверь, что оно реально появилось в группе.")
        _support_group_broken = False
    except TelegramMigrateToChat as e:
        new_id = e.migrate_to_chat_id
        lines.append(f"❌ Группа мигрировала в supergroup: {check_id} → {new_id}")
        _support_group_chat_id = new_id  # лечим на лету для всех следующих вызовов в этом процессе
        try:
            await bot.send_message(new_id, test_text)
            lines.append(f"✅ Тестовое сообщение отправлено на НОВЫЙ ID ({new_id}) — проверь группу.")
            _support_group_broken = False
        except Exception as e2:
            lines.append(f"❌ Отправка на новый ID тоже провалилась: {type(e2).__name__}: {e2}")
        lines.append(
            f"\n❗️Это временное лечение ТОЛЬКО в памяти процесса — переживёт дальнейшую работу "
            f"бота, но не переживёт перезапуск. Обнови константу в коде: "
            f"SUPPORT_GROUP_ID = {new_id} — и задеплой, чтобы не слетело снова."
        )
    except Exception as e:
        lines.append(f"❌ Отправка тестового сообщения ПРОВАЛИЛАСЬ: {type(e).__name__}: {e}")

    await message.answer("\n".join(lines))


@dp.message(Command('maintenance'))
async def maintenance_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split(maxsplit=1)
    if len(args) < 2 or args[1].lower() not in ('on', 'off'):
        await message.answer(
            "Использование:\n"
            "<code>/maintenance on</code> — включить технические работы (игра покажет заглушку)\n"
            "<code>/maintenance off</code> — выключить, игра снова доступна",
            parse_mode="HTML"
        )
        return
    turn_on = args[1].lower() == 'on'
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            await session.put(f"{base}/config/maintenance.json{FB_AUTH}", json={
                "on": turn_on,
                "message": "Мы недолго проводим технические работы. Игра скоро вернётся, прогресс сохранён!",
                "message_en": "We're running a short maintenance. The game will be back soon, your progress is safe!"
            })
        if turn_on:
            await message.answer("🔧 Технические работы ВКЛЮЧЕНЫ. Игроки увидят заглушку.")
        else:
            await message.answer("✅ Технические работы ВЫКЛЮЧЕНЫ. Игра снова доступна игрокам.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('clear_stale_bonuses'))
async def clear_stale_bonuses_command(message: types.Message):
    """
    Разовая очистка: старые ref_bonuses/pending_rewards, начисленные ДО фикса проверки
    реального баланса при обмене — признаны нечестными и не подлежат выплате.
    """
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            r1 = await session.delete(f"{base}/ref_bonuses.json{FB_AUTH}")
            r2 = await session.delete(f"{base}/pending_rewards.json{FB_AUTH}")
        await message.answer(
            f"🧹 Очищено:\n"
            f"ref_bonuses: {'✅' if r1.status == 200 else '❌ ' + str(r1.status)}\n"
            f"pending_rewards: {'✅' if r2.status == 200 else '❌ ' + str(r2.status)}"
        )
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('fix_ref_index'))
async def fix_ref_index_command(message: types.Message):
    """
    Разовая починка: биржа рефералов писала связь только в referrals/used (кто чей реферал),
    но забывала дублировать в referrals/by (обратный индекс, "кого я пригласил") — из-за
    этого купленные на бирже рефералы не отображались у покупателя в списке друзей.
    Проходит по всем referrals/used и дописывает недостающие записи в referrals/by.
    """
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/referrals/used.json{FB_AUTH}") as resp:
                used = await resp.json()
            async with session.get(f"{base}/referrals/by.json{FB_AUTH}") as resp2:
                by = await resp2.json()

            used = used or {}
            by = by or {}
            fixed = 0
            for target_id, referrer_id in used.items():
                if not referrer_id:
                    continue
                referrer_id = str(referrer_id)
                existing = by.get(referrer_id, {})
                if not isinstance(existing, dict) or target_id not in existing:
                    await session.put(f"{base}/referrals/by/{referrer_id}/{target_id}.json{FB_AUTH}", json=True)
                    fixed += 1

        await message.answer(f"🔧 Восстановлено недостающих связей в referrals/by: {fixed}")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('premium'))
async def premium_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2:
        await message.answer(
            "Использование:\n"
            "<code>/premium @username</code> — проверить статус\n"
            "<code>/premium @username 30</code> — выдать/продлить на N дней вручную\n"
            "<code>/premium @username 0</code> — отозвать подписку",
            parse_mode="HTML"
        )
        return
    username = args[1].lstrip('@').lower()
    import aiohttp, time
    from datetime import datetime, timezone, timedelta
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                lb = await resp.json()
            uid = None
            if lb:
                for v in lb.values():
                    if str(v.get('username', '')).lower() == username:
                        uid = v.get('userId')
                        break
            if not uid:
                await message.answer(f"❌ Игрок @{username} не найден.")
                return

            if len(args) >= 3:
                days = int(args[2])
                if days <= 0:
                    await session.delete(f"{base}/premium/tg_{uid}.json{FB_AUTH}")
                    await message.answer(f"✅ Подписка @{username} отозвана.")
                else:
                    until = int(time.time() * 1000) + days * 24 * 3600 * 1000
                    await session.put(f"{base}/premium/tg_{uid}.json{FB_AUTH}", json=until)
                    until_dt = datetime.fromtimestamp(until / 1000, tz=timezone(timedelta(hours=3)))
                    await message.answer(f"✅ @{username} получил Premium до {until_dt.strftime('%d.%m.%Y %H:%M')} МСК")
            else:
                async with session.get(f"{base}/premium/tg_{uid}.json{FB_AUTH}") as resp2:
                    until = await resp2.json()
                now_ms = int(time.time() * 1000)
                if until and until > now_ms:
                    until_dt = datetime.fromtimestamp(until / 1000, tz=timezone(timedelta(hours=3)))
                    await message.answer(f"💎 @{username} — Premium активен до {until_dt.strftime('%d.%m.%Y %H:%M')} МСК")
                else:
                    await message.answer(f"— @{username} не подписан на Premium")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('breakref'))
async def breakref_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2:
        await message.answer(
            "Использование:\n<code>/breakref @username</code> или <code>/breakref 123456789</code> (по ID)\n\n"
            "Убирает связь «кем был приглашён» у указанного игрока — "
            "используется для разрыва круговых реферальных цепочек (A пригласил B, B пригласил A), "
            "или чтобы сделать игрока снова доступным на бирже рефералов.",
            parse_mode="HTML"
        )
        return
    arg = args[1].lstrip('@')
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            if arg.isdigit():
                target_uid = arg
                display_name = f"ID:{target_uid}"
            else:
                username = arg.lower()
                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                    lb = await resp.json()
                target_uid = None
                if lb:
                    for v in lb.values():
                        if str(v.get('username', '')).lower() == username:
                            target_uid = str(v.get('userId', ''))
                            break
                if not target_uid:
                    await message.answer(f"❌ Игрок @{username} не найден в лидерборде. Попробуй по ID.")
                    return
                display_name = f"@{username}"

            async with session.get(f"{base}/referrals/used/{target_uid}.json{FB_AUTH}") as resp:
                old_referrer = await resp.json()

            if not old_referrer:
                await message.answer(f"— У {display_name} и так нет реферера, разрывать нечего.")
                return

            await session.delete(f"{base}/referrals/used/{target_uid}.json{FB_AUTH}")
            await session.delete(f"{base}/referrals/by/{old_referrer}/{target_uid}.json{FB_AUTH}")

        await message.answer(f"✅ Связь разорвана: {display_name} больше не считается рефералом ID:{old_referrer}.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('breakref_all'))
async def breakref_all_command(message: types.Message):
    """
    Массовый разрыв ВСЕХ рефералов конкретного реферера — для случаев фермы ботов
    (сотни-тысячи фейковых аккаунтов, приведённых по одной ссылке). Разрывать по одному
    через /breakref в таком масштабе нереально.
    """
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2:
        await message.answer(
            "Использование:\n<code>/breakref_all @username</code> или <code>/breakref_all 123456789</code> (по ID)\n\n"
            "⚠️ Разрывает ВСЕ реферальные связи указанного реферера разом — используй для ферм ботов, "
            "не для единичных случаев (там <code>/breakref</code>).",
            parse_mode="HTML"
        )
        return
    arg = args[1].lstrip('@')
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            if arg.isdigit():
                referrer_uid = arg
            else:
                username = arg.lower()
                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                    lb = await resp.json()
                referrer_uid = None
                if lb:
                    for v in lb.values():
                        if str(v.get('username', '')).lower() == username:
                            referrer_uid = str(v.get('userId', ''))
                            break
                if not referrer_uid:
                    await message.answer(f"❌ Игрок @{username} не найден в лидерборде. Попробуй по ID.")
                    return

            async with session.get(f"{base}/referrals/by/{referrer_uid}.json{FB_AUTH}") as resp:
                his_refs = await resp.json()

            if not his_refs or not isinstance(his_refs, dict):
                await message.answer(f"— У ID:{referrer_uid} нет рефералов, разрывать нечего.")
                return

            count = 0
            for target_uid in his_refs.keys():
                await session.delete(f"{base}/referrals/used/{target_uid}.json{FB_AUTH}")
                count += 1
            await session.delete(f"{base}/referrals/by/{referrer_uid}.json{FB_AUTH}")

        await message.answer(f"✅ Разорвано {count} реферальных связей у ID:{referrer_uid}.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('ban'))
async def ban_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2:
        await message.answer("Использование:\n<code>/ban @username</code>\n\nУдаляет игрока из лидерборда/турнира, стирает прогресс, убирает из рефералов и блокирует повторный вход.", parse_mode="HTML")
        return
    username = args[1].lstrip('@').lower()
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                lb = await resp.json()

            target_pid = None
            target_uid = None
            if lb:
                for pid, v in lb.items():
                    if str(v.get('username', '')).lower() == username:
                        target_pid = pid
                        target_uid = str(v.get('userId', ''))
                        break

            if not target_pid:
                await message.answer(f"❌ Игрок @{username} не найден в лидерборде.")
                return

            # Клан: раньше бан его не трогал — забаненный оставался в составе (занимал место,
            # считался в клане). Обычного участника убираем; капитана — нет (решение Саши: без
            # автопередачи капитанства), об этом пишем ниже.
            clan_note = ''
            try:
                async with session.get(f"{base}/saves/{target_pid}/clanId.json{FB_AUTH}") as cresp:
                    ban_clan_id = await cresp.json()
                if not ban_clan_id:
                    ban_clan_id = (lb.get(target_pid) or {}).get('clanId')
                if ban_clan_id:
                    clan_note = await _remove_banned_from_clan(session, base, target_pid, target_uid, ban_clan_id)
            except Exception as ce:
                clan_note = f"\n⚠️ Клан не почищен: {ce}"

            # Удаляем из лидерборда и стираем прогресс
            await session.delete(f"{base}/leaderboard/{target_pid}.json{FB_AUTH}")
            await session.delete(f"{base}/saves/{target_pid}.json{FB_AUTH}")

            # Убираем из всех реферальных списков
            async with session.get(f"{base}/referrals/by.json{FB_AUTH}") as resp:
                by_data = await resp.json()
            if by_data and target_uid:
                for referrer_id, refs in by_data.items():
                    if isinstance(refs, dict) and target_uid in refs:
                        await session.delete(f"{base}/referrals/by/{referrer_id}/{target_uid}.json{FB_AUTH}")

            # Помечаем как забаненного — игра проверяет это при входе
            if target_uid:
                await session.put(f"{base}/banned/{target_uid}.json{FB_AUTH}", json=True)
                _BAN_CACHE.pop(str(target_uid), None)

        await message.answer(f"✅ @{username} удалён: лидерборд, прогресс, рефералы очищены. Повторный вход заблокирован."
                             f"{clan_note}")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('noads'))
async def noads_command(message: types.Message):
    """
    Персональное исключение из межстраничной рекламы во время рыбалки (checkAdMilestone
    в index.html — реклама каждые 100/200 пойманных рыб). НЕ трогает добровольную рекламу
    за вознаграждение (энергия/лотерея) — то игрок включает сам по желанию, это исключение
    только на принудительный интерстишл.
    /noads @username или /noads ID — включить исключение (больше не увидит рекламу).
    /noads @username off — снять исключение.
    """
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2:
        await message.answer(
            "Использование:\n<code>/noads @username</code> или <code>/noads ID</code> — включить исключение\n"
            "<code>/noads @username off</code> — снять исключение",
            parse_mode="HTML"
        )
        return
    arg = args[1].lstrip('@')
    turn_off = len(args) > 2 and args[2].lower() == 'off'
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            if arg.isdigit():
                uid = int(arg)
            else:
                username = arg.lower()
                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                    lb = await resp.json()
                uid = None
                if lb:
                    for v in lb.values():
                        if str(v.get('username', '')).lower() == username:
                            uid = v.get('userId')
                            break
                if not uid:
                    await message.answer(f"❌ Игрок @{username} не найден в лидерборде. Попробуй по ID.")
                    return

            if turn_off:
                await session.delete(f"{base}/no_ads/{uid}.json{FB_AUTH}")
                await message.answer(f"✅ Исключение снято — ID {uid} снова будет видеть межстраничную рекламу.")
            else:
                await session.put(f"{base}/no_ads/{uid}.json{FB_AUTH}", json=True)
                await message.answer(f"✅ ID {uid} больше не увидит межстраничную рекламу во время рыбалки. Реклама за вознаграждение (энергия/лотерея) — как обычно, по желанию игрока.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('tempban'))
async def tempban_command(message: types.Message):
    """
    Временный бан по списку ID и/или @username — в отличие от /ban_ids ничего не удаляет
    (прогресс, лидерборд, реферальные связи остаются как есть), просто блокирует вход на
    N дней. По истечении срока разбан происходит САМ — is_ban_active() перестаёт
    блокировать, как только now_ms проходит сохранённую метку, ничего вручную снимать не нужно.
    """
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split(None, 1)
    if len(args) < 2:
        await message.answer(
            "Использование:\n<code>/tempban 111 @username 333 [дней]</code>\n"
            "(ID и/или @username через пробел/запятую/строку — можно мешать; последним "
            "отдельным числом можно указать срок — если не указан, по умолчанию 7 дней)\n\n"
            "⚠️ В отличие от /ban_ids — НИЧЕГО не удаляет (прогресс и рефералка целы), "
            "только блокирует вход на указанный срок. Разбан — автоматически по истечении.",
            parse_mode="HTML"
        )
        return
    raw = args[1].replace(',', ' ').replace('\n', ' ')
    tokens = [t for t in raw.split() if t]
    days = 7
    # Последний токен — срок в днях, если это отдельное короткое число (Telegram ID
    # всегда длиннее — от 5+ цифр), а не ещё один ID.
    if tokens and tokens[-1].isdigit() and len(tokens[-1]) <= 3:
        days = int(tokens[-1])
        tokens = tokens[:-1]
    if not tokens:
        await message.answer("❌ Не нашёл ни одного ID/username во входных данных.")
        return
    if days <= 0:
        await message.answer("❌ Срок бана должен быть положительным числом дней.")
        return

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"

    # Разбираем токены на голые ID и @username — вторые резолвим через лидерборд
    # (та же логика, что уже в /pay — ищем userId по username без учёта регистра).
    id_tokens = [t for t in tokens if t.lstrip('@').isdigit()]
    username_tokens = [t.lstrip('@').lower() for t in tokens if not t.lstrip('@').isdigit()]
    target_uids = list(dict.fromkeys(t.lstrip('@') for t in id_tokens))
    not_found = []
    if username_tokens:
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                    lb_data = await resp.json()
            lb_data = lb_data or {}
            by_username = {}
            for v in lb_data.values():
                if isinstance(v, dict) and v.get('username'):
                    by_username[str(v['username']).lower()] = v.get('userId')
            for uname in username_tokens:
                uid = by_username.get(uname)
                if uid:
                    target_uids.append(str(uid))
                else:
                    not_found.append('@' + uname)
        except Exception as e:
            await message.answer(f"❌ Ошибка поиска по username: {e}")
            return
    target_uids = list(dict.fromkeys(target_uids))  # без дублей, порядок сохраняем
    if not_found:
        await message.answer("⚠️ Не нашёл в лидерборде: " + ", ".join(not_found) + (" — остальных всё равно баню." if target_uids else " Больше никого не нашёл."))
    if not target_uids:
        return

    import aiohttp, asyncio as _asyncio
    now_ms = int(time_module.time() * 1000)
    ban_until = now_ms + days * 86400000

    try:
        async with aiohttp.ClientSession() as session:
            async def ban_one(target_uid):
                pid = f"tg_{target_uid}"
                try:
                    # Сначала честно докручиваем автодоход, накопленный ДО момента бана —
                    # игрок не должен терять то, что уже реально заработал по факту.
                    async with session.get(f"{base}/saves/{pid}.json{FB_AUTH}") as resp:
                        sv = await resp.json() or {}
                    cur_loc = sv.get('loc') or 'pond'
                    if cur_loc not in LOCATION_MULT:
                        cur_loc = 'pond'
                    last_seen = sv.get('lastSeen') or now_ms
                    auto_elapsed_sec = max(0, (now_ms - last_seen) / 1000)
                    coins = float(sv.get('coins', 0) or 0)
                    total_earned = float(sv.get('totalEarned', 0) or 0)
                    auto_elapsed_sec = min(auto_elapsed_sec, OFFLINE_INCOME_MAX_SEC)
                    if auto_elapsed_sec > 0:
                        is_prem = await is_premium(int(target_uid))
                        upg_levels = sv.get('upgLevels') or {}
                        cur_lv = upg_levels.get(cur_loc, {}) if isinstance(upg_levels.get(cur_loc), dict) else {}
                        auto_per_sec = 0
                        for upg_id, per_level in AUTO_PER_LEVEL.items():
                            lvl = max(0, min(int(cur_lv.get(upg_id, 0) or 0), MAX_UPGRADE_LEVEL))
                            auto_per_sec += per_level * lvl
                        auto_per_sec = auto_per_sec * LOCATION_MULT.get(cur_loc, 1) * (PREMIUM_AUTO_MULT if is_prem else 1)
                        auto_earned = round(auto_per_sec * auto_elapsed_sec / 60 * 100) / 100
                        if auto_earned > 0:
                            coins = round((coins + auto_earned) * 100) / 100
                            total_earned = round((total_earned + auto_earned) * 100) / 100
                    # lastSeen выставляем на МОМЕНТ ОКОНЧАНИЯ бана (в будущее) — весь /actions
                    # заблокирован проверкой бана раньше, чем доходит до расчёта автодохода,
                    # так что за сам период бана ничего накопиться и не могло. Но если бы
                    # lastSeen остался в прошлом (на момент бана), при возврате сервер увидел
                    # бы "не было N дней" и задним числом накрутил бы и автодоход, и
                    # камбэк-бонус — ровно за то время, пока играть было нельзя. Выставляя
                    # lastSeen сразу на ban_until, оба пересчёта при разбане стартуют с нуля.
                    await session.patch(f"{base}/saves/{pid}.json{FB_AUTH}", json={
                        'coins': coins, 'totalEarned': total_earned, 'lastSeen': ban_until
                    })
                    await session.put(f"{base}/banned/{target_uid}.json{FB_AUTH}", json=ban_until)
                    _BAN_CACHE.pop(str(target_uid), None)
                    return True
                except Exception:
                    return False

            banned_count = 0
            chunk_size = 30
            for i in range(0, len(target_uids), chunk_size):
                chunk = target_uids[i:i+chunk_size]
                results = await _asyncio.gather(*[ban_one(u) for u in chunk])
                banned_count += sum(1 for r in results if r)

        from datetime import datetime, timezone, timedelta
        until_str = datetime.fromtimestamp(ban_until / 1000, tz=timezone(timedelta(hours=3))).strftime('%d.%m.%Y %H:%M МСК')
        await message.answer(f"✅ Временно забанено {banned_count} из {len(target_uids)} аккаунтов на {days} дн. (до {until_str}). Прогресс и рефералка не тронуты.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('unban'))
async def unban_command(message: types.Message):
    """Досрочно снять бан (постоянный или временный) — по ID или @username."""
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2:
        await message.answer("Использование:\n<code>/unban 123456789</code> или <code>/unban @username</code>", parse_mode="HTML")
        return
    arg = args[1].lstrip('@')
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        if arg.isdigit():
            target_uid = arg
            display = f"ID {target_uid}"
        else:
            username = arg.lower()
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                    lb_data = await resp.json()
            target_uid = None
            if lb_data:
                for v in lb_data.values():
                    if isinstance(v, dict) and str(v.get('username', '')).lower() == username:
                        target_uid = v.get('userId')
                        break
            if not target_uid:
                await message.answer(f"❌ Игрок @{username} не найден в лидерборде. Попробуй по ID.")
                return
            target_uid = str(target_uid)
            display = f"@{username} (ID {target_uid})"
        async with aiohttp.ClientSession() as session:
            await session.delete(f"{base}/banned/{target_uid}.json{FB_AUTH}")
            _BAN_CACHE.pop(str(target_uid), None)
        await message.answer(f"✅ Бан снят с {display}.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('banlist'))
async def banlist_command(message: types.Message):
    """Список всех активных банов — постоянных и временных (просроченные временные не
    показываем, is_ban_active() их и так больше не блокирует — они как разбаненные)."""
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp
    from datetime import datetime, timezone, timedelta
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time_module.time() * 1000)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/banned.json{FB_AUTH}") as resp:
                banned_data = await resp.json()
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                lb_data = await resp.json()
        by_uid = {}
        if isinstance(lb_data, dict):
            for v in lb_data.values():
                if isinstance(v, dict) and v.get('userId'):
                    by_uid[str(v['userId'])] = v.get('username')

        permanent, temporary = [], []
        if isinstance(banned_data, dict):
            for uid, val in banned_data.items():
                if val is True:
                    permanent.append(uid)
                elif isinstance(val, (int, float)) and val > now_ms:
                    temporary.append((uid, val))

        if not permanent and not temporary:
            await message.answer("📋 Забаненных игроков нет.")
            return

        temporary.sort(key=lambda x: x[1])  # у кого раньше кончится — вверху
        lines = [f"📋 Активные баны — навсегда: {len(permanent)}, временных: {len(temporary)}\n"]
        if permanent:
            lines.append("🚫 НАВСЕГДА:")
            for uid in permanent:
                uname = by_uid.get(str(uid))
                lines.append(f"  {'@'+uname if uname else 'ID:'+str(uid)} (ID:{uid})")
            lines.append("")
        if temporary:
            lines.append("⏳ ВРЕМЕННЫЕ:")
            for uid, until in temporary:
                uname = by_uid.get(str(uid))
                until_dt = datetime.fromtimestamp(until / 1000, tz=timezone(timedelta(hours=3)))
                left_h = round((until - now_ms) / 3600000, 1)
                lines.append(f"  {'@'+uname if uname else 'ID:'+str(uid)} (ID:{uid}) — до {until_dt.strftime('%d.%m %H:%M')} МСК (~{left_h}ч осталось)")

        text = "\n".join(lines)
        # На случай очень длинного списка — режем по 4000 символов, как в /actionlog
        for i in range(0, len(text), 4000):
            await message.answer(text[i:i+4000])
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('langstats'))
async def langstats_command(message: types.Message):
    """
    Счётчик языка по кэшу saves/{pid}/langCode (см. _cache_player_lang/_player_lang) —
    это СЫРОЙ Telegram language_code игрока на момент, когда сервер его последний раз
    видел (сейчас кэш обновляется через /clan_status), а НЕ ручной переключатель языка в
    самой игре (setLanguage() в index.html) — тот живёт только в localStorage на устройстве
    игрока и на сервер вообще не передаётся, увидеть его отсюда нельзя. "Не закэшировано"
    не значит "русский" — значит просто ещё не видели апдейт от этого игрока с момента,
    как кэш появился в коде.
    """
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves.json{FB_AUTH}") as resp:
                saves_data = await resp.json()

        ru_uids, en_uids, unknown_count = [], [], 0
        if isinstance(saves_data, dict):
            for pid, sv in saves_data.items():
                if not isinstance(sv, dict):
                    continue
                uid = pid[3:] if pid.startswith('tg_') else pid
                lang = sv.get('langCode')
                if lang == 'ru':
                    ru_uids.append(uid)
                elif lang == 'en':
                    en_uids.append(uid)
                else:
                    unknown_count += 1

        total = len(ru_uids) + len(en_uids) + unknown_count
        lines = [
            "🌐 Язык клиента Telegram (по кэшу langCode):",
            f"🇷🇺 ru: {len(ru_uids)}",
            f"🇬🇧 en: {len(en_uids)}",
            f"❔ ещё не закэшировано (давно не заходили с момента добавления кэша): {unknown_count}",
            f"Всего аккаунтов: {total}",
        ]

        text = "\n".join(lines)
        for i in range(0, len(text), 4000):
            await message.answer(text[i:i+4000])
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('deplist'))
async def deplist_command(message: types.Message):
    """Список всех активных банковских вкладов по всем игрокам — сортировка "скоро
    закроются — вверху", как и в самой игре."""
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp
    from datetime import datetime, timezone, timedelta
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time_module.time() * 1000)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves.json{FB_AUTH}") as resp:
                saves_data = await resp.json()
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                lb_data = await resp.json()
        by_uid = {}
        if isinstance(lb_data, dict):
            for v in lb_data.values():
                if isinstance(v, dict) and v.get('userId'):
                    by_uid[str(v['userId'])] = v.get('username')

        all_deposits = []
        total_amount = 0.0
        if isinstance(saves_data, dict):
            for pid, sv in saves_data.items():
                if not isinstance(sv, dict):
                    continue
                deps = sv.get('deposits')
                if not isinstance(deps, list):
                    continue
                uid = pid[3:] if pid.startswith('tg_') else pid
                for d in deps:
                    if not isinstance(d, dict):
                        continue
                    all_deposits.append((uid, d))
                    total_amount += float(d.get('amount', 0) or 0)

        if not all_deposits:
            await message.answer("📋 Активных вкладов нет.")
            return

        all_deposits.sort(key=lambda x: x[1].get('endsAt', 0))  # скоро закроются — вверху
        lines = [f"🏦 Активных вкладов: {len(all_deposits)} · общая сумма в них: {total_amount:,.0f} монет\n"]
        for uid, d in all_deposits:
            uname = by_uid.get(str(uid))
            amount = float(d.get('amount', 0) or 0)
            term_days = d.get('termDays', 0)
            rate = DEPOSIT_RATES.get(term_days, 0)
            interest = round(amount * rate * (term_days / DEPOSIT_YEAR_DAYS) * 100) / 100
            ends_at = d.get('endsAt', 0)
            matured = ends_at <= now_ms
            end_dt = datetime.fromtimestamp(ends_at / 1000, tz=timezone(timedelta(hours=3)))
            status = "готов к закрытию" if matured else f"до {end_dt.strftime('%d.%m %H:%M')} МСК"
            lines.append(f"  {'@'+uname if uname else 'ID:'+str(uid)} (ID:{uid}) — {amount:,.0f} на {term_days}д ({rate*100:.0f}% годовых, +{interest:,.0f}) — {status}")

        text = "\n".join(lines)
        for i in range(0, len(text), 4000):
            await message.answer(text[i:i+4000])
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('ban_ids'))
async def ban_ids_command(message: types.Message):
    """
    Точечный бан по СПИСКУ конкретных ID — для случая, когда у игрока часть рефералов
    боты, а часть настоящие (в отличие от /ban_referrals, который сносит ВСЕХ разом).
    Для каждого ID: определяет ЕГО реферера (у разных ID из списка он может отличаться),
    банит (лидерборд+прогресс+запрет входа), разрывает связь именно с ЕГО реферером —
    остальные рефералы этого реферера не трогает.
    """
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split(None, 1)
    if len(args) < 2:
        await message.answer(
            "Использование:\n<code>/ban_ids 111 222 333</code>\n(ID через пробел, запятую или с новой строки)\n\n"
            "⚠️ Банит перечисленные аккаунты (лидерборд+прогресс+запрет входа) и разрывает "
            "связь КАЖДОГО именно с ЕГО реферером — остальных рефералов не трогает.",
            parse_mode="HTML"
        )
        return
    raw = args[1].replace(',', ' ').replace('\n', ' ')
    target_uids = [t for t in raw.split() if t.isdigit()]
    target_uids = list(dict.fromkeys(target_uids))  # без дублей, порядок сохраняем
    if not target_uids:
        await message.answer("❌ Не нашёл ни одного числового ID во входных данных.")
        return

    import aiohttp, asyncio as _asyncio
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    await message.answer(f"⏳ Баню {len(target_uids)} аккаунтов пачками, это может занять пару минут...")

    try:
        async with aiohttp.ClientSession() as session:
            async def ban_one(target_uid):
                pid = f"tg_{target_uid}"
                try:
                    async with session.get(f"{base}/referrals/used/{target_uid}.json{FB_AUTH}") as resp:
                        referrer_id = await resp.json()
                    await session.delete(f"{base}/leaderboard/{pid}.json{FB_AUTH}")
                    await session.delete(f"{base}/saves/{pid}.json{FB_AUTH}")
                    await session.delete(f"{base}/referrals/used/{target_uid}.json{FB_AUTH}")
                    if referrer_id:
                        await session.delete(f"{base}/referrals/by/{referrer_id}/{target_uid}.json{FB_AUTH}")
                    await session.put(f"{base}/banned/{target_uid}.json{FB_AUTH}", json=True)
                    _BAN_CACHE.pop(str(target_uid), None)
                    return True
                except Exception:
                    return False

            banned_count = 0
            chunk_size = 30
            for i in range(0, len(target_uids), chunk_size):
                chunk = target_uids[i:i+chunk_size]
                results = await _asyncio.gather(*[ban_one(u) for u in chunk])
                banned_count += sum(1 for r in results if r)

        await message.answer(f"✅ Забанено {banned_count} из {len(target_uids)} аккаунтов из списка.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('ban_referrals'))
async def ban_referrals_command(message: types.Message):
    """
    Массовый бан ВСЕХ рефералов конкретного реферера — для ферм ботов (сотни-тысячи
    фейковых аккаунтов по одной ссылке). Банит каждого (лидерборд+прогресс+блокировка входа),
    разрывает связь с реферером. Обрабатывает пачками, чтобы не зависнуть на тысяче аккаунтов.
    """
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    if len(args) < 2:
        await message.answer(
            "Использование:\n<code>/ban_referrals @username</code> или <code>/ban_referrals 123456789</code> (по ID реферера)\n\n"
            "⚠️ Банит ВСЕХ рефералов этого игрока разом (лидерборд+прогресс+запрет входа) — для ферм ботов.",
            parse_mode="HTML"
        )
        return
    arg = args[1].lstrip('@')
    import aiohttp, asyncio as _asyncio
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            if arg.isdigit():
                referrer_uid = arg
            else:
                username = arg.lower()
                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                    lb = await resp.json()
                referrer_uid = None
                if lb:
                    for v in lb.values():
                        if str(v.get('username', '')).lower() == username:
                            referrer_uid = str(v.get('userId', ''))
                            break
                if not referrer_uid:
                    await message.answer(f"❌ Игрок @{username} не найден в лидерборде. Попробуй по ID.")
                    return

            async with session.get(f"{base}/referrals/by/{referrer_uid}.json{FB_AUTH}") as resp:
                his_refs = await resp.json()

            if not his_refs or not isinstance(his_refs, dict):
                await message.answer(f"— У ID:{referrer_uid} нет рефералов, банить некого.")
                return

            target_uids = list(his_refs.keys())
            await message.answer(f"⏳ Баню {len(target_uids)} аккаунтов пачками, это может занять пару минут...")

            async def ban_one(target_uid):
                pid = f"tg_{target_uid}"
                try:
                    await session.delete(f"{base}/leaderboard/{pid}.json{FB_AUTH}")
                    await session.delete(f"{base}/saves/{pid}.json{FB_AUTH}")
                    await session.delete(f"{base}/referrals/used/{target_uid}.json{FB_AUTH}")
                    await session.put(f"{base}/banned/{target_uid}.json{FB_AUTH}", json=True)
                    _BAN_CACHE.pop(str(target_uid), None)
                    return True
                except Exception:
                    return False

            banned_count = 0
            chunk_size = 30
            for i in range(0, len(target_uids), chunk_size):
                chunk = target_uids[i:i+chunk_size]
                results = await _asyncio.gather(*[ban_one(u) for u in chunk])
                banned_count += sum(1 for r in results if r)

            await session.delete(f"{base}/referrals/by/{referrer_uid}.json{FB_AUTH}")

        await message.answer(f"✅ Забанено {banned_count} из {len(target_uids)} аккаунтов. Связь с реферером ID:{referrer_uid} разорвана.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('pay'))
async def pay_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    text = message.text.strip().split()
    if len(text) < 3:
        await message.answer(
            "Использование:\n<code>/pay @username СУММА</code> или <code>/pay 123456789 СУММА</code> (по ID) — сумма в USDT\n\nПример:\n<code>/pay @Metelegram12 4.50</code>",
            parse_mode="HTML"
        )
        return
    arg = text[1].lstrip('@')
    amount = text[2]
    import aiohttp
    try:
        if arg.isdigit():
            user_id = int(arg)
            display = f"ID:{user_id}"
        else:
            username = arg.lower()
            url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/leaderboard.json{FB_AUTH}"
            async with aiohttp.ClientSession() as session:
                async with session.get(url) as resp:
                    data = await resp.json()
            user_id = None
            if data:
                for v in data.values():
                    if str(v.get('username','')).lower() == username:
                        user_id = v.get('userId')
                        break
            if not user_id:
                found_names = [str(v.get('username','')) for v in data.values() if v.get('username')] if data else []
                await message.answer(f"❌ Игрок @{username} не найден. Попробуй по ID.\nИмена в базе: {', '.join(found_names[:10])}")
                return
            display = f"@{username}"
        await send_payout_notice(user_id, amount)
        await message.answer(f"✅ Уведомление отправлено {display} (ID: {user_id}) о выплате ${amount} USDT")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('msg'))
async def msg_command(message: types.Message):
    """
    Отправить игроку произвольный текст от имени бота — по нику или по ID.
    Удобно для случаев, когда игроку нужно что-то передать лично (например, попросить
    написать вам напрямую, чтобы получить выплату, если у него нет username).
    """
    if message.from_user.id != ADMIN_ID:
        return
    text = message.text.split(maxsplit=2)
    if len(text) < 3:
        await message.answer(
            "Использование:\n<code>/msg @username ТЕКСТ</code> или <code>/msg 123456789 ТЕКСТ</code> (по ID)\n\n"
            "Пример:\n<code>/msg 7659448624 Привет! Напиши, пожалуйста, @elbanderass, чтобы получить свои звёзды за джекпот 🎉</code>",
            parse_mode="HTML"
        )
        return
    arg = text[1].lstrip('@')
    custom_text = text[2]
    import aiohttp
    try:
        if arg.isdigit():
            user_id = int(arg)
            display = f"ID:{user_id}"
        else:
            username = arg.lower()
            url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/leaderboard.json{FB_AUTH}"
            async with aiohttp.ClientSession() as session:
                async with session.get(url) as resp:
                    data = await resp.json()
            user_id = None
            if data:
                for v in data.values():
                    if str(v.get('username','')).lower() == username:
                        user_id = v.get('userId')
                        break
            if not user_id:
                await message.answer(f"❌ Игрок @{username} не найден. Попробуй по ID.")
                return
            display = f"@{username}"
        await bot.send_message(user_id, custom_text)
        await message.answer(f"✅ Сообщение отправлено {display} (ID: {user_id})")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('paystars'))
async def paystars_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    text = message.text.strip().split()
    if len(text) < 3:
        await message.answer(
            "Использование:\n<code>/paystars @username СУММА</code> или <code>/paystars 123456789 СУММА</code> (по ID)\n\nПример:\n<code>/paystars @Metelegram12 27</code>",
            parse_mode="HTML"
        )
        return
    arg = text[1].lstrip('@')
    amount = text[2]
    import aiohttp
    try:
        if arg.isdigit():
            user_id = int(arg)
            display = f"ID:{user_id}"
        else:
            username = arg.lower()
            url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/leaderboard.json{FB_AUTH}"
            async with aiohttp.ClientSession() as session:
                async with session.get(url) as resp:
                    data = await resp.json()
            user_id = None
            if data:
                for v in data.values():
                    if str(v.get('username','')).lower() == username:
                        user_id = v.get('userId')
                        break
            if not user_id:
                found_names = [str(v.get('username','')) for v in data.values() if v.get('username')] if data else []
                await message.answer(f"❌ Игрок @{username} не найден. Попробуй по ID.\nИмена в базе: {', '.join(found_names[:10])}")
                return
            display = f"@{username}"
        await send_stars_notice(user_id, amount)
        await message.answer(f"✅ Уведомление отправлено {display} (ID: {user_id}) о выплате {amount}⭐ Stars")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('players'))
async def players_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    await message.answer("⏳ Загружаю список игроков...")
    import aiohttp
    from io import BytesIO
    from datetime import datetime, timezone
    try:
        url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/leaderboard.json{FB_AUTH}"
        async with aiohttp.ClientSession() as session:
            async with session.get(url) as resp:
                data = await resp.json()
        if not data:
            await message.answer("Пока нет игроков.")
            return
        # .values() сам по себе теряет ключ (pid вида "tg_12345") — а именно в нём лежит
        # реальный ID игрока, когда поля userId в самой записи нет (старые/битые записи,
        # из-за которых раньше такие игроки подписывались безликим "Рыбак #N", хотя их ID
        # было видно напрямую в базе). Поэтому сортируем и подписываем по парам (pid, p).
        players = sorted(data.items(), key=lambda kv: kv[1].get('caught', 0), reverse=True)
        locs = {'pond':'🌿','river':'🏞','tropics':'🌴','deep':'🌊','space':'🚀'}
        lines = []
        for i, (pid, p) in enumerate(players, 1):
            num = p.get('num','?')
            coins = p.get('coins', 0)
            caught = p.get('caught', 0)
            loc = locs.get(p.get('loc','pond'),'🌿')
            username = p.get('username','')
            first_name = p.get('firstName','')
            user_id = p.get('userId', 0)
            if not user_id and isinstance(pid, str) and pid.startswith('tg_') and pid[3:].isdigit():
                user_id = pid[3:]
            if username:
                identity = f"@{username}"
            elif first_name:
                identity = first_name
            elif user_id:
                identity = f"ID:{user_id}"
            else:
                identity = f"Рыбак #{num}"
            ts = p.get('ts', 0)
            if ts:
                last_seen = datetime.fromtimestamp(ts/1000, tz=timezone.utc).strftime('%Y-%m-%d %H:%M')
            else:
                last_seen = 'неизвестно'
            total_earned = p.get('totalEarned', 0)
            nft_count = int(p.get('nftCount') or 0)
            nft_part = f" | nft:{nft_count}" if nft_count else ""
            premium_until = p.get('premiumUntil') or 0
            prem_part = " | premium" if premium_until and premium_until > time_module.time() * 1000 else ""
            lines.append(f"{i}. {loc} {identity} | total_earned:{total_earned:,} | coins:{coins:,} | caught:{caught}{nft_part}{prem_part} | last:{last_seen}")
        now = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')
        header = f"FishFarm — Список игроков\nДата: {now}\nВсего: {len(players)}\n{'='*40}\n\n"
        content = header + "\n".join(lines)
        filename = f"fishfarm_players_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M')}.txt"
        file_bytes = content.encode('utf-8')
        await message.answer_document(
            types.BufferedInputFile(file_bytes, filename=filename),
            caption=f"👥 Игроков: {len(players)}"
        )
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


# /audit: служебные аккаунты Саши не проверяем; поправка на реферальный заработок (см. audit_command)
AUDIT_SKIP_IDS = {145841941, 7236477449, 8824257585}  # @diskontisrael, @elbanderass, @mapitom
AUDIT_REF_PER_FRIEND = 1100  # до 08.10: +100 за 1-ю рыбу друга + 1000 за его удочку ур.2
AUDIT_REF_FLAT = 10000       # запас на подарки/бонусы/квесты (напр. /giftall 5000 от 10.10)


@dp.message(Command('audit'))
async def audit_command(message: types.Message):
    """
    Сверяет totalEarned каждого игрока с абсолютным теоретическим потолком
    (лучший случай: Космос, все апгрейды макс., Premium) исходя из времени,
    прошедшего с его регистрации (known_starts). Флагует тех, у кого баланс
    физически не мог быть заработан честной игрой — вероятные жертвы старой
    дыры в правилах Firebase (запись напрямую в базу до фикса).
    """
    if message.from_user.id != ADMIN_ID:
        return
    await message.answer("⏳ Провожу аудит балансов...")
    import aiohttp
    from datetime import datetime, timezone, timedelta
    try:
        base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
        session = aiohttp.ClientSession()
        async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
            players = await resp.json()
        async with session.get(f"{base}/known_starts.json{FB_AUTH}") as resp:
            known_starts = await resp.json()

        if not players:
            await session.close()
            await message.answer("Пока нет игроков.")
            return

        # Реферальный заработок: до 08.10 рефереру платили +100 за 1-ю рыбу друга и +1000 за его
        # удочку ур.2 (без условий), плюс 10% с выводов друга — у «зазывал» со 150+ рефералами это
        # 150–200 тыс. монет почти без улова (@user1zakaria, @dreamdarescom, 13.10). Без поправки
        # /audit поднимал на них ложную тревогу. Рефералов читаем только у тех, кто уже под подозрением.
        earned_by_uid = {str(pv.get('userId')): (pv.get('totalEarned', 0) or 0)
                         for pv in players.values() if isinstance(pv, dict) and pv.get('userId')}
        ref_cache = {}

        async def ref_allowance(uid):
            uid = str(uid)
            if uid not in ref_cache:
                try:
                    async with session.get(f"{base}/referrals/by/{uid}.json{FB_AUTH}") as rresp:
                        refs = await rresp.json()
                except Exception:
                    refs = None
                refs = refs if isinstance(refs, dict) else {}
                refs_earned = sum(earned_by_uid.get(str(r), 0) for r in refs)
                ref_cache[uid] = (len(refs), AUDIT_REF_FLAT + len(refs) * AUDIT_REF_PER_FRIEND + refs_earned * 0.1)
            return ref_cache[uid]

        explained = []

        async def explained_by_refs(identity, user_id, total_earned, ceiling, caught):
            n_refs, allow = await ref_allowance(user_id)
            if n_refs and total_earned <= ceiling + allow:
                explained.append(f"{identity} | заработано:{total_earned:,.0f} | поймано:{caught} | "
                                 f"рефералов: {n_refs} (до ~{allow:,.0f} монет)")
                return True
            return False

        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        flagged = []
        no_reg_date = []

        # Абсолютный потолок в секунду — лучший случай (Космос x50, все апгрейды 5 lvl, Premium)
        best_upg = {'rod': 5, 'net': 5, 'boat': 5, 'sonar': 5}
        best_save = {'ulocs': ['space'], 'upgLevels': {'space': best_upg}}

        for v in players.values():
            user_id = v.get('userId')
            if not user_id:
                continue
            if int(user_id) in AUDIT_SKIP_IDS or int(user_id) == ADMIN_ID:
                continue  # служебные аккаунты Саши
            total_earned = v.get('totalEarned', 0) or 0
            # Купленные за ⭐ монеты не «заработаны» — без этого покупатель крупного пакета
            # выглядел бы как подделка баланса (баланс сильно больше заработанного).
            coins = max(0, (v.get('coins', 0) or 0) - (v.get('purchasedCoins', 0) or 0))
            caught = v.get('caught', 0) or 0
            username = v.get('username', '')
            identity = f"@{username}" if username else f"ID:{user_id}"

            ks = (known_starts or {}).get(str(user_id))
            registered_at = ks.get('registered_at') if isinstance(ks, dict) else None

            if not registered_at:
                loc = v.get('loc') or 'pond'

                if caught == 0:
                    # При caught=0 потолок "по уловам" формально равен нулю (0 * что угодно = 0),
                    # что превращает ЛЮБОЙ стартовый/реферальный/дневной бонус (10-300 монет без
                    # единого улова — это нормально для только что зашедшего игрока) в "превышение
                    # потолка в 100x/300x раз". Это не эксплойт, а особенность формулы — здесь нечего
                    # делить на количество уловов. Проверяем только явное расхождение coins/totalEarned,
                    # как и в ветке с известной датой регистрации.
                    if coins > 5000 and total_earned < coins * 0.1:
                        flagged.append(
                            f"{identity} (ID:{user_id}) — БЕЗ ДАТЫ РЕГИСТРАЦИИ, РАСХОЖДЕНИЕ coins/totalEarned\n"
                            f"  📍 Локация: {loc} · 🐟 Поймано: {caught}\n"
                            f"  🪙 Баланс: {coins:,.0f} · Заработано: {total_earned:,.0f}\n"
                            f"  ⚠️ Баланс в {(coins/max(total_earned,1)):.0f}x больше заработанного — похоже на sync_state-эксплойт"
                        )
                    elif total_earned > 10000:
                        no_reg_date.append(f"{identity} | заработано:{total_earned:,.0f} | монет:{coins:,.0f} | поймано:{caught}")
                    continue

                # Без даты регистрации не проверить по времени — но можно проверить по количеству
                # уловов: даже в лучшем случае (макс. апгрейды на его локации, каждая рыба продана
                # как филе редкого вида по пиковой цене) есть потолок дохода НА ОДИН улов.
                loc_mult = LOCATION_MULT.get(loc, 1)
                max_tap_per_catch = ROD_TAP[-1] * loc_mult
                max_fish_price = LOCATION_MAX_FISH_PRICE.get(loc, 6)
                max_sale_per_catch = max_fish_price * MARKET_PRICE_MAX_MULT * FILET_SELL_MULT_EXACT
                catches_ceiling = caught * (max_tap_per_catch + max_sale_per_catch) * 2  # x2 запас, как и выше
                if total_earned > catches_ceiling and not await explained_by_refs(identity, user_id, total_earned, catches_ceiling, caught):
                    flagged.append(
                        f"{identity} (ID:{user_id}) — БЕЗ ДАТЫ РЕГИСТРАЦИИ\n"
                        f"  📍 Локация: {loc} · 🐟 Поймано: {caught}\n"
                        f"  🪙 Баланс: {coins:,.0f} · Заработано: {total_earned:,.0f}\n"
                        f"  ⚠️ Потолок по уловам: {catches_ceiling:,.0f} — превышен в {(total_earned/max(catches_ceiling,1)):.1f}x раз"
                    )
                elif total_earned > catches_ceiling:
                    pass  # объяснено рефералами — уже в списке explained
                elif coins > 5000 and total_earned < coins * 0.1:
                    flagged.append(
                        f"{identity} (ID:{user_id}) — БЕЗ ДАТЫ РЕГИСТРАЦИИ, РАСХОЖДЕНИЕ coins/totalEarned\n"
                        f"  📍 Локация: {loc} · 🐟 Поймано: {caught}\n"
                        f"  🪙 Баланс: {coins:,.0f} · Заработано: {total_earned:,.0f}\n"
                        f"  ⚠️ Баланс в {(coins/max(total_earned,1)):.0f}x больше заработанного — похоже на sync_state-эксплойт"
                    )
                elif total_earned > 10000:
                    no_reg_date.append(f"{identity} | заработано:{total_earned:,.0f} | монет:{coins:,.0f} | поймано:{caught}")
                continue

            elapsed_ms = max(0, now_ms - registered_at)
            ceiling, _ = compute_earning_ceiling(best_save, True, elapsed_ms)
            # 2х запас сверху — это ЛУЧШИЙ случай для нового игрока, реальный потолок ниже,
            # но лучше перебдеть и не пометить честного игрока как подозрительного
            ceiling = ceiling * 2

            if total_earned > ceiling and not await explained_by_refs(identity, user_id, total_earned, ceiling, caught):
                reg_dt = datetime.fromtimestamp(registered_at / 1000, tz=timezone(timedelta(hours=3)))
                age_min = elapsed_ms / 60000
                flagged.append(
                    f"{identity} (ID:{user_id})\n"
                    f"  📅 Регистрация: {reg_dt.strftime('%d.%m.%Y %H:%M')} МСК ({age_min:,.0f} мин назад)\n"
                    f"  🪙 Баланс: {coins:,.0f} · Заработано: {total_earned:,.0f} · Поймано: {caught}\n"
                    f"  ⚠️ Теоретический потолок: {ceiling:,.0f} — превышен в {(total_earned/max(ceiling,1)):.1f}x раз"
                )
            elif total_earned > ceiling:
                pass  # объяснено рефералами
            elif coins > 5000 and total_earned < coins * 0.1:
                # Баланс сильно больше заработанного — при честной игре coins не может
                # надолго превышать totalEarned (заработанное растёт вместе с балансом
                # и не уменьшается при тратах). Такое расхождение — сигнатура эксплойта
                # sync_state, где coins раздували без соответствующего роста totalEarned
                # (см. кейс @pskenny), а не старой дыры с прямой записью в Firebase.
                reg_dt = datetime.fromtimestamp(registered_at / 1000, tz=timezone(timedelta(hours=3)))
                age_min = elapsed_ms / 60000
                flagged.append(
                    f"{identity} (ID:{user_id}) — РАСХОЖДЕНИЕ coins/totalEarned\n"
                    f"  📅 Регистрация: {reg_dt.strftime('%d.%m.%Y %H:%M')} МСК ({age_min:,.0f} мин назад)\n"
                    f"  🪙 Баланс: {coins:,.0f} · Заработано: {total_earned:,.0f} · Поймано: {caught}\n"
                    f"  ⚠️ Баланс в {(coins/max(total_earned,1)):.0f}x больше заработанного — похоже на sync_state-эксплойт"
                )

        await session.close()
        lines = []
        if flagged:
            lines.append(f"🚨 ПОДОЗРИТЕЛЬНЫЕ АККАУНТЫ ({len(flagged)}):\n")
            lines.extend(flagged)
        else:
            lines.append("✅ Явных превышений потолка не найдено.")

        if no_reg_date:
            lines.append(f"\n\nℹ️ Крупные балансы без даты регистрации ({len(no_reg_date)}) — проверить вручную:\n")
            lines.extend(no_reg_date)

        if explained:
            lines.append(f"\n\n👥 Заработок объясняется рефералами ({len(explained)}) — не читеры, для справки:\n")
            lines.extend(explained)

        content = "\n".join(lines)
        if len(content) > 3500:
            filename = f"fishfarm_audit_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M')}.txt"
            await message.answer_document(
                types.BufferedInputFile(content.encode('utf-8'), filename=filename),
                caption=f"🚨 Подозрительных: {len(flagged)} · Без даты регистрации: {len(no_reg_date)} · "
                        f"Объяснено рефералами: {len(explained)}"
            )
        else:
            await message.answer(content)
    except Exception as e:
        try:
            await session.close()
        except Exception:
            pass
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('selftest'))
async def selftest_command(message: types.Message):
    """
    Автоматическая проверка формул экономики на сервере — без единого клика по игре.
    Не проверяет клиентский код (index.html) на предмет "забыл подключить queueAction()" —
    это архитектурный класс багов, для него нужен ручной аудит кода. Но ловит опечатки/регрессии
    в самих формулах (таблицы цен, стоимость апгрейдов, множители локаций) на сервере.
    """
    if message.from_user.id != ADMIN_ID:
        return
    checks = []

    def check(name, condition, detail=''):
        checks.append((name, bool(condition), detail))

    # Целостность таблиц
    check('BASE_PRICES: 20 видов рыбы', len(BASE_PRICES) == 20, f'сейчас {len(BASE_PRICES)}')
    check('ROD_TAP: 6 уровней (0-5)', len(ROD_TAP) == 6, f'сейчас {len(ROD_TAP)}')
    check('UPGRADE_COSTS: 4 апгрейда × 5 уровней', all(len(v) == 5 for v in UPGRADE_COSTS.values()) and len(UPGRADE_COSTS) == 4)
    check('LOCATION_MULT: 5 локаций', len(LOCATION_MULT) == 5, f'сейчас {len(LOCATION_MULT)}')
    check('AUTO_PER_LEVEL: 3 апгрейда (net/boat/sonar)', len(AUTO_PER_LEVEL) == 3)

    # Формула улова: Пруд, удочка ур.0 → 0.1 монет; Космос, удочка ур.5 → 35 монет
    catch_pond_lvl0 = round(ROD_TAP[0] * LOCATION_MULT['pond'] * 10) / 10
    check('Улов: Пруд + удочка 0 = 0.1', catch_pond_lvl0 == 0.1, f'получено {catch_pond_lvl0}')
    catch_space_lvl5 = round(ROD_TAP[5] * LOCATION_MULT['space'] * 10) / 10
    check('Улов: Космос + удочка 5 = 35', catch_space_lvl5 == 35, f'получено {catch_space_lvl5}')

    # Стоимость апгрейда: удочка ур.0 в Пруду = 200, в Космосе = 10000
    check('Апгрейд: удочка ур.0 в Пруду = 200🪙', UPGRADE_COSTS['rod'][0] * LOCATION_MULT['pond'] == 200)
    check('Апгрейд: удочка ур.0 в Космосе = 10000🪙', UPGRADE_COSTS['rod'][0] * LOCATION_MULT['space'] == 10000)

    # Продажа: сушёная x3, филе x5 от базовой цены
    base = BASE_PRICES['Карась']
    check('Продажа: сушёная = x3 от базовой', round(base * DRIED_SELL_MULT, 4) == round(base * 3, 4))
    check('Продажа: филе = x5 от базовой', round(base * FILET_SELL_MULT_EXACT, 4) == round(base * 5, 4))

    # Ставки массовой продажи (без транспорта)
    check('bulk_sell: fresh < filet < dried по ставке', BULK_SELL_RATE['fresh'] < BULK_SELL_RATE['filet'] < BULK_SELL_RATE['dried'])

    # Рыночные цены — генерируются и укладываются в границы [0.3x, 4x] от базовой
    try:
        prices = await get_market_prices()
        bad_prices = [n for n, p in prices.items() if not (BASE_PRICES[n]*0.3 - 0.01 <= p <= BASE_PRICES[n]*4 + 0.01)]
        check('Рыночные цены в границах 0.3x–4x', not bad_prices, f'вне границ: {bad_prices}' if bad_prices else '')
    except Exception as e:
        check('Рыночные цены генерируются без ошибок', False, str(e))

    passed = sum(1 for _, ok, _ in checks if ok)
    lines = [f"🧪 Самопроверка формул: {passed}/{len(checks)} пройдено\n"]
    for name, ok, detail in checks:
        icon = '✅' if ok else '❌'
        lines.append(f"{icon} {name}" + (f' — {detail}' if detail and not ok else ''))
    lines.append(
        '\n⚠️ Это не проверяет index.html на пропущенные вызовы queueAction() '
        '(как было с водителем/bulkSell) — только формулы на сервере.'
    )
    await message.answer('\n'.join(lines))


@dp.message(Command('broadcast'))
async def broadcast_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    # Команда срабатывает и на caption у сообщения с прикреплённым файлом (это
    # поведение самого aiogram Command-фильтра — он проверяет message.text ИЛИ
    # message.caption), но раньше сам обработчик читал только message.text и падал
    # с AttributeError на любом сообщении с приложением, а приложенный файл вообще
    # никак не использовался. Теперь: если админ прислал документ (PDF и т.п.) с
    # подписью "/broadcast текст" — рассылаем ЭТОТ документ каждому игроку с текстом
    # как подписью, вместо обычного текстового сообщения.
    raw = message.text or message.caption or ''
    text = raw.strip()[len('/broadcast'):].strip()
    document_id = message.document.file_id if message.document else None
    running = await _broadcast_job_get()
    if text and running:
        await message.answer(f"⏳ Сейчас идёт другая рассылка ({running.get('pos', 0)} из {len(running.get('ids') or [])}). "
                             f"Дождись её окончания или останови: /broadcaststop")
        return
    # Жирный текст: форматирование Telegram (выделить → Жирный) приходит как entities, и
    # message.html_text уже превращает его в HTML (с экранированием < > &). Плюс ручной
    # вариант **текст** → <b>текст</b>. Тот же HTML пишем и в новости — игра показывает
    # их через innerHTML, так что жирный будет и там.
    import re as _re
    html = _re.sub(r'^\s*/broadcast(@\w+)?\s*', '', message.html_text or '')
    html = _re.sub(r'\*\*(.+?)\*\*', r'<b>\1</b>', html, flags=_re.S).strip()
    if not text:
        await message.answer(
            "Использование:\n<code>/broadcast Текст сообщения</code>\n\nПример:\n<code>/broadcast 🎉 Новое обновление! Заходи в игру!</code>\n\n"
            "Можно приложить файл (например, PDF) — тогда команда идёт ПОДПИСЬЮ к файлу, "
            "и файл разошлётся вместе с текстом каждому игроку.\n\n"
            "Жирный: выдели текст и нажми «Жирный» (Cmd+B) или оберни в **звёздочки**.",
            parse_mode="HTML"
        )
        return
    # Caption у медиа-сообщений в Telegram ограничен 1024 символами (у обычного
    # текстового сообщения — 4096) — длинный текст просто не пройдёт как подпись к
    # файлу. Обрезаем с пометкой, а не роняем всю рассылку ошибкой на первом же игроке.
    caption, caption_mode = html, "HTML"
    if document_id and len(caption) > 1024:
        # Обрезать HTML на середине тега нельзя — Telegram отклонит разметку. Для длинной
        # подписи берём простой текст без форматирования.
        caption, caption_mode = text[:1000].rstrip() + '… (полный текст — в Новостях в игре)', None
    keyboard = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
    ]])
    # Пробное сообщение админу: если разметка сломана, Telegram откажет здесь — и рассылка
    # не начнётся, вместо того чтобы молча не дойти ни до одного игрока.
    try:
        if document_id:
            await bot.send_document(message.chat.id, document=document_id, caption=caption, parse_mode=caption_mode, reply_markup=keyboard)
        else:
            await bot.send_message(message.chat.id, html, parse_mode="HTML", reply_markup=keyboard)
    except Exception as e:
        await message.answer(f"❌ Рассылка не начата — Telegram не принял оформление: {e}")
        return
    await message.answer("👆 Так увидят игроки.\n⏳ Рассылка начата...")
    await repost_to_news_topic(html, document_id, caption, caption_mode, message)
    import aiohttp
    from datetime import datetime, timezone
    try:
        base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"

        # Сохраняем новость в Firebase
        now = datetime.now(timezone.utc)
        news_key = now.strftime('%Y%m%d_%H%M%S')
        news_entry = {
            'text': html,
            'ts': int(now.timestamp() * 1000),
            'date': now.strftime('%d.%m.%Y %H:%M')
        }
        async with aiohttp.ClientSession() as session:
            await session.put(f"{base}/news/{news_key}.json{FB_AUTH}", json=news_entry)

            # Оставляем только последние 5 новостей
            async with session.get(f"{base}/news.json?orderBy=\"ts\"") as resp:
                all_news = await resp.json()
            if all_news and len(all_news) > 5:
                sorted_keys = sorted(all_news.keys())
                for old_key in sorted_keys[:-5]:
                    await session.delete(f"{base}/news/{old_key}.json{FB_AUTH}")

        url = f"{base}/leaderboard.json{FB_AUTH}"
        async with aiohttp.ClientSession() as session:
            async with session.get(url) as resp:
                data = await resp.json()
        if not data:
            await message.answer("❌ Игроков не найдено.")
            return
        ids = [int(v.get('userId')) for v in data.values() if isinstance(v, dict) and str(v.get('userId') or '').isdigit()]
        job = {'html': html, 'documentId': document_id, 'caption': caption, 'captionMode': caption_mode,
               'ids': ids, 'pos': 0, 'success': 0, 'failed': 0, 'chatId': message.chat.id,
               'startedAt': int(time_module.time() * 1000)}
        async with aiohttp.ClientSession() as session:
            await session.put(BROADCAST_JOB_URL, json=job)
        _spawn_bg(_broadcast_runner(job))
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


# ── Рассылка, которая переживает перезапуск бота (с 15.10.2026) ─────────────────────────
# Railway перезапускает бота при ЛЮБОЙ загрузке в репозиторий — раньше рассылка просто обрывалась.
# Теперь задание лежит в закрытом узле broadcast_job (текст, список получателей, позиция), позиция
# сохраняется каждые BROADCAST_SAVE_EVERY сообщений, а при старте бот продолжает с неё (дубли —
# максимум последние ~20 получателей).
BROADCAST_JOB_URL = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/broadcast_job.json{FB_AUTH}"
BROADCAST_SAVE_EVERY = 20
_BROADCAST_STOP = {'v': False}
_BROADCAST_RUNNING = {'v': False}


async def _broadcast_job_get():
    import aiohttp
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(BROADCAST_JOB_URL) as r:
                job = await r.json()
        return job if isinstance(job, dict) and job.get('ids') else None
    except Exception as e:
        print(f"[_broadcast_job_get] {e}")
        return None


async def _broadcast_runner(job):
    import aiohttp
    if _BROADCAST_RUNNING['v']:
        return
    _BROADCAST_RUNNING['v'] = True
    _BROADCAST_STOP['v'] = False
    ids = job.get('ids') or []
    pos = int(job.get('pos') or 0)
    success, failed = int(job.get('success') or 0), int(job.get('failed') or 0)
    keyboard = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
    ]])
    stopped = False
    try:
        async with aiohttp.ClientSession() as session:
            for i in range(pos, len(ids)):
                if _BROADCAST_STOP['v']:
                    stopped = True
                    break
                try:
                    if job.get('documentId'):
                        await bot.send_document(ids[i], document=job['documentId'], caption=job.get('caption'),
                                                parse_mode=job.get('captionMode'), reply_markup=keyboard)
                    else:
                        await bot.send_message(ids[i], job['html'], parse_mode="HTML", reply_markup=keyboard)
                    success += 1
                except Exception:
                    failed += 1
                if (i + 1) % BROADCAST_SAVE_EVERY == 0:
                    try:
                        await session.patch(BROADCAST_JOB_URL, json={'pos': i + 1, 'success': success, 'failed': failed})
                    except Exception as e:
                        print(f"[_broadcast_runner] save pos: {e}")
                await asyncio.sleep(0.05)
            await session.delete(BROADCAST_JOB_URL)
        await bot.send_message(job.get('chatId') or ADMIN_ID,
                               ("⏹ <b>Рассылка остановлена</b>\n\n" if stopped else "✅ <b>Рассылка завершена</b>\n\n")
                               + f"📨 Отправлено: {success}\n❌ Не доставлено: {failed}\n👥 Всего: {len(ids)}",
                               parse_mode="HTML")
    except Exception as e:
        try:
            await bot.send_message(ADMIN_ID, f"⚠️ Рассылка прервалась с ошибкой: {e}. Позиция сохранена — продолжу после перезапуска.")
        except Exception:
            pass
    finally:
        _BROADCAST_RUNNING['v'] = False


async def broadcast_resume_on_start():
    """При старте бота: если рассылка была прервана перезапуском — продолжаем с сохранённой позиции."""
    job = await _broadcast_job_get()
    if not job:
        return
    pos, total = int(job.get('pos') or 0), len(job.get('ids') or [])
    try:
        await bot.send_message(job.get('chatId') or ADMIN_ID,
                               f"▶️ Рассылка была прервана перезапуском бота — продолжаю с {pos} из {total}.")
    except Exception:
        pass
    _spawn_bg(_broadcast_runner(job))


@dp.message(Command('broadcaststop'))
async def broadcaststop_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    job = await _broadcast_job_get()
    if not job:
        await message.answer("Сейчас рассылка не идёт.")
        return
    _BROADCAST_STOP['v'] = True
    if not _BROADCAST_RUNNING['v']:
        import aiohttp
        async with aiohttp.ClientSession() as session:
            await session.delete(BROADCAST_JOB_URL)
    await message.answer(f"⏹ Останавливаю рассылку ({job.get('pos', 0)} из {len(job.get('ids') or [])}).")


# ── Дубль рассылки в тему «News» чата игроков (с 13.10.2026, просьба Саши) ───────────
# Куда — задаёт сам Саша командой /setnews, написанной В НУЖНОЙ ТЕМЕ чата (бот — админ чата);
# хранится в закрытом узле config/news_target {chatId, threadId}. «/setnews off» — выключить.
_NEWS_TARGET = {'loaded': False, 'v': None}


async def get_news_target():
    if not _NEWS_TARGET['loaded']:
        import aiohttp
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/config/news_target.json{FB_AUTH}") as r:
                    v = await r.json()
            _NEWS_TARGET['v'] = v if isinstance(v, dict) and v.get('chatId') else None
            _NEWS_TARGET['loaded'] = True
        except Exception as e:
            print(f"[get_news_target] {e}")
            return None
    return _NEWS_TARGET['v']


async def repost_to_news_topic(html, document_id, caption, caption_mode, admin_message):
    """Копия рассылки в тему News. Кнопка web_app в группах не работает — даём ссылку на бота.
    admin_message=None — рассылка от самого бота, отчёт об успехе не нужен (ошибку — админу в личку)."""
    target = await get_news_target()
    if not target:
        return
    try:
        me = await bot.get_me()
        kb = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="🎣 Играть / Play", url=f"https://t.me/{me.username}?start=news")
        ]])
        kw = {'message_thread_id': target.get('threadId')} if target.get('threadId') else {}
        if document_id:
            await bot.send_document(target['chatId'], document=document_id, caption=caption, parse_mode=caption_mode, reply_markup=kb, **kw)
        else:
            await bot.send_message(target['chatId'], html, parse_mode="HTML", reply_markup=kb, **kw)
        if admin_message:
            await admin_message.answer("📰 Продублировано в тему News чата игроков.")
    except Exception as e:
        warn = f"⚠️ В тему News не отправилось: {e}\nПроверь, что бот — админ чата, и при необходимости заново напиши /setnews в теме."
        if admin_message:
            await admin_message.answer(warn)
        elif ADMIN_ID:
            try:
                await bot.send_message(ADMIN_ID, warn)
            except Exception:
                pass


# ── Публичная лента выплат в теме «Скрины выплат» чата игроков (26.10.2026, идея «доверие против скама») ──
# Пишет /setpayouts в нужной теме → config/payouts_target. После «💸/⭐ Выплачено» бот публикует туда
# сумму, ИМЯ В ИГРЕ (playerName; нет — «Рыбак #номер», ник Telegram не показываем) и кошелёк со ссылкой на tonviewer.
_PAYOUTS_TARGET = {'loaded': False, 'v': None}


async def get_payouts_target():
    if not _PAYOUTS_TARGET['loaded']:
        import aiohttp
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/config/payouts_target.json{FB_AUTH}") as r:
                    v = await r.json()
            _PAYOUTS_TARGET['v'] = v if isinstance(v, dict) and v.get('chatId') else None
            _PAYOUTS_TARGET['loaded'] = True
        except Exception as e:
            print(f"[get_payouts_target] {e}")
            return None
    return _PAYOUTS_TARGET['v']


async def _last_withdraw_wallet(uid, amount):
    """Кошелёк последней заявки игрока на эту сумму (а если такой нет — просто последней) из withdrawals_log."""
    import aiohttp
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/withdrawals_log.json{FB_AUTH}") as r:
                wl = await r.json() or {}
        mine = sorted((e for e in wl.values() if isinstance(e, dict) and str(e.get('user_id')) == str(uid) and e.get('wallet')),
                      key=lambda e: e.get('ts', 0), reverse=True)
        for e in mine:
            if abs(float(e.get('usdt') or 0) - float(amount or 0)) < 1e-6:
                return e['wallet']
        return mine[0]['wallet'] if mine else None
    except Exception as e:
        print(f"[_last_withdraw_wallet] {uid}: {e}")
        return None


def mask_player_name(name):
    name = str(name or '').lstrip('@')
    if not name:
        return 'игрок'
    return name[:3] + '***' if len(name) > 3 else name[:1] + '***'


async def post_public_payout(uid, amount, kind):
    target = await get_payouts_target()
    if not target:
        return
    import aiohttp
    name = ''
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/leaderboard/tg_{int(uid)}.json{FB_AUTH}") as r:
                v = await r.json() or {}
        # Имя в игре (playerName), а не ник Telegram — ник по просьбе Саши не показываем.
        name = str(v.get('playerName') or '').strip()[:24]
        num = v.get('num')
    except Exception as e:
        num = None
        print(f"[post_public_payout] name {uid}: {e}")
    import html as _html
    who = _html.escape(name) if name else (f"Рыбак #{num}" if num else "игрок")
    if kind == 's':
        text = f"⭐ <b>Выплачено {amount} Stars</b> — {who}\n⭐ <b>Paid {amount} Stars</b> — {who}"
    else:
        text = f"💸 <b>Выплачено ${amount} USDT</b> — {who}\n💸 <b>Paid ${amount} USDT</b> — {who}"
        # Кошелёк — по просьбе Саши, чтобы любой мог проверить перевод в TON-обозревателе.
        wallet = await _last_withdraw_wallet(uid, amount)
        if wallet:
            w = _html.escape(wallet)
            text += f'\n👛 <a href="https://tonviewer.com/{w}">{w[:6]}…{w[-6:]}</a>'

    try:
        kw = {'message_thread_id': target.get('threadId')} if target.get('threadId') else {}
        await bot.send_message(target['chatId'], text, parse_mode="HTML", disable_web_page_preview=True, **kw)
    except Exception as e:
        print(f"[post_public_payout] {e}")
        if ADMIN_ID:
            try:
                await bot.send_message(ADMIN_ID, f"⚠️ В тему выплат не отправилось: {e}\nПроверь, что бот — админ чата, и при необходимости заново напиши /setpayouts в теме.")
            except Exception:
                pass


@dp.message(Command('setpayouts'))
async def setpayouts_command(message: types.Message):
    """Написать В ТЕМЕ «Скрины выплат» чата игроков — туда бот будет публиковать каждую выплату. «/setpayouts off» — выключить.
    Как /setnews: от ADMIN_ID или анонимного админа этого же чата."""
    is_admin = bool(message.from_user and message.from_user.id == ADMIN_ID)
    anon_group_admin = bool(getattr(message, 'sender_chat', None) and message.chat.type != 'private'
                            and message.sender_chat.id == message.chat.id)
    if not (is_admin or anon_group_admin):
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    off = (message.text or '').strip().lower().endswith('off')
    try:
        async with aiohttp.ClientSession() as session:
            if off:
                await session.delete(f"{base}/config/payouts_target.json{FB_AUTH}")
            else:
                if message.chat.type == 'private':
                    await message.answer("Напиши /setpayouts прямо в теме «Скрины выплат» чата игроков (бот должен быть админом чата).")
                    return
                await session.put(f"{base}/config/payouts_target.json{FB_AUTH}", json={
                    'chatId': message.chat.id, 'threadId': message.message_thread_id,
                    'title': message.chat.title or '', 'ts': int(time_module.time() * 1000)})
        _PAYOUTS_TARGET.update(loaded=True, v=None if off else {'chatId': message.chat.id, 'threadId': message.message_thread_id})
        await message.answer("💸 Публикация выплат выключена." if off else
                             "✅ Сюда будут публиковаться выплаты (сумма и скрытый ник) после «Выплачено».")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('setnews'))
async def setnews_command(message: types.Message):
    """Написать В ТЕМЕ News чата игроков — туда будут дублироваться рассылки /broadcast. «/setnews off» — выключить.
    Принимается от ADMIN_ID или от анонимного админа ЭТОГО ЖЕ чата (sender_chat == chat): писать от имени группы
    могут только её админы — у Саши в чате включена «Анонимность» (13.10)."""
    is_admin = bool(message.from_user and message.from_user.id == ADMIN_ID)
    anon_group_admin = bool(getattr(message, 'sender_chat', None) and message.chat.type != 'private'
                            and message.sender_chat.id == message.chat.id)
    if not (is_admin or anon_group_admin):
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    off = (message.text or '').strip().lower().endswith('off')
    try:
        async with aiohttp.ClientSession() as session:
            if off:
                await session.delete(f"{base}/config/news_target.json{FB_AUTH}")
            else:
                if message.chat.type == 'private':
                    await message.answer("Напиши /setnews прямо в теме News чата игроков (бот должен быть админом чата).")
                    return
                await session.put(f"{base}/config/news_target.json{FB_AUTH}", json={
                    'chatId': message.chat.id, 'threadId': message.message_thread_id,
                    'title': message.chat.title or '', 'ts': int(time_module.time() * 1000)})
        _NEWS_TARGET.update(loaded=True, v=None if off else {'chatId': message.chat.id, 'threadId': message.message_thread_id})
        await message.answer("📰 Дубли рассылок выключены." if off else "✅ Рассылки /broadcast теперь будут дублироваться в эту тему.")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('adsgramurl'))
async def adsgramurl_command(message: types.Message):
    """Адрес для поля Reward URL в кабинете AdsGram (с секретом — никому не показывать)."""
    if message.from_user.id != ADMIN_ID:
        return
    url = f"https://fish-farm-production-436a.up.railway.app/adsgram_reward/{adsgram_secret()}?userid=[userId]"
    await message.answer("🔐 Вставь это в AdsGram → блок → <b>Reward URL</b> → Update. Никому не показывай:\n\n"
                         f"<code>{url}</code>", parse_mode="HTML")


@dp.message(Command('adsstrict'))
async def adsstrict_command(message: types.Message):
    """/adsstrict on — награда за рекламу только с подтверждением AdsGram; off — мягкий режим."""
    if message.from_user.id != ADMIN_ID:
        return
    arg = (message.text or '').strip().split()[1:] or ['']
    if arg[0] not in ('on', 'off'):
        await message.answer(f"Сейчас: {'🔒 строгий' if await ads_strict_mode() else '🟡 мягкий'} режим.\n"
                             "<code>/adsstrict on</code> — без подтверждения AdsGram награды нет\n"
                             "<code>/adsstrict off</code> — награда как раньше, только статистика", parse_mode="HTML")
        return
    import aiohttp
    on = arg[0] == 'on'
    async with aiohttp.ClientSession() as session:
        await session.put(f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/config/ads_strict.json{FB_AUTH}", json=on)
    _ADS_STRICT.update(v=on, ts=time_module.time())
    await message.answer("🔒 Строгий режим: энергия и крутки за рекламу — только после подтверждения AdsGram." if on
                         else "🟡 Мягкий режим: награды как раньше, неподтверждённые просмотры только считаются.")


@dp.message(Command('adsstats'))
async def adsstats_command(message: types.Message):
    """Сколько наград за рекламу подтвердил AdsGram (с перезапуска бота) и кто чаще всего без подтверждения."""
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp
    from datetime import datetime, timezone, timedelta
    st = _ADS_STATS
    since = datetime.fromtimestamp((st['since'] or time_module.time() * 1000) / 1000, tz=timezone(timedelta(hours=3))).strftime('%d.%m %H:%M') if st['since'] else '—'
    lines = [f"📺 Реклама с {since} МСК, режим: {'🔒 строгий' if await ads_strict_mode() else '🟡 мягкий'}",
             f"Подтверждений от AdsGram: {st['callbacks']}",
             f"Наград за рекламу запрошено: {st['claims']}",
             f"✅ подтверждено: {st['confirmed']} · ❌ без подтверждения (за 15 мин так и не пришло): {st['unconfirmed']}"]
    _ads_expire_pending(int(time_module.time() * 1000))
    waiting = sum(len(v) for v in _ADS_PENDING.values())
    if waiting:
        lines.append(f"⏳ ждут подтверждения (до 15 мин): {waiting}")
    d = sorted(st['delays'])
    if d:
        def _fmt(ms):
            return f"{ms / 1000:.0f} с" if ms < 120000 else f"{ms / 60000:.1f} мин"
        lines.append(f"⏱ Задержка подтверждения ({len(d)} шт.): обычно {_fmt(d[len(d) // 2])}, "
                     f"у 90% — до {_fmt(d[int(len(d) * 0.9) - 1 if len(d) > 1 else 0])}, максимум {_fmt(d[-1])}"
                     + (f" · пришли с опозданием: {st['late']}" if st['late'] else ""))
    if st['bad_secret']:
        lines.append(f"⚠️ Запросов с неверным ключом: {st['bad_secret']}")
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/ad_unconfirmed.json{FB_AUTH}") as r:
                un = await r.json() or {}
        top = sorted(((uid, v) for uid, v in un.items() if isinstance(v, dict)), key=lambda x: -(x[1].get('n') or 0))[:10]
        if top:
            lines.append("\nЧаще всего без подтверждения (за всё время):")
            for uid, v in top:
                lines.append(f"• ID {uid}: {v.get('n', 0)} (энергия {v.get('energy', 0)}, лотерея {v.get('lottery', 0)})")
    except Exception as e:
        lines.append(f"(список не прочитался: {e})")
    await message.answer("\n".join(lines))


@dp.message(Command('startvote'))
async def startvote_command(message: types.Message):
    """
    Запускает новое голосование игроков. Формат — по одной подписанной строке на каждое
    поле (порядок неважен, регистр меток неважен):

    /startvote
    Вопрос RU: Как будем выводить выигрыш — USDT или GRAM по рынку?
    Вариант1 RU: USDT (фикс. $1.50)
    Вариант2 RU: GRAM по рынку
    Вопрос EN: How should payouts work — USDT or market-rate GRAM?
    Вариант1 EN: USDT (fixed $1.50)
    Вариант2 EN: Market-rate GRAM
    Дней: 7

    «Дней» необязательно, по умолчанию 7. Отказывает, если уже есть активное
    голосование — сначала дай ему автозавершиться (или дождись /voteresults со
    статусом finished), иначе перезапись /vote/current потеряла бы уже собранные голоса.
    """
    if message.from_user.id != ADMIN_ID:
        return
    raw = (message.text or '').strip()
    lines = raw.split('\n')[1:]  # первая строка — сама команда /startvote
    fields = {}
    for line in lines:
        if ':' not in line:
            continue
        key, _, val = line.partition(':')
        fields[key.strip().lower()] = val.strip()

    q_ru = fields.get('вопрос ru') or fields.get('question ru')
    o1_ru = fields.get('вариант1 ru') or fields.get('option1 ru')
    o2_ru = fields.get('вариант2 ru') or fields.get('option2 ru')
    q_en = fields.get('вопрос en') or fields.get('question en')
    o1_en = fields.get('вариант1 en') or fields.get('option1 en')
    o2_en = fields.get('вариант2 en') or fields.get('option2 en')
    days_raw = fields.get('дней') or fields.get('days')

    if not all([q_ru, o1_ru, o2_ru, q_en, o1_en, o2_en]):
        await message.answer(
            "Использование (каждое поле своей строкой):\n\n"
            "<code>/startvote\n"
            "Вопрос RU: текст вопроса\n"
            "Вариант1 RU: текст\n"
            "Вариант2 RU: текст\n"
            "Вопрос EN: text\n"
            "Вариант1 EN: text\n"
            "Вариант2 EN: text\n"
            "Дней: 7</code>\n\n"
            "«Дней» необязательно, по умолчанию 7.",
            parse_mode="HTML"
        )
        return
    try:
        days = float(days_raw) if days_raw else 7.0
    except ValueError:
        await message.answer("❌ «Дней» должно быть числом")
        return

    import aiohttp
    from datetime import datetime, timezone
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            current = await _vote_get_current(session, base)
            if isinstance(current, dict) and current.get('status') == 'active':
                await message.answer(
                    "❌ Уже есть активное голосование — дождись автозавершения "
                    "(см. /voteresults) прежде чем запускать новое."
                )
                return
            now = datetime.now(timezone.utc)
            vote_id = now.strftime('%Y%m%d_%H%M%S')
            now_ms = int(now.timestamp() * 1000)
            entry = {
                'id': vote_id,
                'titleRu': q_ru,
                'titleEn': q_en,
                'optionsRu': {'opt1': o1_ru, 'opt2': o2_ru},
                'optionsEn': {'opt1': o1_en, 'opt2': o2_en},
                'startedAt': now_ms,
                'endsAt': now_ms + int(days * 86400 * 1000),
                'status': 'active',
            }
            await session.put(f"{base}/vote/current.json{FB_AUTH}", json=entry)
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")
        return

    await message.answer(
        f"✅ Голосование запущено (id {vote_id}), длительность {days:g} дн.\n\n"
        f"RU: {q_ru}\n1) {o1_ru}\n2) {o2_ru}\n\n"
        f"EN: {q_en}\n1) {o1_en}\n2) {o2_en}\n\n"
        f"Игроки увидят баннер в игре. /voteresults — текущий счёт."
    )


@dp.message(Command('endvote'))
async def endvote_command(message: types.Message):
    """Завершает текущее голосование досрочно — так же, как vote_loop по endsAt: status → finished,
    баннер у игроков пропадает, итог приходит сюда."""
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    now_ms = int(time_module.time() * 1000)
    try:
        async with aiohttp.ClientSession() as session:
            current = await _vote_get_current(session, base)
            if not isinstance(current, dict) or not current.get('id'):
                await message.answer("Голосований нет.")
                return
            options = current.get('optionsRu', {})
            counts, total = await _vote_tally(session, base, current['id'], options, fresh=True)
            was = current.get('status')
            if was == 'active':
                await session.patch(f"{base}/vote/current.json{FB_AUTH}", json={'status': 'finished', 'finishedAt': now_ms})
        lines = [f"🗳️ <b>{'Голосование завершено' if was == 'active' else 'Голосование уже было завершено'}:</b> "
                 f"{current.get('titleRu', '')}", f"Всего голосов: {total}", ""]
        for key, label in options.items():
            c = counts.get(key, 0)
            lines.append(f"{label}: {c} ({(c / total * 100) if total else 0:.1f}%)")
        await message.answer("\n".join(lines), parse_mode="HTML")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message(Command('voteresults'))
async def voteresults_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            current = await _vote_get_current(session, base)
            if not isinstance(current, dict) or not current.get('id'):
                await message.answer("Голосований ещё не было.")
                return
            vote_id = current['id']
            options = current.get('optionsRu', {})
            counts, total = await _vote_tally(session, base, vote_id, options, fresh=True)
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")
        return

    lines = [
        f"🗳️ <b>{current.get('titleRu', '')}</b>",
        f"Статус: {current.get('status')}",
        f"Всего голосов: {total}", ""
    ]
    for key, label in options.items():
        c = counts.get(key, 0)
        pct = (c / total * 100) if total else 0
        lines.append(f"{label}: {c} ({pct:.1f}%)")
    ends_at = current.get('endsAt')
    if ends_at:
        left_ms = ends_at - int(time_module.time() * 1000)
        if current.get('status') == 'active':
            if left_ms > 0:
                lines.append(f"\nОсталось: {left_ms // 3600000} ч")
            else:
                lines.append("\n⏳ Срок истёк, ждёт автозавершения (проверка раз в минуту).")
    await message.answer("\n".join(lines), parse_mode="HTML")


@dp.message(Command('pushcomeback'))
async def pushcomeback_command(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    text = message.text.strip()[len('/pushcomeback'):].strip()
    if not text:
        await message.answer(
            "Использование:\n<code>/pushcomeback Текст сообщения</code>\n\n"
            "Отправит только игрокам, которые заходили 1-3 дня назад "
            "(лучший момент вернуть в игру, пока не забыли).\n\n"
            "Пример:\n<code>/pushcomeback 🐡 Редкая рыба уже в пруду! Успей поймать!</code>",
            parse_mode="HTML"
        )
        return
    await message.answer("⏳ Ищу игроков, заходивших 1-3 дня назад...")
    import aiohttp, time
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                data = await resp.json()
        if not data:
            await message.answer("❌ Игроков не найдено.")
            return

        now_ms = int(time.time() * 1000)
        day_ms = 24 * 3600 * 1000
        targets = []
        for v in data.values():
            user_id = v.get('userId')
            ts = v.get('ts', 0)
            if not user_id or not ts:
                continue
            age = now_ms - ts
            if day_ms <= age <= 3 * day_ms:
                targets.append(user_id)

        if not targets:
            await message.answer("Сейчас нет игроков в сегменте \"1-3 дня назад\".")
            return

        keyboard = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
        ]])
        sent = 0
        for user_id in targets:
            try:
                await bot.send_message(user_id, text, reply_markup=keyboard)
                sent += 1
            except Exception:
                pass
            await asyncio.sleep(0.05)
        await message.answer(f"✅ Таргетированный пуш отправлен {sent} из {len(targets)} игроков (заходили 1-3 дня назад).")
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


async def _alert_payment_fulfillment_failed(user_id, label, detail=''):
    """
    Оплата Stars прошла на стороне Telegram (звёзды уже списаны) — а мы не смогли выдать
    то, за что заплатили: сбой сети, ошибка записи в Firebase и т.п. Раньше КАЖДАЯ ветка
    successful_payment глушила такую ошибку голым `except Exception: pass` — платёж
    проходил, а игрок оставался ни с чем, без единого следа в логах, откуда админ мог бы
    вообще узнать, что кому-то не дозачислили оплаченное (реальный случай: игрок оплатил
    заполнение энергии, деньги списались, энергия не пополнилась — и без этого уведомления
    узнать о сбое можно было только если сам игрок пожалуется). Теперь при сбое любой из
    веток сразу шлём админу ID игрока и что именно не выдалось, чтобы доначислить вручную.
    Best-effort — сбой самого уведомления не должен маскировать/поднимать исключение выше.
    """
    if not ADMIN_ID:
        return
    try:
        text = f"🚨 Оплата Stars прошла, но начисление НЕ удалось!\n👤 ID: {user_id}\n📦 {label}"
        if detail:
            text += f"\n⚠️ {detail}"
        text += "\n\nНужно начислить/выдать вручную."
        await bot.send_message(ADMIN_ID, text)
    except Exception:
        pass


@dp.pre_checkout_query()
async def pre_checkout(query: PreCheckoutQuery):
    await query.answer(ok=True)


@dp.message(F.successful_payment)
async def successful_payment(message: types.Message):
    payload = message.successful_payment.invoice_payload
    amount = message.successful_payment.total_amount

    # label нужен и для алерта админу, и для лога оплат (см. ниже) — считаем один раз,
    # с тем же безопасным фолбэком на сырой payload, что был раньше внутри try/except.
    label = payload
    try:
        label = BOOST_LABELS.get(payload.split(':')[1], payload) if payload.startswith('bo:') else \
                ('Обмен на USDT' if payload.startswith('ex:') else
                 'Лотерея ×12' if payload.startswith('lb:') else
                 'Покупка монет' if payload.startswith('cn:') else
                 'Premium подписка' if payload.startswith('sub:') or payload.startswith('sub45:') else
                 'Слот клана' if payload.startswith('cs:') else
                 'Создание турнира клана' if payload.startswith('ctc:') else
                 'Взнос в турнир клана' if payload.startswith('ctp:') else
                 'Принять турнир клана' if payload.startswith('cta:') else
                 'Биржа рефералов' if payload.startswith('rb:') else
                 'Открытие вклада' if payload.startswith('dep:') else
                 'Большая рыбалка — взнос' if payload.startswith('bf:') else payload)
    except Exception:
        pass

    # Уведомление о любой оплате звёздами — независимо от того, за что платили
    if ADMIN_ID:
        try:
            payer_username = message.from_user.username
            payer_name = f"@{payer_username}" if payer_username else (message.from_user.first_name or f"ID:{message.from_user.id}")
            await bot.send_message(
                ADMIN_ID,
                f"⭐ Новая оплата!\n👤 {payer_name}\n💰 {amount}⭐\n📦 {label}"
            )
        except Exception:
            pass

    # Лог всех оплат звёздами — append-only запись на каждый платёж (без ETag/инкремента,
    # так что параллельные оплаты друг друга не перезаписывают), используется в
    # /playerinfo для показа "⭐ Оплачено звёзд всего" (см. playerinfo_command).
    try:
        import aiohttp as _aiohttp
        _base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
        async with _aiohttp.ClientSession() as _session:
            await _session.post(f"{_base}/stars_payments/tg_{message.from_user.id}.json{FB_AUTH}", json={
                "amount": amount, "label": label, "ts": int(time_module.time() * 1000)
            })
    except Exception:
        pass

    # Финансовый учёт (/finance) — ЛЮБОЙ успешный платёж звёздами это реальный доход,
    # независимо от того, за что платили (бустер, Premium, комиссия за вывод USDT и т.д.) —
    # см. log_finance выше и STAR_TO_USD.
    payer_username_fin = message.from_user.username
    payer_name_fin = f"@{payer_username_fin}" if payer_username_fin else (message.from_user.first_name or f"ID:{message.from_user.id}")
    await log_finance('income', 'stars_payment', amount * STAR_TO_USD, note=f"{label} — {payer_name_fin}", stars=amount)

    # Значок "Меценат" — любая оплата звёздами идёт в счёт, независимо от того, за что
    # платили (см. BADGE_DEFS в bot.py). Не должно ронять сам платёж при сбое.
    try:
        _patron_pid = f"tg_{message.from_user.id}"
        _patron_counts = await bump_badge_stats(_patron_pid, {'starsSpent': amount})
        await check_counter_badges(_patron_pid, _patron_counts, int(time_module.time() * 1000))
    except Exception as e:
        print(f"[badges] patron {message.from_user.id}: {e}")

    # Опыт клану плательщика — 1 XP за 1⭐ (кроме комиссии за вывод и взносов в битвы,
    # см. clan_award_stars_xp). Фоном: выдача покупки не должна ждать Firebase клана.
    _spawn_bg(clan_award_stars_xp(message.from_user.id, amount, payload))

    if payload.startswith('cn:'):
        # Покупка монет: количество считаем сейчас, по лучшей открытой локации, и кладём в
        # pending_purchases/{pid} — игра заберёт через claim_bonuses в /actions (тот же
        # надёжный путь, что у /addcoins: монеты не теряются при закрытой игре и не
        # задваиваются). Ключ — id платежа Telegram, повтор того же платежа не удвоит.
        parts = payload.split(':')
        user_id = parts[1] if len(parts) > 1 else str(message.from_user.id)
        pack_id = parts[2] if len(parts) > 2 else ''
        pack = COIN_PACKS.get(pack_id)
        if not pack:
            await _alert_payment_fulfillment_failed(user_id, "Покупка монет", detail=f"неизвестный пакет {pack_id}")
            return
        stars, base_coins = pack
        try:
            import aiohttp
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            coins_amount = base_coins * await get_location_mult(user_id)
            charge_id = message.successful_payment.telegram_payment_charge_id or f"t{int(time_module.time() * 1000)}"
            charge_key = ''.join(ch if ch.isalnum() or ch in '-_' else '_' for ch in charge_id)
            # 21.10.2026: Firebase изредка отвечает 500 — раньше покупка сразу падала в «начисли вручную»
            # (@Kellogs030, 100⭐). Ключ — id платежа, повторная запись того же значения ничего не удвоит.
            body = {'coins': coins_amount, 'stars': stars, 'pack': pack_id, 'ts': int(time_module.time() * 1000)}
            last_status = None
            async with aiohttp.ClientSession() as session:
                for attempt in range(5):
                    try:
                        async with session.put(f"{base}/pending_purchases/tg_{user_id}/{charge_key}.json{FB_AUTH}",
                                               json=body) as resp:
                            last_status = resp.status
                    except Exception as e:
                        last_status = str(e)
                    if last_status in (200, 204):
                        break
                    await asyncio.sleep(1 + attempt)
                else:
                    raise RuntimeError(f"pending_purchases PUT failed: {last_status} (5 попыток). "
                                       f"Начисли: /givepurchase {user_id} {pack_id}")
            await message.answer(t(message.from_user,
                f"✅ Оплата прошла! 💰 {coins_amount:,} монет уже зачисляются — открой игру.".replace(',', ' '),
                f"✅ Payment received! 💰 {coins_amount:,} coins are on the way — open the game."))
        except Exception as e:
            await _alert_payment_fulfillment_failed(user_id, "Покупка монет", detail=f"{stars}⭐ → {base_coins}×множитель: {e}")
        return

    if payload.startswith('lb:'):
        # Оптовая покупка круток лотереи (14.12.2026) — та же схема, что одиночная
        # платная крутка ниже ('bo:lottery:'), только count=LOTTERY_BULK_SPINS прогоняется
        # одной записью в saves/{pid} (apply_lottery_bulk_prizes).
        parts   = payload.split(':')
        user_id = parts[1] if len(parts) > 1 else str(message.from_user.id)
        pid = f"tg_{user_id}"
        try:
            import aiohttp
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/saves/{pid}.json{FB_AUTH}") as resp:
                    sv = await resp.json()
                sv = sv or {}
                ulocs = sv.get('ulocs') or ['pond']
                mult = 1
                for loc_id in ulocs:
                    m = LOCATION_MULT.get(loc_id, 1)
                    if m > mult:
                        mult = m
                async with session.get(f"{base}/jackpot/amount.json{FB_AUTH}") as resp2:
                    jackpot = await resp2.json()
                jackpot = jackpot if (jackpot and 50 <= jackpot <= 1000) else 50
            username = message.from_user.username or message.from_user.first_name or 'Игрок'
            await apply_lottery_bulk_prizes(pid, mult, jackpot, username, 'star')
        except Exception as e:
            await _alert_payment_fulfillment_failed(user_id, 'Лотерея ×12', str(e))
        return

    if payload.startswith('bo:'):
        parts    = payload.split(':')
        boost_id = parts[1] if len(parts) > 1 else ''
        user_id  = parts[2] if len(parts) > 2 else str(message.from_user.id)
        label    = BOOST_LABELS.get(boost_id, 'Бустер')
        import aiohttp
        pid = f"tg_{user_id}"
        if boost_id == 'lottery':
            # Платная крутка за Stars — сервер сам решает приз здесь же, а не через
            # общий pending_boosts-таймер (который раньше запускал рулетку на клиенте).
            try:
                base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
                async with aiohttp.ClientSession() as session:
                    async with session.get(f"{base}/saves/{pid}.json{FB_AUTH}") as resp:
                        sv = await resp.json()
                    sv = sv or {}
                    ulocs = sv.get('ulocs') or ['pond']
                    mult = 1
                    for loc_id in ulocs:
                        m = LOCATION_MULT.get(loc_id, 1)
                        if m > mult:
                            mult = m
                    async with session.get(f"{base}/jackpot/amount.json{FB_AUTH}") as resp2:
                        jackpot = await resp2.json()
                    jackpot = jackpot if (jackpot and 50 <= jackpot <= 1000) else 50
                username = message.from_user.username or message.from_user.first_name or 'Игрок'
                async with aiohttp.ClientSession() as session:
                    prize = await roll_lottery_prize(session, base, mult, jackpot)
                # pending_boosts/lottery_result теперь пишется ВНУТРИ apply_lottery_prize,
                # сразу после начисления в saves — не здесь и не после (см. комментарий там).
                await apply_lottery_prize(pid, prize, mult, True, username, 'star')
            except Exception as e:
                await _alert_payment_fulfillment_failed(user_id, label, str(e))
        elif boost_id == 'energyFull':
            # Заполнение энергии за Stars — раньше клиент только показывал полную шкалу
            # у себя локально, а сервер (который теперь решает энергию для /actions)
            # об этом не узнавал: через пару тапов после покупки сервер видел старое
            # низкое значение и начинал отклонять уловы. Пишем реальную энергию сюда же.
            # Подтверждённый случай: игрок оплатил, звёзды списались, энергия не
            # пополнилась — а из-за голого except:pass ниже об этом никто не узнал, пока
            # игрок сам не пожаловался. Теперь: 3 попытки записи с паузой (транзиентный
            # сетевой сбой не должен стоить игроку оплаченной покупки) и явный алерт
            # админу, если так и не удалось — чтобы можно было доначислить вручную.
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            max_energy = 150 if await is_premium(user_id) else 100
            _energy_overflow = 0.0
            try:
                async with aiohttp.ClientSession() as ctx_session:
                    async with ctx_session.get(f"{base}/saves/{pid}.json{FB_AUTH}") as ctx_resp:
                        ctx_sv = await ctx_resp.json() or {}
                    try:
                        _energy_overflow = float(ctx_sv.get('energy') or 0)
                    except (TypeError, ValueError):
                        _energy_overflow = 0.0
                    max_energy += (await clan_bonus_ctx(ctx_session, base, pid, ctx_sv))['bonuses']['maxEnergy']
            except Exception:
                pass  # без бонуса клана — просто обычный максимум
            import time
            done = False
            last_err = None
            for attempt in range(3):
                try:
                    async with aiohttp.ClientSession() as session:
                        presp = await session.patch(f"{base}/saves/{pid}.json{FB_AUTH}", json={
                            "energy": max(max_energy, _energy_overflow),  # избыток от приза лотереи не срезаем
                            "lastEnergyUpdate": int(time.time() * 1000)
                        })
                        if presp.status not in (200, 204):
                            raise RuntimeError(f"saves PATCH failed: {presp.status} {await presp.text()}")
                        url = f"{base}/pending_boosts/{pid}/{boost_id}.json{FB_AUTH}"
                        await session.put(url, json=int(time.time() * 1000))
                    done = True
                    break
                except Exception as e:
                    last_err = e
                    if attempt < 2:
                        await asyncio.sleep(0.5 * (attempt + 1))
            if not done:
                await _alert_payment_fulfillment_failed(user_id, label, f"energy PATCH не прошёл после 3 попыток: {last_err}")
        elif boost_id == 'truckRental':
            # Аренда грузовика за ⭐ — срок теперь хранит сервер (saves/{pid}/truckRentalUntil,
            # +12 ч, продлевает активную аренду), иначе вместимость при заказе соли/ножей
            # проверялась бы по клиентскому boosts.truckRental, который игрок пишет сам.
            # pending_boosts — как раньше, чтобы игра у себя тоже включила аренду.
            try:
                base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
                saves_url = f"{base}/saves/{pid}.json{FB_AUTH}"
                now_ms_tr = int(time_module.time() * 1000)
                async with aiohttp.ClientSession() as session:
                    for _ in range(6):
                        async with session.get(saves_url, headers={"X-Firebase-ETag": "true"}) as resp:
                            etag = resp.headers.get("ETag")
                            sv_tr = await resp.json() or {}
                        merged_tr = dict(sv_tr)
                        merged_tr['truckRentalUntil'] = max(now_ms_tr, truck_rental_until(sv_tr, now_ms_tr)) + TRUCK_RENTAL_MS
                        headers = {"If-Match": etag} if etag else {}
                        async with session.put(saves_url, json=merged_tr, headers=headers) as put_resp:
                            if put_resp.status == 412:
                                continue
                            if put_resp.status not in (200, 204):
                                raise RuntimeError(f"saves PUT failed: {put_resp.status}")
                            break
                    else:
                        raise RuntimeError("too many conflicts")
                    await session.put(f"{base}/pending_boosts/{pid}/{boost_id}.json{FB_AUTH}", json=now_ms_tr)
            except Exception as e:
                await _alert_payment_fulfillment_failed(user_id, label, str(e))
        elif boost_id.startswith('weather_') and await weather_locked_until():
            # Пока счёт был открыт, кто-то закрепил погоду зонтом — сменить нельзя, возвращаем звёзды.
            await refund_stars(message, user_id, message.successful_payment.total_amount,
                               "Погоду только что закрепили зонтом — сменить её пока нельзя.",
                               "The weather was just locked with an umbrella — it can't be changed yet.")
        elif boost_id == 'umbrella':
            # ☂️ Зонт: закрепляет ТЕКУЩУЮ погоду на 10 минут (lockedUntil в weather), продлевает её endsAt.
            try:
                base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
                now_u = int(time_module.time() * 1000)
                done_u = None
                async with aiohttp.ClientSession() as session:
                    for _ in range(6):
                        async with session.get(f"{base}/weather.json{FB_AUTH}", headers={"X-Firebase-ETag": "true"}) as wr:
                            etag = wr.headers.get("ETag")
                            w = await wr.json()
                        w = w if isinstance(w, dict) else {}
                        if int(w.get('lockedUntil') or 0) > now_u:
                            done_u = 'locked'
                            break
                        if int(w.get('endsAt') or 0) <= now_u:
                            w = {'id': pick_random_weather(), 'endsAt': now_u + WEATHER_DURATION_MS}
                        w['lockedUntil'] = now_u + UMBRELLA_LOCK_MS
                        w['endsAt'] = max(int(w.get('endsAt') or 0), w['lockedUntil'])
                        w['lockedBy'] = message.from_user.username or message.from_user.first_name or ''
                        async with session.put(f"{base}/weather.json{FB_AUTH}", json=w,
                                               headers={"If-Match": etag} if etag else {}) as pr:
                            if pr.status == 412:
                                continue
                            if pr.status not in (200, 204):
                                raise RuntimeError(f"weather PUT failed: {pr.status}")
                        done_u = 'ok'
                        break
                    if done_u == 'ok':
                        await session.put(f"{base}/pending_boosts/{pid}/{boost_id}.json{FB_AUTH}", json=now_u)
                if done_u == 'locked':
                    await refund_stars(message, user_id, message.successful_payment.total_amount,
                                       "Погоду уже закрепил другой игрок.", "Another player has already locked the weather.")
                elif done_u != 'ok':
                    raise RuntimeError("too many conflicts")
            except Exception as e:
                await _alert_payment_fulfillment_failed(user_id, label, str(e))
        elif boost_id == 'clanBoost':
            # 🎁 Угостить клан: +20% к улову всему клану на 1 час (clans/{id}/boost, отдаётся в /clan_status).
            try:
                base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
                now_c = int(time_module.time() * 1000)
                async with aiohttp.ClientSession() as session:
                    async with session.get(f"{base}/saves/{pid}/clanId.json{FB_AUTH}") as cr:
                        cb_clan_id = await cr.json()
                    if not cb_clan_id:
                        cb_clan = None
                    else:
                        async with session.get(f"{base}/clans/{cb_clan_id}.json{FB_AUTH}") as cr2:
                            cb_clan = await cr2.json()
                    if not isinstance(cb_clan, dict):
                        await refund_stars(message, user_id, message.successful_payment.total_amount,
                                           "Ты не состоишь в клане.", "You are not in a clan.")
                    else:
                        prev_until = int(((cb_clan.get('boost') or {}).get('until')) or 0)
                        buyer = message.from_user.username and '@' + message.from_user.username or message.from_user.first_name or 'Игрок'
                        until = max(now_c, prev_until) + CLAN_BOOST_MS
                        async with session.patch(f"{base}/clans/{cb_clan_id}/boost.json{FB_AUTH}",
                                                 json={'until': until, 'by': buyer, 'ts': now_c}) as pr:
                            if pr.status not in (200, 204):
                                raise RuntimeError(f"clan boost PATCH failed: {pr.status}")
                        await session.put(f"{base}/pending_boosts/{pid}/{boost_id}.json{FB_AUTH}", json=now_c)
                        for mpid, m in (cb_clan.get('members') or {}).items():
                            muid = m.get('userId') if isinstance(m, dict) else None
                            if not muid or str(muid) == str(user_id):
                                continue
                            try:
                                lang = await _player_lang(session, base, mpid)
                                await bot.send_message(int(muid),
                                    f"🎁 {buyer} угостил клан: +20% к улову всем на 1 час! Беги рыбачить 🎣" if lang == 'ru' else
                                    f"🎁 {buyer} treated the clan: +20% catch for everyone for 1 hour! Go fishing 🎣")
                            except Exception:
                                pass
                            await asyncio.sleep(0.05)
            except Exception as e:
                await _alert_payment_fulfillment_failed(user_id, label, str(e))
        elif boost_id.startswith('weather_'):
            # Платная смена погоды — раньше плательщик сам писал weather.set() у себя
            # в клиенте с СВОИМ Date.now(). Теперь пишет сервер, серверным временем —
            # тот же принцип, что и у lastSeen/unsoldCaught: погода общая на всех,
            # поэтому источником истины должен быть только сервер, а не чьи-то часы.
            try:
                base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
                weather_id = boost_id.replace('weather_', '')
                ends_at = int(time_module.time() * 1000) + WEATHER_DURATION_MS
                async with aiohttp.ClientSession() as session:
                    await session.put(f"{base}/weather.json{FB_AUTH}", json={'id': weather_id, 'endsAt': ends_at})
                    url = f"{base}/pending_boosts/{pid}/{boost_id}.json{FB_AUTH}"
                    await session.put(url, json=ends_at)
            except Exception as e:
                await _alert_payment_fulfillment_failed(user_id, label, str(e))
        else:
            try:
                url = f"https://fishfarm-3a4f8-default-rtdb.firebaseio.com/pending_boosts/{pid}/{boost_id}.json{FB_AUTH}"
                import time
                async with aiohttp.ClientSession() as session:
                    await session.put(url, json=int(time.time() * 1000))
            except Exception as e:
                await _alert_payment_fulfillment_failed(user_id, label, str(e))

    elif payload.startswith('rb:'):
        # Биржа рефералов — покупатель оплатил, привязываем реферальную связь.
        # Перепроверяем ещё раз (на случай, если кто-то параллельно перехватил того же
        # игрока между созданием счёта и оплатой) — атомарности тут по сути нет, поэтому
        # смотрим ещё раз перед записью, чтобы не перезаписать чужую уже установленную связь.
        import aiohttp
        parts = payload.split(':')
        buyer_id = parts[1] if len(parts) > 1 else str(message.from_user.id)
        target_id = parts[2] if len(parts) > 2 else None
        if target_id:
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(f"{base}/referrals/used/{target_id}.json{FB_AUTH}") as resp:
                        existing = await resp.json()
                    # 08.11: реферал забаненного реферера свободен — его можно купить (связь переписываем)
                    freed_from = existing if (existing and str(existing) != str(buyer_id) and await user_is_banned(existing)) else None
                    if existing and not freed_from:
                        # Раньше: «свяжись с администратором для возврата» — теперь возврат сам.
                        await refund_stars(message, buyer_id, message.successful_payment.total_amount,
                                           "Этого игрока уже купил кто-то другой.", "This player was already claimed by someone else.")
                    else:
                        if freed_from:
                            await session.delete(f"{base}/referrals/by/{freed_from}/{target_id}.json{FB_AUTH}")
                        await session.put(f"{base}/referrals/used/{target_id}.json{FB_AUTH}", json=buyer_id)
                        await session.put(f"{base}/referrals/by/{buyer_id}/{target_id}.json{FB_AUTH}", json=True)
                        await message.answer(t(message.from_user,
                            "✅ Реферал куплен! Он привязан к тебе — бонусы с его выводов теперь твои.",
                            "✅ Referral purchased! They're now linked to you — bonuses from their withdrawals are yours."))
                        try:
                            await bot.send_message(
                                int(target_id),
                                "👥 У тебя появился реферер! Кто-то из игроков FishFarm пригласил тебя (задним числом) — "
                                "теперь при выводе монет часть уйдёт ему как бонус за приглашение, это никак не влияет на твои собственные выплаты."
                            )
                        except Exception:
                            pass
            except Exception as e:
                if ADMIN_ID:
                    try:
                        await bot.send_message(ADMIN_ID, f"⚠️ Ошибка при покупке реферала (buyer:{buyer_id}, target:{target_id}): {e}")
                    except Exception:
                        pass
                await message.answer(t(message.from_user,
                    "❌ Что-то пошло не так при покупке — напиши администратору, разберёмся.",
                    "❌ Something went wrong with the purchase — message the admin, we'll sort it out."))

    elif payload.startswith('cs:'):
        # Платное расширение клана — captain оплатил слот, увеличиваем maxMembers на 1.
        # Перепроверяем состояние клана прямо перед записью (ETag) на случай гонки
        # с другим одновременным изменением клана (кик/выход и т.п.).
        import aiohttp
        parts = payload.split(':')
        captain_id = parts[1] if len(parts) > 1 else str(message.from_user.id)
        clan_id = parts[2] if len(parts) > 2 else None
        try:
            next_slot = int(parts[3]) if len(parts) > 3 else None
        except ValueError:
            next_slot = None
        if clan_id and next_slot:
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            try:
                ok = False
                async with aiohttp.ClientSession() as session:
                    for attempt in range(6):
                        async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}", headers={"X-Firebase-ETag": "true"}) as resp:
                            etag = resp.headers.get("ETag")
                            clan_data = await resp.json()
                        if not isinstance(clan_data, dict) or clan_data.get('captainId') != int(captain_id):
                            break
                        cur_max = clan_data.get('maxMembers', 2)
                        if cur_max != next_slot - 1:
                            # Слот уже открыт (например, повторная доставка вебхука) — не открываем второй раз.
                            ok = (cur_max >= next_slot)
                            break
                        # If-Match работает только с PUT, не с PATCH (PATCH+If-Match всегда 400) —
                        # мёржим maxMembers в уже прочитанный clan_data и пишем целиком.
                        headers = {"If-Match": etag} if etag else {}
                        merged_clan = dict(clan_data)
                        merged_clan['maxMembers'] = next_slot
                        async with session.put(f"{base}/clans/{clan_id}.json{FB_AUTH}", json=merged_clan, headers=headers) as put_resp:
                            if put_resp.status == 412:
                                continue
                            ok = put_resp.status in (200, 204)
                            break
                if ok:
                    await message.answer(t(message.from_user,
                        f"✅ Слот №{next_slot} открыт! Теперь можно пригласить нового участника из вкладки «Клан».",
                        f"✅ Slot #{next_slot} unlocked! You can now invite a new member from the Clan tab."))
                else:
                    if ADMIN_ID:
                        try:
                            await bot.send_message(ADMIN_ID, f"⚠️ Оплата слота клана не применилась (captain:{captain_id}, clan:{clan_id}, slot:{next_slot}) — нужна ручная проверка/возврат.")
                        except Exception:
                            pass
                    await message.answer(t(message.from_user,
                        "❌ Не удалось открыть слот (клан мог измениться). Напиши администратору — сверим и вернём звёзды при необходимости.",
                        "❌ Couldn't open the slot (the clan may have changed). Message the admin — we'll check and refund if needed."))
            except Exception as e:
                if ADMIN_ID:
                    try:
                        await bot.send_message(ADMIN_ID, f"⚠️ Ошибка при открытии слота клана (captain:{captain_id}, clan:{clan_id}, slot:{next_slot}): {e}")
                    except Exception:
                        pass
                await message.answer(t(message.from_user,
                    "❌ Что-то пошло не так при открытии слота — напиши администратору, разберёмся.",
                    "❌ Something went wrong opening the slot — message the admin, we'll sort it out."))

    elif payload.startswith('ctc:'):
        # Капитан оплатил создание турнира — запись в clan_tournaments появляется только
        # сейчас (не раньше), чтобы брошенные/неоплаченные счета не плодили турниры-сироты.
        parts = payload.split(':')
        captain_id = parts[1] if len(parts) > 1 else str(message.from_user.id)
        clan_id = parts[2] if len(parts) > 2 else None
        try:
            amount = int(parts[3]) if len(parts) > 3 else 0
        except ValueError:
            amount = 0
        if clan_id and amount >= 50:
            import aiohttp, time
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            pid = f"tg_{captain_id}"
            try:
                async with aiohttp.ClientSession() as session:
                    # Перепроверяем, что платящий всё ещё капитан этого клана — мог успеть
                    # распустить клан или потерять капитанство между счётом и оплатой.
                    async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as cresp:
                        clan_data = await cresp.json()
                    if not isinstance(clan_data, dict) or clan_data.get('captainId') != int(captain_id):
                        if ADMIN_ID:
                            try:
                                await bot.send_message(ADMIN_ID, f"⚠️ Оплата создания турнира не применилась — клан {clan_id} изменился (captain:{captain_id}). Нужен ручной возврат {amount}⭐.")
                            except Exception:
                                pass
                        await message.answer(t(message.from_user,
                            "❌ Не удалось создать турнир — клан изменился. Напиши администратору, вернём звёзды.",
                            "❌ Couldn't create the tournament — the clan changed. Message the admin, we'll refund you."))
                        return
                    now_ms = int(time.time() * 1000)
                    player_name = await _tournament_player_name(session, base, pid, message.from_user)
                    tournament_payload = {
                        'initiatorClanId': clan_id,
                        'initiatorClanName': clan_data.get('name', ''),
                        'captainId': int(captain_id),
                        'amountPerPerson': amount,
                        'participantsA': {
                            pid: {'userId': int(captain_id), 'name': player_name, 'username': message.from_user.username or '', 'paidAt': now_ms, 'amount': amount}
                        },
                        'status': 'funding',
                        'createdAt': now_ms,
                        'fundingDeadline': now_ms + 6 * 3600 * 1000,
                    }
                    async with session.post(f"{base}/clan_tournaments.json{FB_AUTH}", json=tournament_payload) as presp:
                        push_result = await presp.json()
                    tournament_id = push_result.get('name') if isinstance(push_result, dict) else None
                    if tournament_id:
                        await message.answer(t(message.from_user,
                            f"✅ Турнир создан! Взнос {amount}⭐ засчитан. У клана есть 6 часов, чтобы собрать взносы остальных — или можешь зафиксировать турнир раньше прямо из вкладки «Клан».",
                            f"✅ Tournament created! Your {amount}⭐ stake is in. Your clan has 6 hours to gather the rest — or lock it in early from the Clan tab."))
                        members = clan_data.get('members') or {}
                        for m_pid, m in members.items():
                            m_uid = m.get('userId') if isinstance(m, dict) else None
                            if not m_uid or m_uid == int(captain_id):
                                continue
                            # Не t(message.from_user, ...) — это язык КАПИТАНА (он же
                            # платящий), а не получателя; у каждого сокомандника берём его
                            # собственный кэшированный язык (см. _player_lang).
                            m_lang = await _player_lang(session, base, m_pid)
                            m_text = (f"🏆 Капитан вашего клана «{clan_data.get('name', '')}» создал турнир со ставкой {amount}⭐! Зайди во вкладку «Клан», чтобы внести свой взнос — у клана есть 6 часов."
                                      if m_lang == 'ru' else
                                      f"🏆 Your clan captain «{clan_data.get('name', '')}» started a tournament with a {amount}⭐ stake! Open the Clan tab to chip in — your clan has 6 hours.")
                            try:
                                await bot.send_message(m_uid, m_text)
                            except Exception:
                                pass
                    else:
                        if ADMIN_ID:
                            try:
                                await bot.send_message(ADMIN_ID, f"⚠️ Оплата турнира прошла, но запись не создалась (captain:{captain_id}, clan:{clan_id}). Нужен ручной возврат {amount}⭐.")
                            except Exception:
                                pass
            except Exception as e:
                if ADMIN_ID:
                    try:
                        await bot.send_message(ADMIN_ID, f"⚠️ Ошибка при создании турнира (captain:{captain_id}, clan:{clan_id}): {e}")
                    except Exception:
                        pass
                await message.answer(t(message.from_user,
                    "❌ Что-то пошло не так при создании турнира — напиши администратору, разберёмся.",
                    "❌ Something went wrong creating the tournament — message the admin, we'll sort it out."))

    elif payload.startswith('ctp:'):
        # Участник клана оплатил свой взнос — либо стороной-инициатором (funding ->
        # participantsA), либо принимающей стороной (matching -> participantsB). Сторона
        # закодирована в payload на момент выставления счёта, но статус/принадлежность
        # перепроверяются заново прямо перед записью — на случай, если окно уже закрылось
        # или клан успел покинуть эту роль, пока счёт был открыт.
        parts = payload.split(':')
        payer_id = parts[1] if len(parts) > 1 else str(message.from_user.id)
        tournament_id = parts[2] if len(parts) > 2 else None
        side = parts[3] if len(parts) > 3 else 'A'
        if tournament_id:
            import aiohttp, time
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            pid = f"tg_{payer_id}"
            try:
                ok = False
                already = False
                final_tdata = None
                field = 'participantsA' if side == 'A' else 'participantsB'
                expected_status = 'funding' if side == 'A' else 'matching'
                async with aiohttp.ClientSession() as session:
                    for attempt in range(6):
                        async with session.get(f"{base}/clan_tournaments/{tournament_id}.json{FB_AUTH}", headers={"X-Firebase-ETag": "true"}) as resp:
                            etag = resp.headers.get("ETag")
                            tdata = await resp.json()
                        if not isinstance(tdata, dict) or tdata.get('status') != expected_status:
                            break
                        if pid in (tdata.get(field) or {}):
                            ok = True  # уже засчитан (повторная доставка вебхука) — не задваиваем
                            already = True
                            final_tdata = tdata
                            break
                        amount_paid = tdata.get('amountPerPerson', 0)
                        participants = dict(tdata.get(field) or {})
                        player_name = await _tournament_player_name(session, base, pid, message.from_user)
                        participants[pid] = {'userId': int(payer_id), 'name': player_name, 'username': message.from_user.username or '', 'paidAt': int(time.time() * 1000), 'amount': amount_paid}
                        tdata[field] = participants
                        headers = {"If-Match": etag} if etag else {}
                        async with session.put(f"{base}/clan_tournaments/{tournament_id}.json{FB_AUTH}", json=tdata, headers=headers) as put_resp:
                            if put_resp.status == 412:
                                continue
                            ok = put_resp.status in (200, 204)
                            final_tdata = tdata
                            break
                    if ok and side == 'B' and not already and final_tdata is not None:
                        required = final_tdata.get('requiredCount', 0)
                        if required and len(final_tdata.get('participantsB') or {}) >= required:
                            try:
                                await _start_tournament_race(session, base, tournament_id)
                            except Exception as e:
                                print(f"Ошибка запуска гонки турнира {tournament_id}: {e}")
                if ok:
                    await message.answer(t(message.from_user,
                        "✅ Взнос в турнир клана засчитан!",
                        "✅ Your clan tournament stake is in!"))
                else:
                    if ADMIN_ID:
                        try:
                            await bot.send_message(ADMIN_ID, f"⚠️ Взнос в турнир не применился (payer:{payer_id}, tournament:{tournament_id}, side:{side}) — нужен ручной возврат.")
                        except Exception:
                            pass
                    await message.answer(t(message.from_user,
                        "❌ Не удалось засчитать взнос (окно сбора могло уже закрыться). Напиши администратору — вернём звёзды.",
                        "❌ Couldn't register your stake (the window may have just closed). Message the admin — we'll refund you."))
            except Exception as e:
                if ADMIN_ID:
                    try:
                        await bot.send_message(ADMIN_ID, f"⚠️ Ошибка при взносе в турнир (payer:{payer_id}, tournament:{tournament_id}): {e}")
                    except Exception:
                        pass
                await message.answer(t(message.from_user,
                    "❌ Что-то пошло не так со взносом — напиши администратору, разберёмся.",
                    "❌ Something went wrong with your stake — message the admin, we'll sort it out."))

    elif payload.startswith('cta:'):
        # Капитан принял чужой турнир и оплатил свой взнос как принимающая сторона —
        # переводим турнир open -> matching, даём 2 часа на сбор такого же состава.
        parts = payload.split(':')
        captain_id = parts[1] if len(parts) > 1 else str(message.from_user.id)
        tournament_id = parts[2] if len(parts) > 2 else None
        clan_id = parts[3] if len(parts) > 3 else None
        if tournament_id and clan_id:
            import aiohttp, time
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            pid = f"tg_{captain_id}"
            try:
                ok = False
                error_reason = None
                clan_data = None
                final_tdata = None
                async with aiohttp.ClientSession() as session:
                    async with session.get(f"{base}/clans/{clan_id}.json{FB_AUTH}") as cresp:
                        clan_data = await cresp.json()
                    if not isinstance(clan_data, dict) or clan_data.get('captainId') != int(captain_id):
                        error_reason = 'clan changed'
                    else:
                        for attempt in range(6):
                            async with session.get(f"{base}/clan_tournaments/{tournament_id}.json{FB_AUTH}", headers={"X-Firebase-ETag": "true"}) as tresp:
                                etag = tresp.headers.get("ETag")
                                tdata = await tresp.json()
                            if not isinstance(tdata, dict) or tdata.get('status') != 'open':
                                error_reason = 'tournament no longer open'
                                break
                            if tdata.get('initiatorClanId') == clan_id:
                                error_reason = 'own tournament'
                                break
                            now_ms = int(time.time() * 1000)
                            player_name = await _tournament_player_name(session, base, pid, message.from_user)
                            tdata['status'] = 'matching'
                            tdata['acceptedByClanId'] = clan_id
                            tdata['acceptedByClanName'] = clan_data.get('name', '')
                            tdata['acceptingCaptainId'] = int(captain_id)
                            tdata['participantsB'] = {
                                pid: {'userId': int(captain_id), 'name': player_name, 'username': message.from_user.username or '', 'paidAt': now_ms, 'amount': tdata.get('amountPerPerson', 0)}
                            }
                            tdata['matchingDeadline'] = now_ms + 2 * 3600 * 1000
                            headers = {"If-Match": etag} if etag else {}
                            async with session.put(f"{base}/clan_tournaments/{tournament_id}.json{FB_AUTH}", json=tdata, headers=headers) as put_resp:
                                if put_resp.status == 412:
                                    continue
                                ok = put_resp.status in (200, 204)
                                final_tdata = tdata
                                break
                    if ok and final_tdata is not None:
                        # Уведомляем остальных участников своего клана — приглашаем тоже
                        # внести взнос в оставшееся 2-часовое окно. Язык каждого получателя —
                        # из кэша (_player_lang), нет живого апдейта ОТ него самого сейчас.
                        for m_pid, m in (clan_data.get('members') or {}).items():
                            m_uid = m.get('userId') if isinstance(m, dict) else None
                            if not m_uid or m_uid == int(captain_id):
                                continue
                            m_lang = await _player_lang(session, base, m_pid)
                            m_text = (f"⚔️ Ваш клан «{clan_data.get('name','')}» принял вызов на турнир (ставка {final_tdata.get('amountPerPerson', 0)}⭐)! Зайди во вкладку «Клан», чтобы внести взнос — на сбор всего 2 часа."
                                      if m_lang == 'ru' else
                                      f"⚔️ Your clan «{clan_data.get('name','')}» accepted a tournament challenge (stake {final_tdata.get('amountPerPerson', 0)}⭐)! Open the Clan tab to chip in — you have 2 hours to gather the squad.")
                            try:
                                await bot.send_message(m_uid, m_text)
                            except Exception:
                                pass
                        # И клан-инициатора — что их турнир приняли.
                        async with session.get(f"{base}/clans/{final_tdata.get('initiatorClanId')}.json{FB_AUTH}") as iresp:
                            init_clan = await iresp.json()
                        if isinstance(init_clan, dict):
                            for m_pid, m in (init_clan.get('members') or {}).items():
                                m_uid = m.get('userId') if isinstance(m, dict) else None
                                if not m_uid:
                                    continue
                                m_lang = await _player_lang(session, base, m_pid)
                                m_text = (f"⚔️ Ваш турнир #{final_tdata.get('number')} принял клан «{clan_data.get('name','')}»! Идёт сбор их состава — 2 часа."
                                          if m_lang == 'ru' else
                                          f"⚔️ Your tournament #{final_tdata.get('number')} was accepted by clan «{clan_data.get('name','')}»! They're gathering their squad now — 2 hours.")
                                try:
                                    await bot.send_message(m_uid, m_text)
                                except Exception:
                                    pass
                if ok and final_tdata is not None:
                    await message.answer(t(message.from_user,
                        f"✅ Турнир принят! Взнос {final_tdata.get('amountPerPerson', 0)}⭐ засчитан. У вашего клана есть 2 часа, чтобы собрать такой же состав.",
                        f"✅ Tournament accepted! Your {final_tdata.get('amountPerPerson', 0)}⭐ stake is in. Your clan has 2 hours to match the squad."))
                else:
                    if ADMIN_ID:
                        try:
                            await bot.send_message(ADMIN_ID, f"⚠️ Оплата принятия турнира не применилась ({error_reason}) — captain:{captain_id}, tournament:{tournament_id}, clan:{clan_id}. Нужен ручной возврат.")
                        except Exception:
                            pass
                    await message.answer(t(message.from_user,
                        "❌ Не удалось принять турнир (он мог уже стать недоступен). Напиши администратору — вернём звёзды.",
                        "❌ Couldn't accept the tournament (it may no longer be available). Message the admin — we'll refund you."))
            except Exception as e:
                if ADMIN_ID:
                    try:
                        await bot.send_message(ADMIN_ID, f"⚠️ Ошибка при принятии турнира (captain:{captain_id}, tournament:{tournament_id}): {e}")
                    except Exception:
                        pass
                await message.answer(t(message.from_user,
                    "❌ Что-то пошло не так при принятии турнира — напиши администратору, разберёмся.",
                    "❌ Something went wrong accepting the tournament — message the admin, we'll sort it out."))

    elif payload.startswith('sub:'):
        # Срабатывает и на первую оплату, и на каждое ежемесячное автопродление —
        # каждый раз просто ставим срок действия на 30 дней вперёд от текущего момента.
        parts = payload.split(':')
        user_id = parts[1] if len(parts) > 1 else str(message.from_user.id)
        import aiohttp, time
        try:
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            until = int((time.time() + 30 * 24 * 3600) * 1000)
            async with aiohttp.ClientSession() as session:
                await session.put(f"{base}/premium/tg_{user_id}.json{FB_AUTH}", json=until)
        except Exception:
            pass
        try:
            _prem_pid = f"tg_{user_id}"
            _prem_counts = await bump_badge_stats(_prem_pid, {'premiumMonths': 1})
            await check_counter_badges(_prem_pid, _prem_counts, int(time_module.time() * 1000))
        except Exception as e:
            print(f"[badges] premium {user_id}: {e}")
        try:
            await message.answer(
                t(message.from_user,
                    "🎉 Premium активирован на 30 дней!\n\n"
                    "✅ +25% к автодоходу\n"
                    "✅ Бесплатный ежедневный ремонт транспорта\n"
                    "✅ Комиссия банка снижена до ⭐3\n"
                    "✅ Защита стрика ежедневного бонуса\n"
                    "✅ Бесплатная крутка лотереи раз в день\n"
                    "✅ Корона рядом с именем в лидерборде\n\n"
                    "Подписка продлевается автоматически каждые 30 дней.",
                    "🎉 Premium activated for 30 days!\n\n"
                    "✅ +25% to auto-income\n"
                    "✅ Free daily transport repair\n"
                    "✅ Bank fee reduced to ⭐3\n"
                    "✅ Daily bonus streak protection\n"
                    "✅ One free lottery spin per day\n"
                    "✅ Crown next to your name on the leaderboard\n\n"
                    "The subscription renews automatically every 30 days.")
            )
        except Exception:
            pass

    elif payload.startswith('sub45:'):
        # 19.11: разовая покупка 45 дней Premium (400⭐, "5 дней бесплатно") — в отличие
        # от 'sub:' НЕ сбрасывает срок на "сейчас+45", а ПРИБАВЛЯЕТ к уже оставшемуся,
        # чтобы покупка заранее не сжигала уже оплаченное время (решение Саши). Без
        # автопродления — Telegram Stars не поддерживает подписку с периодом, отличным
        # от ровно 30 дней (see PREMIUM_PRICE_45).
        parts = payload.split(':')
        user_id = parts[1] if len(parts) > 1 else str(message.from_user.id)
        import aiohttp, time
        try:
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            now_ms45 = int(time.time() * 1000)
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/premium/tg_{user_id}.json{FB_AUTH}") as pr45:
                    cur_until45 = await pr45.json()
                cur_until45 = cur_until45 if isinstance(cur_until45, (int, float)) else 0
                until45 = max(now_ms45, cur_until45) + PREMIUM_DAYS_45 * 24 * 3600 * 1000
                await session.put(f"{base}/premium/tg_{user_id}.json{FB_AUTH}", json=until45)
        except Exception as e:
            await _alert_payment_fulfillment_failed(user_id, "Premium — 45 дней", str(e))
        try:
            _prem45_pid = f"tg_{user_id}"
            _prem45_counts = await bump_badge_stats(_prem45_pid, {'premiumMonths': 1})
            await check_counter_badges(_prem45_pid, _prem45_counts, int(time_module.time() * 1000))
        except Exception as e:
            print(f"[badges] premium45 {user_id}: {e}")
        try:
            await message.answer(
                t(message.from_user,
                    "🎁 Premium на 45 дней добавлен к твоему сроку!\n\n"
                    "✅ +25% к автодоходу\n"
                    "✅ Бесплатный ежедневный ремонт транспорта\n"
                    "✅ Комиссия банка снижена до ⭐3\n"
                    "✅ Защита стрика ежедневного бонуса\n"
                    "✅ Бесплатная крутка лотереи раз в день\n"
                    "✅ Корона рядом с именем в лидерборде\n\n"
                    "Это разовая покупка — по истечении срока продлить нужно будет самому.",
                    "🎁 45 days of Premium added to your time!\n\n"
                    "✅ +25% to auto-income\n"
                    "✅ Free daily transport repair\n"
                    "✅ Bank fee reduced to ⭐3\n"
                    "✅ Daily bonus streak protection\n"
                    "✅ One free lottery spin per day\n"
                    "✅ Crown next to your name on the leaderboard\n\n"
                    "This is a one-time purchase — you'll need to renew it yourself once it runs out.")
            )
        except Exception:
            pass

    elif payload.startswith('dep:'):
        parts = payload.split(':')
        # dep:{user_id}:{amount}:{termDays}
        if len(parts) < 4:
            await message.answer(t(message.from_user,
                "✅ Оплата получена! Свяжись с администратором, если вклад не появился в игре.",
                "✅ Payment received! Contact the admin if the deposit doesn't show up in the game."))
            return
        user_id = parts[1]
        amount = float(parts[2])
        term_days = int(parts[3])

        # Та же защита, что и у вывода в GRAM: списываем атомарно, с проверкой РЕАЛЬНОГО
        # баланса на момент оплаты — баланс мог измениться с момента создания счёта.
        deduct_status = await deduct_coin_balance_status(user_id, amount)
        if deduct_status != 'ok':
            fee = int(getattr(message.successful_payment, 'total_amount', 0) or 0)
            if deduct_status == 'insufficient':
                await refund_stars(message, user_id, fee, "На балансе не хватило монет на этот вклад — вклад не открыт.",
                                   "Not enough coins on your balance for this deposit — it was not opened.")
            else:
                await refund_stars(message, user_id, fee, "Техническая ошибка — монеты не списаны, вклад не открыт. Попробуй ещё раз через пару минут.",
                                   "Technical error — no coins were deducted and the deposit was not opened. Please try again in a couple of minutes.")
            return

        now_ms = int(time_module.time() * 1000)
        deposit = {
            'id': f"dep_{now_ms}",
            'amount': round(amount * 100) / 100,
            'termDays': term_days,
            'startedAt': now_ms,
            'endsAt': now_ms + term_days * 86400000,
        }
        ok = await add_deposit_entry(user_id, deposit)
        if not ok:
            # Монеты уже списаны, а запись вклада не создалась — редкий, но денежный случай,
            # стоит узнать сразу, а не через жалобу игрока через неделю.
            if ADMIN_ID:
                try:
                    await bot.send_message(ADMIN_ID, f"⚠️ Списаны монеты за вклад, но запись не создалась!\nuser_id={user_id}, amount={amount}, срок={term_days}д — нужно вручную добавить вклад или вернуть монеты.")
                except Exception:
                    pass
            await message.answer(t(message.from_user,
                "⚠️ Монеты списаны, но при открытии вклада произошла ошибка. Мы уже разбираемся — напиши администратору.",
                "⚠️ Coins were deducted, but there was an error opening the deposit. We're looking into it — please contact the admin."))
            return

        rate_pct = int(DEPOSIT_RATES.get(term_days, 0) * 100)
        await message.answer(t(message.from_user,
            f"✅ Вклад открыт!\n\n🪙 Сумма: {amount:,.0f}\n📅 Срок: {term_days} дней\n📈 Ставка: {rate_pct}% годовых",
            f"✅ Deposit opened!\n\n🪙 Amount: {amount:,.0f}\n📅 Term: {term_days} days\n📈 Rate: {rate_pct}% APR"))

    elif payload.startswith('ex:'):
        parts = payload.split(':', 4)
        # ex:{user_id}:{coins}:{wallet}:{username}
        if len(parts) < 4:
            await message.answer(t(message.from_user,
                "✅ Оплата получена! Свяжись с администратором для получения USDT.",
                "✅ Payment received! Contact the admin to get your USDT."))
            return
        user_id  = parts[1]
        coins    = parts[2]
        wallet   = parts[3]
        username = parts[4] if len(parts) > 4 else ''

        # Лимит вывода с Пруда (POND_WITHDRAW_LIFETIME_CAP) проверяется при создании счёта
        # (create_invoice). Здесь, после оплаты, вывод НЕ блокируем, даже если несколько
        # счетов, открытых параллельно, вместе выходят за лимит (решение Саши, 05.10.2026) —
        # просто учитываем сумму в счётчике атомарно, без потолка.
        pond_reserved = False
        if await get_location_mult(user_id) == 1:
            pond_reserved = await change_pond_withdrawn(user_id, int(coins)) == 'ok'
            if not pond_reserved:
                await _alert_payment_fulfillment_failed(
                    user_id, "Обмен на USDT",
                    detail=f"вывод проходит, но счётчик лимита Пруда не обновился (+{coins} монет) — "
                           f"поправь pond_withdrawn/tg_{user_id} вручную")

        # Критическая проверка: реально списываем монеты с баланса в Firebase.
        # Если у игрока не хватает монет (баланс изменился/был подделан с момента создания счёта) —
        # НЕ отправляем админу запрос на выплату USDT (это самое важное — блокировка происходит
        # в любом случае). Уведомление вам в Telegram отключено по просьбе — слишком много шума.
        # balance_before нужен ТОЛЬКО для диагностического action_logs ниже (см. src:"exchange") —
        # списание идёт своим отдельным атомарным путём в deduct_coin_balance, не отсюда.
        balance_before = await get_coin_balance(user_id)
        deduct_status = await deduct_coin_balance_status(user_id, int(coins))
        if deduct_status != 'ok':
            if pond_reserved:
                # Монеты не списались — вывода не будет, освобождаем зарезервированный лимит Пруда.
                await change_pond_withdrawn(user_id, -int(coins))
            # 21.10.2026: комиссию возвращаем сами (раньше — «напиши администратору»), а текст честный:
            # «не хватило монет» только когда правда не хватило, иначе — техническая ошибка.
            fee = int(getattr(message.successful_payment, 'total_amount', 0) or 0)
            if deduct_status == 'insufficient':
                await refund_stars(message, user_id, fee,
                                   "На балансе не хватило монет на этот вывод (возможно, уже оплачен другой вывод) — заявка не создана.",
                                   "Not enough coins on your balance for this withdrawal (maybe another one was already paid) — no request was created.")
            else:
                await refund_stars(message, user_id, fee,
                                   "Техническая ошибка — монеты не списаны, заявка не создана. Попробуй вывести ещё раз через пару минут.",
                                   "Technical error — no coins were deducted and no request was created. Please try again in a couple of minutes.")
            # Раньше здесь был голый return — звёзды с игрока уже списаны Telegram'ом, но
            # если deduct_coin_balance вернул False НЕ из-за реальной нехватки монет (сбой
            # записи в Firebase, исчерпаны retry на ETag-конфликте), админ вообще никак не
            # узнавал об этом: ни уведомления, ни следа в логах — только жалоба игрока
            # постфактум (реальный случай: @Upasigospod, оплата прошла, "Новый обмен!" в
            # группу поддержки так и не пришёл). Используем тот же алерт, что уже есть для
            # остальных веток successful_payment — на всякий случай, даже если тут и правда
            # была просто нехватка монет: лишний алерт безопаснее пропущенного сбоя.
            if ADMIN_ID:
                try:
                    await bot.send_message(ADMIN_ID,
                        f"ℹ️ Вывод не прошёл — ID {user_id} ({'не хватило монет' if deduct_status == 'insufficient' else 'сбой записи в Firebase'}).\n"
                        f"Монет {coins}, кошелёк {wallet}. Комиссия {fee}⭐ возвращена игроку автоматически — делать ничего не нужно.\n"
                        f"(Если возврат не прошёл, придёт отдельное 🚨 сообщение.)")
                except Exception as e:
                    print(f"[exchange] admin notice failed: {e}")
            return

        # Раньше это списание было "невидимым" в /actionlog: следующая запись начиналась
        # с баланса, который не совпадал с концом предыдущей, и это выглядело как
        # необъяснённое ⚠️ РАСХОЖДЕНИЕ, хотя на деле это просто вывод USDT (списывается
        # отдельным путём от /actions, см. deduct_coin_balance выше). Пишем ту же по форме
        # запись, что и /actions/лотерея/sync, с src:"exchange", чтобы разрыв был подписан.
        try:
            import aiohttp as _aiohttp2, time as _time_mod2
            _base2 = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            async with _aiohttp2.ClientSession() as _s2:
                await _s2.post(f"{_base2}/action_logs/tg_{user_id}.json{FB_AUTH}", json={
                    "ts": int(_time_mod2.time() * 1000),
                    "coins_before": balance_before,
                    "coins_after": round((balance_before or 0) - int(coins), 2),
                    "n_actions": 1,
                    "src": "exchange",
                    "details": [f"Заявка на вывод USDT: {coins} монет → {wallet}"]
                })
        except Exception:
            pass

        # С 26.09.2026 (по итогам голосования игроков, 67% за USDT) юнит вывода стоит
        # фиксированные USDT_PER_UNIT $ вместо рыночной цены GRAM — см. комментарий у
        # get_exchange_rate/USDT_PER_UNIT. Формула коэффициента монет-за-юнит (rate)
        # не менялась, меняется только то, во что этот юнит конвертируется на выходе.
        try:
            rate = await get_exchange_rate(user_id)
            units = int(coins) / rate
            usdt_amount = round(units * usdt_per_unit(), 5)
        except (ValueError, ZeroDivisionError):
            usdt_amount = 0

        # Публичная лента выводов — для баннера "История выплат" в игре.
        # user_id добавлен, чтобы /playerinfo мог посчитать, сколько игрок вывел за всё
        # время — раньше запись была полностью анонимной, это посчитать было нельзя.
        # Для выводов ДО этого изменения user_id не будет — они не попадут в сумму.
        # currency помечает КАЖДУЮ запись явно ("usdt" — новые, начиная с этого перехода;
        # старые записи без этого поля — это исторические выводы в GRAM по рыночному
        # курсу на момент отправки, задним числом их пересчитывать в доллары нельзя —
        # курс GRAM тогда был другим). См. разбивку по этому полю в /playerinfo.
        try:
            import aiohttp, time as time_mod
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            entry = {"amount": int(coins), "usdt": usdt_amount, "currency": "usdt", "wallet": wallet, "ts": int(time_mod.time() * 1000), "user_id": user_id}
            await wallet_claim(user_id, wallet)
            async with aiohttp.ClientSession() as session:
                await session.post(f"{base}/withdrawals_log.json{FB_AUTH}", json=entry)
                await session.delete(f"{base}/pending_exchanges/tg_{user_id}.json{FB_AUTH}")  # успешно обработан — черновик больше не нужен
        except Exception:
            pass

        if usdt_amount > 0:
            await log_finance('expense', 'withdrawal_usdt', usdt_amount, note=f"вывод USDT → {wallet}")
            await award_withdrawal_badges(user_id, usdt_amount, int(time_mod.time() * 1000))

        await message.answer(
            t(message.from_user,
                f"✅ Заявка принята!\n\n🪙 Монет: {coins}\n💵 USDT (TON): {usdt_amount}\n👛 {wallet}\n\n⏳ Отправим в течение 24 часов.",
                f"✅ Request accepted!\n\n🪙 Coins: {coins}\n💵 USDT (TON): {usdt_amount}\n👛 {wallet}\n\n⏳ We'll send it within 24 hours.")
        )
        if ADMIN_ID:
            ul = f"@{username}" if username else f"ID: {user_id}"
            v_label, v_ok = await verify_status(user_id, wallet)
            try:
                await bot.send_message(
                    ADMIN_ID,
                    f"💰 Новый обмен!\n👤 {ul} {v_label}\n🪙 Монет: {coins}\n💵 USDT (TON): {usdt_amount}\n👛 {wallet}\n\n⭐ Отправь токены!",
                    reply_markup=verify_keyboard(user_id, v_ok)
                )
            except Exception:
                pass
            # Метка ✅/❌/⚠️ и кнопки — и в группе поддержки: Саша платит именно оттуда (13.10).
            # Нажимать кнопки может только ADMIN_ID (проверка в verify_button / verify_info_button).
            # «💸 Выплачено» — только здесь (Саша платит из группы «Выплаты»): уведомляет игрока, как
            # /pay, и убирает заявку. В личке кнопки нет — чтобы не уведомить игрока дважды.
            await notify_support_group(
                f"💰 Новый запрос на вывод!\n👤 {ul} {v_label}\n🪙 Монет: {coins}\n💵 USDT (TON): {usdt_amount}\n👛 {wallet}\n\n⭐ Требует выплаты!",
                reply_markup=verify_keyboard(user_id, v_ok, paid_button(user_id, usdt_amount, int(time_module.time())))
            )

        # Реферальный бонус: 10% от суммы вывода — начисляем на сервере, после того как
        # монеты реально списаны с проверенного баланса (а не по слову клиента).
        try:
            import aiohttp, time as time_mod
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/referrals/used/{user_id}.json{FB_AUTH}") as resp:
                    referrer_id = await resp.json()
                if referrer_id and not await user_is_banned(referrer_id):  # 08.11: забаненному рефереру бонусы не начисляем — его доля пропадает
                    bonus = round(int(coins) * 0.1 * 100) / 100
                    key = f"ref_bonus_{user_id}_{int(time_mod.time() * 1000)}"
                    from_name = f"@{username}" if username else f"ID:{user_id}"
                    await session.put(f"{base}/ref_bonuses/tg_{referrer_id}/{key}.json{FB_AUTH}", json={
                        "amount": bonus,
                        "from": from_name
                    })
        except Exception:
            pass

    elif payload.startswith('bf:'):
        # bf:{user_id}:{username}
        parts = payload.split(':', 2)
        if len(parts) < 2:
            await message.answer(t(message.from_user,
                "✅ Оплата получена! Свяжись с администратором для зачисления в турнир.",
                "✅ Payment received! Contact the admin to get registered for the tournament."))
            return
        user_id = parts[1]
        username = parts[2] if len(parts) > 2 else ''
        name = message.from_user.full_name if message.from_user else ''

        import aiohttp as _aiohttp_bf2
        _base_bf2 = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
        async with _aiohttp_bf2.ClientSession() as _sbf:
            ok, started, bf = await _big_fishing_join_atomic(_sbf, _base_bf2, int(user_id), username, name)

        if not ok:
            # Звёзды Telegram уже списал, а зачислить в турнир не вышло (набор успел
            # заполниться/закрыться между открытием счёта и оплатой, либо повторный клик
            # по уже оплаченному счёту) — денежный сбой, ручной возврат, как и везде в
            # этом боте (автоматических возвратов Stars нет нигде).
            reason = (bf or {}).get('status', 'unknown') if isinstance(bf, dict) else 'no_data'
            await message.answer(t(message.from_user,
                "⚠️ Оплата получена, но зачислить участие не удалось — набор уже закрылся. Свяжись с администратором, вернём звёзды.",
                "⚠️ Payment received, but we couldn't register your entry — signup already closed. Contact the admin, we'll refund your stars."))
            await _alert_payment_fulfillment_failed(
                user_id, "Большая рыбалка — взнос за участие",
                detail=f"reason={reason}, username={username}. Нужен ручной возврат {BIG_FISHING_ENTRY_FEE}⭐."
            )
            return

        await message.answer(t(message.from_user,
            "✅ Ты участвуешь в турнире «Большая рыбалка»! Как только соберутся все 50 — старт автоматом, всем придёт уведомление.",
            "✅ You're in the «Big Fishing» tournament! Once all 50 slots fill, it starts automatically and everyone gets notified."))

        if started:
            try:
                async with _aiohttp_bf2.ClientSession() as _sbf2:
                    await _broadcast_big_fishing_start(_sbf2, _base_bf2, bf)
            except Exception:
                pass


@dp.message(Command('cleanup_inactive'))
async def cleanup_inactive_command(message: types.Message):
    """
    Ручной запуск для проверки перед тем, как доверять автоматике.
    /cleanup_inactive — dry-run, только список кандидатов, ничего не удаляет.
    /cleanup_inactive confirm — реально удаляет прямо сейчас, не дожидаясь суточного цикла.
    """
    if message.from_user.id != ADMIN_ID:
        return
    args = message.text.strip().split()
    dry_run = not (len(args) > 1 and args[1].lower() == 'confirm')
    try:
        import aiohttp
        base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
        now_ms = int(time_module.time() * 1000)
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/saves.json{FB_AUTH}") as resp:
                all_saves = await resp.json()
            all_saves = all_saves or {}
            async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                all_lb = await resp.json()
            all_lb = all_lb or {}

            candidates = []
            for pid, sv in all_saves.items():
                if not isinstance(sv, dict):
                    continue
                uid = pid[3:] if pid.startswith('tg_') else pid
                if uid in INACTIVITY_EXCLUDED_IDS:
                    continue
                last_seen = sv.get('lastSeen') or _guest_pid_created_ms(pid)
                if not last_seen or (now_ms - last_seen) <= INACTIVITY_LIMIT_MS:
                    continue
                days = round((now_ms - last_seen) / 86400000, 1)
                name = (all_lb.get(pid) or {}).get('username') or uid
                candidates.append((pid, uid, name, days, float(sv.get('coins', 0) or 0)))

            if not candidates:
                await message.answer("Кандидатов на удаление (60+ дней неактивности) не найдено.")
                return

            if dry_run:
                lines = [f"🔍 Dry-run: {len(candidates)} кандидат(ов) на удаление (60+ дней):\n"]
                for pid, uid, name, days, coins in candidates[:40]:
                    lines.append(f"@{name} (ID:{uid}) — {days}д, баланс 🪙{coins:,.0f}")
                if len(candidates) > 40:
                    lines.append(f"...и ещё {len(candidates) - 40}")
                lines.append("\nЧтобы удалить по-настоящему: /cleanup_inactive confirm")
                await message.answer("\n".join(lines))
            else:
                deleted = 0
                total_coins = 0.0
                total_escrow = 0.0
                for pid, uid, name, days, coins in candidates:
                    try:
                        report = await wipe_player_data(session, base, pid, lb_entry=all_lb.get(pid))
                        deleted += 1
                        total_coins += report.get('coins', 0.0)
                        total_escrow += report.get('escrow', 0.0)
                    except Exception as e:
                        print(f"Ошибка ручного удаления {pid}: {e}")
                    await asyncio.sleep(0.05)
                await message.answer(
                    f"✅ Удалено {deleted} игрок(ов).\n"
                    f"Суммарно списано: 🪙{total_coins:,.0f} монет, 📦{total_escrow:,.0f} в эскроу."
                )
    except Exception as e:
        await message.answer(f"❌ Ошибка: {e}")


@dp.message()
async def any_message(message: types.Message):
    if message.chat.type != 'private':
        return  # web_app-кнопки нельзя отправлять в группах — просто игнорируем
    if ADMIN_ID and message.from_user.id == ADMIN_ID:
        return  # админу не нужен этот фолбэк — он и так знает, что делать
    keyboard = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🎣 Открыть игру", web_app=WebAppInfo(url=GAME_URL))
    ]])
    await message.answer("Нажми кнопку чтобы играть 👇", reply_markup=keyboard)


async def wipe_player_data(session, base, pid, lb_entry=None):
    """
    Полное удаление данных игрока: прогресс, лидерборд, эскроу, реферальные записи,
    ожидающие награды, лог действий. В отличие от /ban НЕ ставит banned/{uid} — это
    осознанно: цель здесь "забыть неактивного", а не заблокировать вход, так что если
    игрок вернётся через год — для игры это будет просто новый аккаунт.

    pid — уже готовый ПОЛНЫЙ ключ узла (например "tg_123456789" для реального
    Telegram-игрока или "p_xxx_xxx" для гостевой сессии без Telegram — см. getPlayerId()
    в index.html, там же и это генерируется). Раньше функция сама собирала pid как
    f"tg_{id}", из-за чего гостевые "p_"-записи никогда не находились и не удалялись —
    обращались к несуществующему "tg_p_xxx" вместо настоящего "p_xxx".

    Реферальная система существует только для настоящих Telegram-игроков (гость без
    Telegram не может пройти через /start по ссылке и не может получать деньги через
    /actions без валидного initData) — поэтому шаги с referrals/* пропускаем для
    "p_"-гостей, там для них всё равно ничего нет.

    lb_entry — если уже прочитан leaderboard/{pid} вызывающим кодом (чтобы не читать
    дважды), можно передать сразу; иначе прочитаем сами.

    Возвращает dict с тем, что было удалено (coins/escrow на момент удаления) — для
    отчёта админу, не для использования в логике.
    """
    is_tg_player = pid.startswith('tg_')
    uid = pid[3:] if is_tg_player else None
    report = {'coins': 0.0, 'escrow': 0.0, 'clan_removed': False}

    if lb_entry is None:
        try:
            async with session.get(f"{base}/leaderboard/{pid}.json{FB_AUTH}") as resp:
                lb_entry = await resp.json()
        except Exception:
            lb_entry = None

    # Если игрок состоял в клане — выходим из состава ДО удаления его записи, иначе
    # он останется висеть в clans/{id}/members навсегда как фантомный участник.
    clan_id = (lb_entry or {}).get('clanId')
    if clan_id:
        try:
            def _remove_member(members):
                members.pop(pid, None)
            await _mutate_clan_members(session, base, clan_id, _remove_member)
            report['clan_removed'] = True
        except Exception:
            pass

    # Баланс/эскроу — только для отчёта админу, на решение удалять или нет не влияет
    # (осознанный выбор — без исключений).
    try:
        sv = None
        async with session.get(f"{base}/saves/{pid}.json{FB_AUTH}") as resp:
            sv = await resp.json()
        if sv:
            report['coins'] = float(sv.get('coins', 0) or 0)
    except Exception:
        pass
    try:
        async with session.get(f"{base}/escrow/{pid}.json{FB_AUTH}") as resp:
            esc = await resp.json()
        if esc:
            report['escrow'] = float(esc.get('a', 0) or 0) + float(esc.get('b', 0) or 0)
    except Exception:
        pass

    # Реферальные записи — только для настоящих Telegram-игроков (uid — их числовой
    # Telegram ID; у "p_"-гостей referrals/* просто не существует, идти туда незачем).
    if is_tg_player:
        try:
            async with session.get(f"{base}/referrals/used/{uid}.json{FB_AUTH}") as resp:
                referrer_id = await resp.json()
            if referrer_id:
                await session.delete(f"{base}/referrals/by/{referrer_id}/{uid}.json{FB_AUTH}")
        except Exception:
            pass

    paths_to_delete = [f"leaderboard/{pid}", f"saves/{pid}", f"escrow/{pid}", f"pending_rewards/{pid}", f"action_logs/{pid}"]
    if is_tg_player:
        paths_to_delete += [f"referrals/used/{uid}", f"referrals/first_catch_rewarded/{uid}"]

    for path in paths_to_delete:
        try:
            await session.delete(f"{base}/{path}.json{FB_AUTH}")
        except Exception:
            pass  # не роняем всю очистку из-за одного неудачного узла — доудалим при следующем проходе

    return report


INACTIVITY_LIMIT_MS = 60 * 24 * 3600 * 1000  # 60 дней
# Свои же служебные аккаунты никогда не трогаем автоочисткой, даже если формально
# "неактивны" по lastSeen — тестовый и админский, оба заведены задолго до этой фичи.
INACTIVITY_EXCLUDED_IDS = {"7236477449", "145841941"}


def _guest_pid_created_ms(pid):
    """
    Fallback-таймстамп для гостевых аккаунтов (p_...) без lastSeen.
    Гостевой pid генерируется в index.html как
    'p_' + Math.random().toString(36).substr(2,9) + '_' + Date.now().toString(36) —
    то есть последний сегмент ID это МОМЕНТ СОЗДАНИЯ аккаунта в base36. Раньше
    отсутствие lastSeen трактовалось как "недавно заходил, не трогаем" — но это
    неверно для гостя, который открыл мини-апп и НИ РАЗУ не сделал ни одного
    /actions (lastSeen пишет только сервер в /actions): у такого lastSeen не
    появится НИКОГДА, и он был бы защищён от очистки вечно, сколько бы месяцев
    ни прошло. Теперь для p_-аккаунтов без lastSeen считаем возраст от даты
    создания, зашитой в сам ID. Для tg_-игроков такого таймстампа в ID нет —
    там при отсутствии lastSeen по-прежнему не удаляем (недостаточно данных).
    """
    if not pid.startswith('p_'):
        return None
    parts = pid.split('_')
    if len(parts) < 3:
        return None
    try:
        return int(parts[-1], 36)
    except (ValueError, TypeError):
        return None


async def inactive_cleanup_loop():
    """
    Раз в сутки удаляет ВСЕХ игроков, не заходивших 60+ дней (по lastSeen — это поле
    пишет только сервер, подделать нельзя). Без исключений по балансу/покупкам и без
    предупреждения игроку — осознанное решение владельца проекта. Удаление необратимо,
    архива не остаётся.
    lastSeen отсутствует у tg_-игрока — не удаляем (недостаточно данных, чтобы быть
    уверенными, что это действительно 60+ дней). Для гостевых p_-аккаунтов без
    lastSeen (открыл мини-апп и ни разу не сыграл — /actions ни разу не вызывался,
    значит lastSeen не появится никогда) используем таймстамп создания, зашитый в
    сам ID — см. _guest_pid_created_ms(). Иначе такие пустые гостевые записи были бы
    защищены от очистки НАВСЕГДА, что и обнаружилось 19.09 — старые p_-заглушки
    продолжали висеть в базе спустя месяцы после создания.
    """
    while True:
        try:
            import aiohttp
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            now_ms = int(time_module.time() * 1000)
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/saves.json{FB_AUTH}") as resp:
                    all_saves = await resp.json()
                all_saves = all_saves or {}

                async with session.get(f"{base}/leaderboard.json{FB_AUTH}") as resp:
                    all_lb = await resp.json()
                all_lb = all_lb or {}

                deleted = 0
                total_coins = 0.0
                total_escrow = 0.0
                for pid, sv in all_saves.items():
                    if not isinstance(sv, dict):
                        continue
                    uid = pid[3:] if pid.startswith('tg_') else pid
                    if uid in INACTIVITY_EXCLUDED_IDS:
                        continue
                    last_seen = sv.get('lastSeen') or _guest_pid_created_ms(pid)
                    if not last_seen or (now_ms - last_seen) <= INACTIVITY_LIMIT_MS:
                        continue
                    try:
                        report = await wipe_player_data(session, base, pid, lb_entry=all_lb.get(pid))
                        deleted += 1
                        total_coins += report.get('coins', 0.0)
                        total_escrow += report.get('escrow', 0.0)
                    except Exception as e:
                        print(f"Ошибка автоудаления {pid}: {e}")
                    await asyncio.sleep(0.05)  # не долбим Firebase сплошным потоком запросов

                if deleted and ADMIN_ID:
                    try:
                        await bot.send_message(
                            ADMIN_ID,
                            f"🗑 Автоочистка неактивных (60+ дней): удалено {deleted} игрок(ов).\n"
                            f"Суммарно списано: 🪙{total_coins:,.0f} монет, 📦{total_escrow:,.0f} в эскроу."
                        )
                    except Exception:
                        pass
        except Exception as e:
            print(f"Ошибка автоочистки неактивных: {e}")
        await asyncio.sleep(24 * 3600)  # раз в сутки


async def price_regeneration_loop():
    """
    Фоновая задача — обновляет глобальные цены рынка раз в 30 секунд НЕЗАВИСИМО от того,
    продаёт ли кто-то прямо сейчас. Раньше цены пересчитывались только "по требованию"
    (лениво, в момент чьей-то продажи) — если торговли мало, цены и таймер на экране
    у игроков зависали на старом значении.
    """
    while True:
        try:
            await get_market_prices()
        except Exception as e:
            print(f"Ошибка фонового обновления цен: {e}")
        await asyncio.sleep(PRICE_INTERVAL_MS / 1000)


async def _vote_get_current(session, base):
    async with session.get(f"{base}/vote/current.json{FB_AUTH}") as resp:
        return await resp.json()


_VOTE_TALLY_CACHE = {}  # vote_id -> (ms, всего голосов, {вариант: голосов})
VOTE_TALLY_TTL_MS = 120000


async def _vote_tally(session, base, vote_id, options, fresh=False):
    """
    Пересчитывает голоса напрямую по /vote/voters/{voteId} — единственный источник
    правды. Никакого отдельного кэша-счётчика с инкрементом нет специально: при малом
    числе игроков полный пересчёт на каждый запрос дешевле, чем риск, что счётчик
    разъедется с реальностью при гонке (как разъезжались leaderboard.caught и
    saves.caught до отдельной синхронизации — не повторяем эту ошибку здесь).
    """
    # Кэш 2 мин (08.10.2026): /vote_status зовётся при каждом открытии игры, и список голосов
    # (~7 КБ) качался ~7 300 раз за 9 ч — четверть всего трафика бота. Свой голос игрок видит
    # сразу (myVote читается отдельно), а общие цифры могут отстать на пару минут.
    now_ms = int(time_module.time() * 1000)
    cached = _VOTE_TALLY_CACHE.get(vote_id)
    if cached and not fresh and now_ms - cached[0] < VOTE_TALLY_TTL_MS:
        voters_count, raw = cached[1], cached[2]
    else:
        async with session.get(f"{base}/vote/voters/{vote_id}.json{FB_AUTH}") as resp:
            voters = await resp.json()
        voters = voters if isinstance(voters, dict) else {}
        raw = {}
        for choice in voters.values():
            raw[choice] = raw.get(choice, 0) + 1
        voters_count = len(voters)
        _VOTE_TALLY_CACHE[vote_id] = (now_ms, voters_count, raw)
    counts = {opt: raw.get(opt, 0) for opt in options}
    return counts, voters_count


async def _vote_cast(pid, vote_id, choice):
    """
    Регистрирует голос игрока — /vote/voters/{voteId}/{pid} пишется один раз и больше
    никогда не перезаписывается: голос финальный, менять нельзя (правило голосования).
    ETag+If-Match с ретраями — та же защита от гонки, что у add_deposit_entry() —
    если два почти одновременных запроса от одного игрока (двойной тап, повтор сети из
    очереди действий) прилетят вместе, voter-запись создастся только у одного, второй
    получит already_voted при следующей попытке записи вместо тихой перезаписи чужого
    (в данном случае — своего же более раннего) голоса.
    """
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    voter_url = f"{base}/vote/voters/{vote_id}/{pid}.json{FB_AUTH}"
    try:
        async with aiohttp.ClientSession() as session:
            for attempt in range(6):
                async with session.get(voter_url, headers={"X-Firebase-ETag": "true"}) as resp:
                    etag = resp.headers.get("ETag")
                    existing = await resp.json()
                if existing:
                    return 'already_voted', existing
                headers = {"If-Match": etag} if etag else {}
                async with session.put(voter_url, json=choice, headers=headers) as put_resp:
                    if put_resp.status == 412:
                        continue
                    if put_resp.status in (200, 204):
                        return 'ok', choice
                    return 'error', None
    except Exception:
        return 'error', None
    return 'error', None


async def vote_status(request):
    """
    Отдаёт текущее состояние голосования — вопрос, варианты, live-проценты, мой голос,
    сколько осталось времени. Опрашивается фронтом раз в ~30 секунд, баннер и модалка
    рисуются из этого ответа. Нет активного /vote/current — active=false, баннер на
    фронте просто не показывается.
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    pid = f"tg_{real_user_id}"

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            current = await _vote_get_current(session, base)
            # Завершённое голосование игре не показывается (баннер только при active) — и голоса
            # не пересчитываем: голосование от 19.09 месяц висело в vote/current и качалось зря.
            if not isinstance(current, dict) or not current.get('id') or current.get('status') != 'active':
                return web.json_response({'ok': True, 'active': False}, headers=CORS)
            vote_id = current['id']
            options = current.get('optionsRu', {})
            counts, total = await _vote_tally(session, base, vote_id, options)
            async with session.get(f"{base}/vote/voters/{vote_id}/{pid}.json{FB_AUTH}") as resp:
                my_vote = await resp.json()
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    return web.json_response({
        'ok': True,
        'active': current.get('status') == 'active',
        'status': current.get('status'),
        'titleRu': current.get('titleRu', ''),
        'titleEn': current.get('titleEn', ''),
        'optionsRu': current.get('optionsRu', {}),
        'optionsEn': current.get('optionsEn', {}),
        'counts': counts,
        'total': total,
        'endsAt': current.get('endsAt'),
        'myVote': my_vote,
    }, headers=CORS)


async def vote_cast(request):
    """
    Приём голоса от игрока. Проверяет, что голосование ещё активно (status=='active' и
    не истёк endsAt) прямо на сервере — так что голос после дедлайна не пройдёт, даже
    если фронт почему-то не успел обновить баннер. Сам голос — см. _vote_cast().
    """
    if request.method == 'OPTIONS':
        return web.Response(status=200, headers=CORS)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({'error': 'bad json'}, status=400, headers=CORS)

    verified = validate_init_data(data.get('init_data', ''))
    if not verified:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    try:
        real_user = json.loads(verified.get('user', '{}'))
    except Exception:
        real_user = {}
    real_user_id = real_user.get('id')
    if not real_user_id:
        return web.json_response({'error': 'unauthorized'}, status=401, headers=CORS)
    pid = f"tg_{real_user_id}"
    choice = data.get('choice')

    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            current = await _vote_get_current(session, base)
            if not isinstance(current, dict) or not current.get('id'):
                return web.json_response({'error': 'no_active_vote'}, status=400, headers=CORS)
            vote_id = current['id']
            options = current.get('optionsRu', {})
            now_ms = int(time_module.time() * 1000)
            if current.get('status') != 'active' or now_ms >= current.get('endsAt', 0):
                return web.json_response({'error': 'vote_closed'}, status=400, headers=CORS)
            if choice not in options:
                return web.json_response({'error': 'bad_choice'}, status=400, headers=CORS)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500, headers=CORS)

    result, stored_choice = await _vote_cast(pid, vote_id, choice)
    if result == 'already_voted':
        return web.json_response({'error': 'already_voted', 'myVote': stored_choice}, status=409, headers=CORS)
    if result != 'ok':
        return web.json_response({'error': 'write_failed'}, status=500, headers=CORS)

    try:
        async with aiohttp.ClientSession() as session:
            counts, total = await _vote_tally(session, base, vote_id, options, fresh=True)
    except Exception:
        counts, total = {}, 0

    return web.json_response({'ok': True, 'myVote': choice, 'counts': counts, 'total': total}, headers=CORS)


async def clan_tournament_loop():
    """
    Фоновая задача — раз в минуту проверяет турниры clan_tournaments на истёкшие окна.
    funding -> open по истечении 6-часового окна сбора (вручную капитан может
    зафиксировать раньше через /clan_tournament_fix). matching -> running как idempotent
    safety-net (на случай если синхронный запуск из successful_payment по какой-то причине
    не сработал), и matching -> open откат, если принимающая сторона не успела собрать
    состав за 2 часа. open -> expired, если за 7 дней публикации никто не принял вызов.
    running -> settled по истечении 48-часового окна гонки — считает победителя и рассылает
    итог + список на ручную выплату.
    """
    while True:
        try:
            import aiohttp
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            now_ms = int(time_module.time() * 1000)
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base}/clan_tournaments.json{FB_AUTH}") as resp:
                    all_t = await resp.json()
                all_t = all_t or {}
                for tid, t in all_t.items():
                    if not isinstance(t, dict):
                        continue
                    if t.get('status') == 'funding' and now_ms >= t.get('fundingDeadline', 0):
                        try:
                            await _fixate_tournament(session, base, tid)
                        except Exception as e:
                            print(f"Ошибка автофиксации турнира {tid}: {e}")
                    elif t.get('status') == 'open' and now_ms >= t.get('listExpiresAt', 0):
                        try:
                            await _expire_open_tournament(session, base, tid)
                        except Exception as e:
                            print(f"Ошибка истечения турнира {tid}: {e}")
                    elif t.get('status') == 'matching':
                        required = t.get('requiredCount', 0)
                        participants_b = t.get('participantsB') or {}
                        if required and len(participants_b) >= required:
                            try:
                                await _start_tournament_race(session, base, tid)
                            except Exception as e:
                                print(f"Ошибка safety-net запуска турнира {tid}: {e}")
                        elif now_ms >= t.get('matchingDeadline', 0):
                            try:
                                await _expire_matching_window(session, base, tid)
                            except Exception as e:
                                print(f"Ошибка отката окна ожидания турнира {tid}: {e}")
                    elif t.get('status') == 'running' and now_ms >= t.get('matchEndsAt', 0):
                        try:
                            await _settle_tournament(session, base, tid)
                        except Exception as e:
                            print(f"Ошибка подведения итогов турнира {tid}: {e}")
        except Exception as e:
            print(f"Ошибка фоновой проверки турниров: {e}")
        await asyncio.sleep(60)


async def settle_clan_month(month_key):
    """
    Подводит итоги «Клана месяца» за month_key (YYYY-MM, МСК): клан с наибольшим опытом
    за месяц, каждому подходящему участнику — CLAN_MONTH_REWARD_STARS звёзд (выплата
    вручную админом, как в турнирах — список уходит админу и в группу поддержки).
    Идемпотентно: результат пишется в clan_month_results/{month_key} один раз (ETag).
    """
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    res_url = f"{base}/clan_month_results/{month_key}.json{FB_AUTH}"
    async with aiohttp.ClientSession() as session:
        async with session.get(res_url, headers={"X-Firebase-ETag": "true"}) as resp:
            etag = resp.headers.get("ETag")
            existing = await resp.json()
        if existing:
            return existing
        async with session.get(f"{base}/clan_xp.json{FB_AUTH}") as resp:
            all_xp = await resp.json()
        best_id, best_xp = None, 0.0
        if isinstance(all_xp, dict):
            for cid, d in all_xp.items():
                v = float(((d or {}).get('months') or {}).get(month_key) or 0) if isinstance(d, dict) else 0.0
                if v > best_xp:
                    best_id, best_xp = cid, v
        clan_data = None
        if best_id:
            async with session.get(f"{base}/clans/{best_id}.json{FB_AUTH}") as resp:
                clan_data = await resp.json()
        now_ms = int(time_module.time() * 1000)
        if not isinstance(clan_data, dict):
            result = {'none': True, 'settledAt': now_ms}
        else:
            stats = (all_xp.get(best_id) or {}).get('members') or {}
            winners, others = [], []
            for mpid, m in (clan_data.get('members') or {}).items():
                if not isinstance(m, dict):
                    continue
                m_xp = float(((stats.get(mpid) or {}).get('months') or {}).get(month_key) or 0)
                row = {'pid': mpid, 'userId': m.get('userId'), 'name': m.get('name', ''),
                       'username': m.get('username', ''), 'xp': round(m_xp, 1)}
                if _clan_month_time_ok(m.get('joinedAt'), month_key) and m_xp >= CLAN_MONTH_MIN_XP:
                    row['stars'] = CLAN_MONTH_REWARD_STARS
                    winners.append(row)
                else:
                    others.append(row)
            result = {'clanId': best_id, 'name': clan_data.get('name', ''), 'xp': round(best_xp, 1),
                      'winners': winners, 'others': others, 'settledAt': now_ms}
        headers = {"If-Match": etag} if etag else {}
        async with session.put(res_url, json=result, headers=headers) as put_resp:
            if put_resp.status != 200 and put_resp.status != 204:
                return None  # 412 — параллельно уже подвёл другой вызов
        if result.get('none'):
            return result

        name, winners = result['name'], result['winners']
        lines = [f"— {_tour_payer_label(w)} — {CLAN_MONTH_REWARD_STARS}⭐ ({w['xp']} XP)" for w in winners]
        text = (f"🏆 Клан месяца {month_key}: «{name}» ({result['xp']} XP).\n"
                + (f"Выплатить по {CLAN_MONTH_REWARD_STARS}⭐:\n" + "\n".join(lines) if lines else "Подходящих участников нет — выплачивать некому."))
        if ADMIN_ID:
            try:
                await bot.send_message(ADMIN_ID, text)
            except Exception:
                pass
        for w in winners:
            await notify_star_payout(_uid_of(w, w.get('pid')), _tour_payer_label(w), CLAN_MONTH_REWARD_STARS,
                                     f"«Клан месяца» {month_key} — «{name}»")
        total_stars = CLAN_MONTH_REWARD_STARS * len(winners)
        if total_stars:
            await log_finance('expense', 'clan_month', total_stars * STAR_TO_USD,
                              note=f"Клан месяца {month_key} — «{name}» ({len(winners)} чел. × {CLAN_MONTH_REWARD_STARS}⭐)",
                              stars=total_stars, session=session)
        for row, won in [(w, True) for w in winners] + [(o, False) for o in result['others']]:
            if not row.get('userId'):
                continue
            try:
                if await _player_lang(session, base, row['pid']) == 'en':
                    msg = (f"🏆 Your clan «{name}» is the Clan of the Month! You'll get {CLAN_MONTH_REWARD_STARS}⭐ — wait for the stars from the admin."
                           if won else
                           f"🏆 Your clan «{name}» is the Clan of the Month! To get the {CLAN_MONTH_REWARD_STARS}⭐ reward you needed {CLAN_MONTH_MIN_XP} XP of your own and {CLAN_MONTH_MIN_DAYS} days in the clan.")
                else:
                    msg = (f"🏆 Твой клан «{name}» — Клан месяца! Тебе начислят {CLAN_MONTH_REWARD_STARS}⭐ — жди звёзды от администратора."
                           if won else
                           f"🏆 Твой клан «{name}» — Клан месяца! Для награды {CLAN_MONTH_REWARD_STARS}⭐ нужно было самому принести {CLAN_MONTH_MIN_XP} XP и быть в клане {CLAN_MONTH_MIN_DAYS} дней.")
                await bot.send_message(int(row['userId']), msg)
            except Exception:
                pass
        return result


async def clan_month_loop():
    """Раз в 10 минут проверяет, подведён ли «Клан месяца» за прошлый месяц (МСК)."""
    while True:
        try:
            now_ms = int(time_module.time() * 1000)
            start_ms, _ = _msk_month_bounds_ms(_msk_month_key(now_ms))
            await settle_clan_month(_msk_month_key(start_ms - 1))
        except Exception as e:
            print(f"Ошибка clan_month_loop: {e}")
        await asyncio.sleep(600)


async def vote_loop():
    """
    Фоновая задача — раз в минуту проверяет /vote/current: если голосование активно и
    endsAt уже прошёл, финализирует его (status -> finished) и шлёт итог админу с
    разбивкой по вариантам. Игроки узнают через баннер в игре (он просто пропадает,
    раз status != 'active') — объявлять ли результат публично через /broadcast решает
    сам Саша уже по факту, а не автоматически.
    """
    while True:
        try:
            import aiohttp
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            now_ms = int(time_module.time() * 1000)
            async with aiohttp.ClientSession() as session:
                current = await _vote_get_current(session, base)
                if isinstance(current, dict) and current.get('id') and current.get('status') == 'active' \
                        and now_ms >= current.get('endsAt', 0):
                    vote_id = current['id']
                    options = current.get('optionsRu', {})
                    counts, total = await _vote_tally(session, base, vote_id, options, fresh=True)
                    await session.patch(
                        f"{base}/vote/current.json{FB_AUTH}",
                        json={'status': 'finished', 'finishedAt': now_ms}
                    )
                    lines = [
                        f"🗳️ <b>Голосование завершено:</b> {current.get('titleRu', '')}",
                        f"Всего голосов: {total}", ""
                    ]
                    for key, label in options.items():
                        c = counts.get(key, 0)
                        pct = (c / total * 100) if total else 0
                        lines.append(f"{label}: {c} ({pct:.1f}%)")
                    if ADMIN_ID:
                        try:
                            await bot.send_message(ADMIN_ID, "\n".join(lines), parse_mode="HTML")
                        except Exception as e:
                            print(f"Не удалось отправить итог голосования админу: {e}")
        except Exception as e:
            print(f"Ошибка фоновой проверки голосования: {e}")
        await asyncio.sleep(60)


async def weekly_tournament_loop():
    """
    Фоновая задача — раз в минуту проверяет /tournament: если он active и endsAt уже
    прошёл, подводит итоги сама (_settle_weekly_tournament) — см. подробности там же.
    """
    while True:
        try:
            import aiohttp
            base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
            now_ms = int(time_module.time() * 1000)
            async with aiohttp.ClientSession() as session:
                # Каждую минуту читаем только active/endsAt (несколько байт), а весь узел с
                # baseline всех игроков (~110 КБ) — лишь когда пора подводить итоги. Раньше
                # он скачивался целиком раз в минуту: ~160 МБ трафика Firebase в сутки.
                async with session.get(f"{base}/tournament/active.json{FB_AUTH}") as resp:
                    active = await resp.json()
                async with session.get(f"{base}/tournament/endsAt.json{FB_AUTH}") as resp:
                    ends_at = await resp.json() or 0
                if active and now_ms >= ends_at:
                    async with session.get(f"{base}/tournament.json{FB_AUTH}") as resp:
                        t = await resp.json()
                else:
                    t = None
                if isinstance(t, dict) and t.get('active') and now_ms >= t.get('endsAt', 0):
                    try:
                        await _settle_weekly_tournament(session, base, t)
                    except Exception as e:
                        print(f"Ошибка подведения итогов турнира недели: {e}")
        except Exception as e:
            print(f"Ошибка фоновой проверки турнира недели: {e}")
        await asyncio.sleep(60)


async def unlimited_energy_load():
    """При старте бота подтягивает config/unlimited_energy_ids в UNLIMITED_ENERGY_USER_IDS
    (мутируем существующее множество, не переприсваиваем — иначе уже импортированные
    копии имени в других функциях продолжили бы смотреть на старый пустой set)."""
    import aiohttp
    base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/config/unlimited_energy_ids.json{FB_AUTH}") as r:
                data = await r.json()
        if isinstance(data, dict):
            UNLIMITED_ENERGY_USER_IDS.clear()
            UNLIMITED_ENERGY_USER_IDS.update(int(uid) for uid in data.keys() if str(uid).isdigit())
    except Exception as e:
        print(f"[unlimited_energy] load: {e}")


async def main():
    try:
        import aiohttp
        base = "https://fishfarm-3a4f8-default-rtdb.firebaseio.com"
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/big_fishing/current.json{FB_AUTH}") as resp:
                bf = await resp.json()
        if isinstance(bf, dict):
            status = bf.get('status', 'none')
            _bf_cache_set(status, (bf.get('participants') or {}).keys() if status == 'active' else [], bf.get('number'))
            # Число мест поменяли (BIG_FISHING_MAX_SLOTS) — идущий набор показывает игрокам новое число.
            if status == 'recruiting' and bf.get('maxSlots') != BIG_FISHING_MAX_SLOTS:
                async with aiohttp.ClientSession() as session:
                    await session.patch(f"{base}/big_fishing/current.json{FB_AUTH}", json={'maxSlots': BIG_FISHING_MAX_SLOTS})
    except Exception as e:
        print(f"Не удалось загрузить big_fishing/current при старте, _BF_CACHE остаётся 'none': {e}")

    # До приёма запросов: разовый перенос уровней кланов под правило битв (иначе клан 3+ уровня
    # на секунды «терял» бы уровень). Дальше — одно чтение флага.
    await clan_battle_gate_migrate()
    await clan_battle_gate_v2_migrate()
    await verified_seed_migrate()
    await unlimited_energy_load()
    _spawn_bg(broadcast_resume_on_start())
    await ads_stats_load()
    _spawn_bg(ads_stats_saver_loop())

    app = web.Application()
    app.router.add_post('/invoice', create_invoice)
    app.router.add_options('/invoice', create_invoice)
    app.router.add_post('/referral_market_list', referral_market_list)
    app.router.add_options('/referral_market_list', referral_market_list)
    app.router.add_post('/social_tasks_list', social_tasks_list)
    app.router.add_options('/social_tasks_list', social_tasks_list)
    app.router.add_post('/tournament_top', tournament_top)
    app.router.add_options('/tournament_top', tournament_top)
    app.router.add_post('/claim_social_task', claim_social_task)
    app.router.add_options('/claim_social_task', claim_social_task)
    app.router.add_post('/lottery_spin', lottery_spin)
    app.router.add_options('/lottery_spin', lottery_spin)
    app.router.add_post('/weather_check', weather_check)
    app.router.add_get('/rare_fish', rare_fish_handler)
    app.router.add_options('/rare_fish', rare_fish_handler)
    app.router.add_options('/weather_check', weather_check)
    app.router.add_post('/refill_energy_ad', refill_energy_ad)
    app.router.add_options('/refill_energy_ad', refill_energy_ad)
    app.router.add_post('/sync', sync_state)
    app.router.add_options('/sync', sync_state)
    app.router.add_post('/actions', process_actions)
    app.router.add_options('/actions', process_actions)
    app.router.add_post('/reset_progress', reset_progress)
    app.router.add_options('/reset_progress', reset_progress)
    app.router.add_post('/clan_status', clan_status)
    app.router.add_post('/badges', badges_list)
    app.router.add_options('/badges', badges_list)
    app.router.add_post('/link_wallet', link_wallet)
    app.router.add_options('/link_wallet', link_wallet)
    app.router.add_options('/clan_status', clan_status)
    app.router.add_post('/clan_claim', clan_claim)
    app.router.add_options('/clan_claim', clan_claim)
    app.router.add_post('/clan_transfer_captain', clan_transfer_captain)
    app.router.add_options('/clan_transfer_captain', clan_transfer_captain)
    app.router.add_post('/clan_create', clan_create)
    app.router.add_options('/clan_create', clan_create)
    app.router.add_post('/clan_referrals', clan_referrals)
    app.router.add_options('/clan_referrals', clan_referrals)
    app.router.add_post('/clan_search_players', clan_search_players)
    app.router.add_options('/clan_search_players', clan_search_players)
    app.router.add_post('/clan_invite', clan_invite)
    app.router.add_options('/clan_invite', clan_invite)
    app.router.add_post('/clan_invite_respond', clan_invite_respond)
    app.router.add_options('/clan_invite_respond', clan_invite_respond)
    app.router.add_post('/clan_top', clan_top)
    app.router.add_options('/clan_top', clan_top)
    app.router.add_post('/clan_join_request', clan_join_request)
    app.router.add_post('/clan_join_cancel', clan_join_cancel)
    app.router.add_options('/clan_join_cancel', clan_join_cancel)
    app.router.add_options('/clan_join_request', clan_join_request)
    app.router.add_post('/clan_join_request_respond', clan_join_request_respond)
    app.router.add_options('/clan_join_request_respond', clan_join_request_respond)
    app.router.add_post('/clan_kick', clan_kick)
    app.router.add_options('/clan_kick', clan_kick)
    app.router.add_post('/clan_leave', clan_leave)
    app.router.add_options('/clan_leave', clan_leave)
    app.router.add_post('/clan_disband', clan_disband)
    app.router.add_options('/clan_disband', clan_disband)
    app.router.add_post('/clan_tournament_fix', clan_tournament_fix)
    app.router.add_options('/clan_tournament_fix', clan_tournament_fix)
    app.router.add_post('/clan_tournaments_mine', clan_tournaments_mine)
    app.router.add_options('/clan_tournaments_mine', clan_tournaments_mine)
    app.router.add_post('/clan_tournaments_open', clan_tournaments_open)
    app.router.add_options('/clan_tournaments_open', clan_tournaments_open)
    app.router.add_post('/vote_status', vote_status)
    app.router.add_options('/vote_status', vote_status)
    app.router.add_post('/vote_cast', vote_cast)
    app.router.add_options('/vote_cast', vote_cast)
    app.router.add_get('/health', health)
    app.router.add_get('/adsgram_reward/{secret}', adsgram_reward)
    app.router.add_get('/online_count', online_count)
    app.router.add_post('/clear_pending_boosts', clear_pending_boosts)
    app.router.add_options('/clear_pending_boosts', clear_pending_boosts)
    app.router.add_post('/clear_pending_knives', clear_pending_knives)
    app.router.add_options('/clear_pending_knives', clear_pending_knives)
    app.router.add_options('/online_count', online_count)
    app.router.add_get('/api/check', partner_check)

    if PUBLIC_URL:
        # Webhook-режим: Telegram сам присылает апдейты на наш URL —
        # никакого long-polling, а значит и никакого TelegramConflictError
        # при пересечении старого и нового контейнера во время деплоя.
        webhook_url = f"{PUBLIC_URL}{WEBHOOK_PATH}"
        SimpleRequestHandler(dispatcher=dp, bot=bot, secret_token=WEBHOOK_SECRET).register(app, path=WEBHOOK_PATH)
        setup_application(app, dp, bot=bot)

        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, '0.0.0.0', PORT).start()
        print(f"API запущен на порту {PORT}")

        # Одна попытка с таймаутом 10с — мало: если Telegram/сеть на старте чуть притормозили
        # (например, несколько деплоев подряд за пару минут), webhook молча не ставился, и
        # бот оставался "живым", но глухим ко всем командам до СЛЕДУЮЩЕГО перезапуска — никакого
        # фолбэка на long-polling тут нет (19.11, реальный случай — Саша не мог достучаться
        # даже до /broadcaststop). Несколько попыток подряд вместо одной.
        for _wh_attempt in range(5):
            try:
                await bot.set_webhook(webhook_url, secret_token=WEBHOOK_SECRET, drop_pending_updates=True, request_timeout=10)
                print(f"Webhook установлен: {webhook_url}")
                break
            except Exception as e:
                print(f"Не удалось установить webhook (попытка {_wh_attempt + 1}/5): {e}")
                if _wh_attempt < 4:
                    await asyncio.sleep(3)

        print("Бот запущен!")
        asyncio.create_task(price_regeneration_loop())
        asyncio.create_task(clan_tournament_loop())
        asyncio.create_task(inactive_cleanup_loop())
        asyncio.create_task(vote_loop())
        asyncio.create_task(big_fishing_loop())
        asyncio.create_task(weekly_tournament_loop())
        asyncio.create_task(clan_month_loop())
        asyncio.create_task(clan_fish_flush_loop())
        # Держим процесс живым — всю работу делает aiohttp-сервер выше. При остановке
        # (Railway шлёт SIGTERM на каждом деплое) успеваем сбросить буфер опыта за улов.
        import signal
        stop = asyncio.Event()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                asyncio.get_running_loop().add_signal_handler(sig, stop.set)
            except (NotImplementedError, RuntimeError):
                pass
        await stop.wait()
        try:
            await asyncio.wait_for(flush_clan_fish_xp(), timeout=8)
        except Exception as e:
            print(f"Не удалось сбросить опыт за улов при остановке: {e}")
    else:
        # Фолбэк на polling, если PUBLIC_URL не задан (например, при локальном тестировании)
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, '0.0.0.0', PORT).start()
        print(f"API запущен на порту {PORT}")
        try:
            await bot.delete_webhook(drop_pending_updates=True, request_timeout=10)
        except Exception as e:
            print(f"delete_webhook не удался, продолжаем без него: {e}")
        print("Бот запущен! (PUBLIC_URL не задан — используется polling)")
        asyncio.create_task(price_regeneration_loop())
        asyncio.create_task(clan_tournament_loop())
        asyncio.create_task(inactive_cleanup_loop())
        asyncio.create_task(vote_loop())
        asyncio.create_task(big_fishing_loop())
        asyncio.create_task(weekly_tournament_loop())
        asyncio.create_task(clan_month_loop())
        asyncio.create_task(clan_fish_flush_loop())
        await dp.start_polling(bot)

if __name__ == "__main__":
    asyncio.run(main())
