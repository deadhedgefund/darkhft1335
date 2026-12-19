import ccxt
import pandas as pd
import numpy as np
import requests
import os
import sys
import json
import time
import re
from datetime import datetime, timezone

# === НАСТРОЙКИ СТРАТЕГИИ (H1 KELTNER 2.5 | МАКС 1 | ПАУЗА 24Ч | 85,997$) ===
TELEGRAM_TOKEN = os.environ.get('TELEGRAM_TOKEN')
CHAT_ID = os.environ.get('CHAT_ID')

EMA_PERIOD = 20
ATR_PERIOD = 14
KC_MULT = 2.5               # ширина канала Кельтнера = EMA20 +- 2.5 * ATR
PULLBACK_ATR = 0.2          # лимитка на микро-откат 0.2 ATR от закрытия часа
STOP_ATR = 2.0              # начальный стоп 2.0 ATR от закрытия часа
TRAIL_ATR = 3.0             # трейлинг 3.0 ATR от лучшего хая/лоя
LIMIT_WAIT_BARS = 12        # макс. жизнь лимитки: 12 часов
LIMIT_CANCEL_AWAY_R = 1.5   # отмена лимитки, если цена ушла > 1.5R без нас
MIN_RISK_PCT = 0.003        # мин. риск 0.3%
MAX_HOLD_BARS = 180         # макс. удержание ~7.5 суток
MAX_CONCURRENT = 1          # макс. 1 открытая сделка/ордер одновременно
PAUSE_AFTER_LOSSES = 2      # пауза после N убыточных сделок подряд
PAUSE_HOURS = 24            # длительность паузы в часах
TRAIL_NOTIFY_STEP_R = 0.30  # шаг уведомления о подтяжке стопа (в R)

DEFAULT_DEPOSIT_USD = 1000.0
DEFAULT_RISK_PCT = 2.5      # ровно 2.5% риска на сделку (под результат 85,997$)
WAIT_DEPOSIT_SEC = 60       # ждём прямой ответ 60 сек; если напишете позже — ответит в ближайшем запуске

STATE_FILE = 'state.json'
H1_MS = 60 * 60 * 1000
H4_MS = 4 * 60 * 60 * 1000

TESTED_TICKERS = [
    'BTC/USDT', 'ETH/USDT', 'SOL/USDT', 'XRP/USDT',
    'ADA/USDT', 'DOGE/USDT', 'AVAX/USDT', 'LINK/USDT',
    'HYPE/USDT', 'UNI/USDT', 'SUI/USDT', 'NEAR/USDT',
    'PEPE/USDT', 'WLD/USDT', 'ZEC/USDT',
]


def fmt_price(price):
    if price < 0.01:
        return f"{price:.8f}"
    if price < 1:
        return f"{price:.6f}"
    if price < 100:
        return f"{price:.4f}"
    return f"{price:.2f}"


def fmt_qty(qty):
    if qty >= 100:
        return f"{qty:,.0f}".replace(",", " ")
    if qty >= 1:
        return f"{qty:.2f}"
    return f"{qty:.4f}"


def fmt_hours(n):
    n = int(n)
    if 11 <= (n % 100) <= 14:
        word = "часов"
    elif n % 10 == 1:
        word = "час"
    elif n % 10 in (2, 3, 4):
        word = "часа"
    else:
        word = "часов"
    return f"{n} {word}"


def fmt_msk(ts_ms):
    return datetime.fromtimestamp(ts_ms / 1000 + 3 * 3600, tz=timezone.utc).strftime('%d.%m %H:%M МСК')


def resolve_okx_symbol(ticker, markets):
    """Ищет тикер на споте OKX; если его там нет, пробует бессрочный swap (:USDT)."""
    m = markets.get(ticker)
    if m and m.get('active', True):
        return ticker
    swap_ticker = f"{ticker}:USDT"
    m_swap = markets.get(swap_ticker)
    if m_swap and m_swap.get('active', True):
        return swap_ticker
    return None


# ---------- СОСТОЯНИЕ ----------
def load_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE) as f:
                st = json.load(f)
                st.setdefault('trades', [])
                st.setdefault('stats', {'n': 0, 'win': 0, 'be': 0, 'loss': 0, 'timeout': 0, 'miss': 0, 'total_r': 0.0})
                st.setdefault('seen_signals', [])
                st.setdefault('consec_losses', 0)
                st.setdefault('pause_until_ts', 0)
                st.setdefault('deposit', DEFAULT_DEPOSIT_USD)
                st.setdefault('risk_pct', DEFAULT_RISK_PCT)
                st.setdefault('tg_offset', 0)
                st.setdefault('pending_calc', None)
                return st
        except Exception as e:
            print(f"⚠️ {STATE_FILE} повреждён: {e}")
    return {
        'trades': [],
        'stats': {'n': 0, 'win': 0, 'be': 0, 'loss': 0, 'timeout': 0, 'miss': 0, 'total_r': 0.0},
        'seen_signals': [],
        'consec_losses': 0,
        'pause_until_ts': 0,
        'deposit': DEFAULT_DEPOSIT_USD,
        'risk_pct': DEFAULT_RISK_PCT,
        'tg_offset': 0,
        'pending_calc': None,
    }


def save_state(state):
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    cutoff = now_ms - 3 * 86400000
    state['seen_signals'] = [s for s in state.get('seen_signals', []) if s.get('ts', 0) > cutoff]

    with open(STATE_FILE, 'w') as f:
        json.dump(state, f, ensure_ascii=False, indent=1)


# ---------- TELEGRAM, РАСЧЁТ ПОЗИЦИИ И СТАТИСТИКА ----------
def send_telegram(message):
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    payload = {'chat_id': CHAT_ID, 'text': message, 'parse_mode': 'HTML'}
    try:
        r = requests.post(url, json=payload, timeout=10)
        if r.status_code == 200:
            print("✅ Отправлено в Telegram")
        else:
            print(f"❌ Telegram вернул {r.status_code}: {r.text}")
    except Exception as e:
        print(f"❌ Ошибка Telegram: {e}")


def calc_qty_text(dep, risk_pct, sig_risk, coin_name):
    risk_usd = dep * (risk_pct / 100.0)
    qty = risk_usd / sig_risk
    return f"📦 Размер вашей позиции составляет — <b>{fmt_qty(qty)} {coin_name}</b>"


def process_telegram_commands(state):
    """Читает входящие сообщения и команды (/risk, /status или просто число депозита)."""
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates"
    params = {'offset': state.get('tg_offset', 0), 'timeout': 0}
    try:
        r = requests.get(url, params=params, timeout=10)
        if r.status_code != 200:
            return
        data = r.json()
        if not data.get('ok'):
            return

        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        for upd in data.get('result', []):
            state['tg_offset'] = max(state.get('tg_offset', 0), upd['update_id'] + 1)
            msg = upd.get('message')
            if not msg or str(msg.get('chat', {}).get('id', '')) != str(CHAT_ID):
                continue

            text = (msg.get('text') or '').strip().lower()
            if not text:
                continue

            m_num = re.fullmatch(r'(?:(?:/?dep(?:o|osit)?|деп(?:о|озит)?)\s+)?(\d+(?:[.,]\d+)?)', text)
            m_risk = re.fullmatch(r'(?:/?risk|риск)\s+(\d+(?:[.,]\d+)?)%?', text)

            if m_num:
                val = float(m_num.group(1).replace(',', '.'))
                if val >= 10:
                    state['deposit'] = round(val, 2)
                    pcalc = state.get('pending_calc')
                    if pcalc and (now_ms - pcalc.get('ts', 0)) <= LIMIT_WAIT_BARS * 3600 * 1000:
                        send_telegram(calc_qty_text(state['deposit'], state.get('risk_pct', DEFAULT_RISK_PCT), pcalc['risk'], pcalc['coin']))
                    else:
                        send_telegram(f"✅ Депозит сохранён: <b>${state['deposit']:,.2f}</b> (риск {state['risk_pct']:g}%)")
            elif m_risk:
                val = float(m_risk.group(1).replace(',', '.'))
                if 0.1 <= val <= 10.0:
                    state['risk_pct'] = round(val, 2)
                    send_telegram(f"✅ Риск обновлён: <b>{state['risk_pct']:g}%</b>")
            elif text in ('/status', 'status', 'статус', '/start', '/help'):
                pause_str = f"⏸️ Пауза до {fmt_msk(state['pause_until_ts'])}" if now_ms < state.get('pause_until_ts', 0) else "🟢 Активен"
                open_str = f"{state['trades'][0]['ticker']} {state['trades'][0]['direction']}" if state['trades'] else "нет"
                send_telegram(
                    f"ℹ️ <b>Статус бота</b>: {pause_str}\n"
                    f"💼 Депозит: <b>${state['deposit']:,.2f}</b> | Риск: <b>{state['risk_pct']:g}%</b>\n"
                    f"📂 Открытая сделка: {open_str}"
                )
    except Exception as e:
        print(f"⚠️ Ошибка чтения команд TG: {e}")


def wait_for_deposit_reply(state, calc_info, wait_sec=WAIT_DEPOSIT_SEC):
    """Ждёт ответ прямо сейчас (до 60 сек) и отвечает моментально."""
    deadline = time.time() + wait_sec
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates"
    print(f"⏳ Ждём прямой ответ с депозитом ({wait_sec} сек)...")

    while time.time() < deadline:
        rem = int(deadline - time.time())
        if rem <= 0:
            break
        poll_timeout = min(5, rem)
        try:
            r = requests.get(
                url,
                params={'offset': state.get('tg_offset', 0), 'timeout': poll_timeout},
                timeout=poll_timeout + 5,
            )
            if r.status_code != 200:
                time.sleep(1)
                continue
            data = r.json()
            if not data.get('ok'):
                time.sleep(1)
                continue

            for upd in data.get('result', []):
                state['tg_offset'] = max(state.get('tg_offset', 0), upd['update_id'] + 1)
                msg = upd.get('message')
                if not msg or str(msg.get('chat', {}).get('id', '')) != str(CHAT_ID):
                    continue

                text = (msg.get('text') or '').strip().lower()
                m_num = re.fullmatch(r'(?:(?:/?dep(?:o|osit)?|деп(?:о|озит)?)\s+)?(\d+(?:[.,]\d+)?)', text)
                if m_num:
                    val = float(m_num.group(1).replace(',', '.'))
                    if val >= 10:
                        state['deposit'] = round(val, 2)
                        send_telegram(calc_qty_text(state['deposit'], state.get('risk_pct', DEFAULT_RISK_PCT), calc_info['risk'], calc_info['coin']))
                        print(f"📦 Моментально отправлен расчёт позиции для депо ${state['deposit']}")
                        return True
        except Exception as e:
            print(f"⚠️ Ошибка ожидания депозита: {e}")
            time.sleep(1)

    print("⌛ Прямой ответ не поступил. Если напишете позже — бот ответит в ближайшем запуске.")
    return False


def update_ticker_stats(state, ticker, status, r):
    bt = state.setdefault('by_ticker', {})
    row = bt.setdefault(ticker, {'n': 0, 'pos': 0, 'win': 0, 'be': 0, 'loss': 0, 'total_r': 0.0})
    row['n'] += 1
    row['total_r'] = round(row['total_r'] + r, 2)
    if r > 0:
        row['pos'] += 1
    elif r == 0:
        row['be'] += 1
    else:
        row['loss'] += 1
    if status == 'WIN':
        row['win'] += 1


def stats_line(state):
    s = state['stats']
    if s['n'] == 0:
        return "📊 Статистика: закрытых сделок пока нет"

    bt = state.get('by_ticker', {})
    header = f"{'Монета':<6} {'Сд':>2} {'+':>2} {'BE':>2} {'-':>2} {'WR%':>4} {'Итог':>8}"
    sep = "-" * len(header)
    lines = [header, sep]

    sum_pos = sum_win = 0
    for k in sorted(bt.keys()):
        row = bt[k]
        if row['n'] == 0:
            continue
        label = k.replace('/USDT', '')[:6]
        wr = round(row['pos'] / row['n'] * 100)
        lines.append(
            f"{label:<6} {row['n']:>2} {row['pos']:>2} {row['be']:>2} {row['loss']:>2} {wr:>3}% {row['total_r']:>+7.2f}R"
        )
        sum_pos += row['pos']
        sum_win += row['win']

    lines.append(sep)
    tot_pos = sum_pos + max(0, s['win'] - sum_win)
    tot_loss = max(0, s['n'] - tot_pos - s['be'])
    tot_wr = round(tot_pos / s['n'] * 100) if s['n'] > 0 else 0
    lines.append(
        f"{'ИТОГО':<6} {s['n']:>2} {tot_pos:>2} {s['be']:>2} {tot_loss:>2} {tot_wr:>3}% {s['total_r']:>+7.2f}R"
    )

    ev = s['total_r'] / s['n'] if s['n'] > 0 else 0.0
    table_str = "\n".join(lines)
    return (f"<pre>{table_str}</pre>\n"
            f"💰 Суммарно: {s['total_r']:+.2f}R | EV: {ev:+.2f}R")


# ---------- ДАННЫЕ И ИНДИКАТОРЫ ----------
def fetch_h1_with_indicators(exchange, ohlcv_symbol):
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    current_h1_open = (now_ms // H1_MS) * H1_MS

    candles = exchange.fetch_ohlcv(ohlcv_symbol, '1h', limit=150)
    if not candles:
        return None
    df = pd.DataFrame(candles, columns=['ts', 'O', 'H', 'L', 'C', 'V'])
    df = df[df['ts'] < current_h1_open].sort_values('ts').reset_index(drop=True)
    if len(df) < 50:
        return None

    tr = pd.concat([
        df['H'] - df['L'],
        (df['H'] - df['C'].shift(1)).abs(),
        (df['L'] - df['C'].shift(1)).abs(),
    ], axis=1).max(axis=1)
    df['ATR'] = tr.rolling(ATR_PERIOD).mean()
    df['EMA20'] = df['C'].ewm(span=EMA_PERIOD, adjust=False).mean()
    df['KC_UP'] = df['EMA20'] + KC_MULT * df['ATR']
    df['KC_DN'] = df['EMA20'] - KC_MULT * df['ATR']
    return df.dropna().reset_index(drop=True)


def fetch_h4_trend(exchange, ohlcv_symbol):
    """Возвращает ('UP' / 'DOWN') строго по последнему закрытому H4 бару."""
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    current_h4_open = (now_ms // H4_MS) * H4_MS

    candles = exchange.fetch_ohlcv(ohlcv_symbol, '4h', limit=100)
    if not candles:
        return None
    df = pd.DataFrame(candles, columns=['ts', 'O', 'H', 'L', 'C', 'V'])
    df = df[df['ts'] < current_h4_open].sort_values('ts').reset_index(drop=True)
    if len(df) < 50:
        return None
    ema20 = float(df['C'].ewm(span=20, adjust=False).mean().iloc[-1])
    ema50 = float(df['C'].ewm(span=50, adjust=False).mean().iloc[-1])
    return ('UP' if ema20 > ema50 else 'DOWN', ema20, ema50)


# ---------- УЧЁТ ОТКРЫТЫХ СДЕЛОК (ЛИМИТНИК + ТРЕЙЛИНГ) ----------
def update_open_trades(state, exchange, markets):
    still_open = []
    h1_cache = {}

    for tr in state['trades']:
        try:
            ohlcv_symbol = tr.get('ohlcv_symbol') or resolve_okx_symbol(tr['ticker'], markets)
            if not ohlcv_symbol:
                still_open.append(tr)
                continue

            if ohlcv_symbol not in h1_cache:
                h1_cache[ohlcv_symbol] = fetch_h1_with_indicators(exchange, ohlcv_symbol)
            df = h1_cache[ohlcv_symbol]

            if df is None:
                still_open.append(tr)
                continue

            new_bars = df[df['ts'] > tr['last_ts']].reset_index(drop=True)
            if new_bars.empty:
                still_open.append(tr)
                continue

            trail_mult = tr.get('trail_atr', TRAIL_ATR)
            outcome = None

            for _, row in new_bars.iterrows():
                h, l, c, atr = float(row['H']), float(row['L']), float(row['C']), float(row['ATR'])
                tr['last_ts'] = int(row['ts'])

                if not tr.get('active', False):
                    tr['wait_bars'] = tr.get('wait_bars', 0) + 1

                    if tr['direction'] == 'ЛОНГ':
                        if l <= tr['entry']:
                            tr['active'] = True
                            if l <= tr['stop']:
                                outcome = ('LOSS', -1.0, 'стоп в свече активации', tr['stop'])
                                break
                        else:
                            away_r = (h - tr['entry']) / tr['risk']
                            tr['max_away_r'] = max(tr.get('max_away_r', 0.0), away_r)
                            if tr['max_away_r'] >= LIMIT_CANCEL_AWAY_R:
                                outcome = ('MISS', 0.0, f'цена ушла >{LIMIT_CANCEL_AWAY_R:g}R без нас', None)
                                break
                            if tr['wait_bars'] >= LIMIT_WAIT_BARS:
                                outcome = ('MISS', 0.0, f'цена не откатила до лимитника за {fmt_hours(LIMIT_WAIT_BARS)}', None)
                                break
                    else:
                        if h >= tr['entry']:
                            tr['active'] = True
                            if h >= tr['stop']:
                                outcome = ('LOSS', -1.0, 'стоп в свече активации', tr['stop'])
                                break
                        else:
                            away_r = (tr['entry'] - l) / tr['risk']
                            tr['max_away_r'] = max(tr.get('max_away_r', 0.0), away_r)
                            if tr['max_away_r'] >= LIMIT_CANCEL_AWAY_R:
                                outcome = ('MISS', 0.0, f'цена ушла >{LIMIT_CANCEL_AWAY_R:g}R без нас', None)
                                break
                            if tr['wait_bars'] >= LIMIT_WAIT_BARS:
                                outcome = ('MISS', 0.0, f'цена не откатила до лимитника за {fmt_hours(LIMIT_WAIT_BARS)}', None)
                                break

                    if not tr.get('active', False):
                        continue

                tr['bars_held'] = tr.get('bars_held', 0) + 1

                if tr['direction'] == 'ЛОНГ':
                    if l <= tr['stop']:
                        r_val = round((tr['stop'] - tr['entry']) / tr['risk'], 2)
                        status = 'WIN' if r_val > 0 else ('BE' if r_val == 0 else 'LOSS')
                        reason = f"трейлинг-стоп ({r_val:+.2f}R)" if r_val >= 0 else "стоп-лосс"
                        outcome = (status, r_val, reason, tr['stop'])
                        break
                    tr['best'] = max(tr['best'], h)
                    tr['stop'] = max(tr['stop'], tr['best'] - trail_mult * atr)
                else:
                    if h >= tr['stop']:
                        r_val = round((tr['entry'] - tr['stop']) / tr['risk'], 2)
                        status = 'WIN' if r_val > 0 else ('BE' if r_val == 0 else 'LOSS')
                        reason = f"трейлинг-стоп ({r_val:+.2f}R)" if r_val >= 0 else "стоп-лосс"
                        outcome = (status, r_val, reason, tr['stop'])
                        break
                    tr['best'] = min(tr['best'], l)
                    tr['stop'] = min(tr['stop'], tr['best'] + trail_mult * atr)

                if tr['bars_held'] >= MAX_HOLD_BARS:
                    r_val = round(((c - tr['entry']) / tr['risk'] if tr['direction'] == 'ЛОНГ' else (tr['entry'] - c) / tr['risk']), 2)
                    status = 'WIN' if r_val > 0 else ('BE' if r_val == 0 else 'LOSS')
                    outcome = ('TIMEOUT', r_val, f"таймаут H1 ({r_val:+.2f}R)", c)
                    break

            if outcome is None:
                if tr.get('active', False):
                    notified_stop = tr.get('notified_stop', tr['stop'])
                    if tr['direction'] == 'ЛОНГ':
                        step_r = (tr['stop'] - notified_stop) / tr['risk']
                    else:
                        step_r = (notified_stop - tr['stop']) / tr['risk']

                    if step_r >= TRAIL_NOTIFY_STEP_R:
                        tr['notified_stop'] = tr['stop']
                        msg_trail = f"""🔄 <b>ПЕРЕНЕСТИ СТОП</b>

💰 Монета: <b>{tr['ticker']}</b>
📊 Направление: <b>{tr['direction']}</b>
📍 Вход: {fmt_price(tr['entry'])}
🛡️ <b>Перенести стоп на:</b> {fmt_price(tr['stop'])}
⏱️ В сделке: {fmt_hours(tr['bars_held'])}"""
                        send_telegram(msg_trail)
                        print(f"🔄 Trail {tr['ticker']} {tr['direction']} → стоп {fmt_price(tr['stop'])}")

                still_open.append(tr)
                continue

            status, r, reason, exit_price = outcome
            s = state['stats']
            state['pending_calc'] = None

            if status == 'MISS':
                s['miss'] = s.get('miss', 0) + 1
                msg = f"""⏸️ <b>ПРОМАХ: лимитник не исполнился</b>

💰 Монета: <b>{tr['ticker']}</b>
📊 Направление: <b>{tr['direction']}</b>
📍 Ордер на откат: {fmt_price(tr['entry'])}
🏁 Причина: {reason}
💵 Убытка нет

{stats_line(state)}"""
            else:
                s['n'] += 1
                s['total_r'] = round(s['total_r'] + r, 2)
                if status == 'TIMEOUT':
                    s['timeout'] += 1
                    if r > 0: s['win'] += 1
                    elif r == 0: s['be'] += 1
                    else: s['loss'] += 1
                else:
                    key = 'win' if status == 'WIN' else 'be' if status == 'BE' else 'loss'
                    s[key] += 1

                pause_note = ""
                if r <= 0:
                    state['consec_losses'] = state.get('consec_losses', 0) + 1
                    if state['consec_losses'] >= PAUSE_AFTER_LOSSES:
                        pause_until = tr['last_ts'] + H1_MS + PAUSE_HOURS * 3600 * 1000
                        state['pause_until_ts'] = pause_until
                        state['consec_losses'] = 0
                        pause_note = f"\n\n⏸️ <b>2 стопа подряд: пауза {PAUSE_HOURS} ч до {fmt_msk(pause_until)}</b>"
                else:
                    state['consec_losses'] = 0

                update_ticker_stats(state, tr['ticker'], status if r > 0 else ('BE' if r == 0 else 'LOSS'), r)
                emoji = '🏆' if r > 0 else ('➖' if r == 0 else '❌')
                title_st = f"{status} {r:+.2f}R"
                bars_open = tr.get('bars_held', 0)

                msg = f"""{emoji} <b>СДЕЛКА ЗАКРЫТА: {title_st}</b>

💰 Монета: <b>{tr['ticker']}</b>
📊 Направление: <b>{tr['direction']}</b>
📍 Вход: {fmt_price(tr['entry'])}
🚪 Выход: {fmt_price(exit_price)}
🏁 Причина: {reason}
⏱️ В сделке: {fmt_hours(bars_open)}

{stats_line(state)}{pause_note}"""

            send_telegram(msg)
            print(f"🏁 {tr['ticker']} {tr['direction']} → {status} {r:+.2f}R ({reason})")

        except Exception as e:
            print(f"⚠️ Ошибка проверки {tr['ticker']}: {e}")
            still_open.append(tr)

    state['trades'] = still_open


# ---------- ГЛАВНЫЙ ЦИКЛ ----------
def scan_market():
    now_utc = datetime.now(timezone.utc)
    now_ms = int(now_utc.timestamp() * 1000)
    print(f"🔍 [CRYPTO H1 Keltner {KC_MULT} | Макс {MAX_CONCURRENT} | Пауза {PAUSE_HOURS}ч] {now_utc.isoformat()}")
    state = load_state()

    # 0) Проверяем входящие команды (/risk, /status или ответ с депозитом)
    process_telegram_commands(state)

    exchange = ccxt.okx({'enableRateLimit': True})
    markets = exchange.load_markets()

    # 1) Сопровождаем открытые позиции
    if state['trades']:
        print(f"📂 Открытых ордеров/сделок: {len(state['trades'])}")
        update_open_trades(state, exchange, markets)

    # 2) Проверяем 24-часовую паузу после 2 стопов подряд
    pause_until = state.get('pause_until_ts', 0)
    if now_ms < pause_until:
        print(f"⏸️ Активна пауза 24ч (до {fmt_msk(pause_until)}), новые входы не ищем")
        save_state(state)
        return

    # 3) Проверяем торговое окно (08:00–00:00 МСК = 05:00–21:00 UTC)
    cur_hour_utc = now_utc.hour
    if not (5 <= cur_hour_utc <= 20 or (cur_hour_utc == 21 and now_utc.minute <= 5)):
        print(f"⏸️ Ночное время ({now_utc.strftime('%H:%M')} UTC), новые входы не ищем")
        save_state(state)
        return

    # 4) Проверяем лимит одновременных сделок
    if len(state['trades']) >= MAX_CONCURRENT:
        print(f"⏸️ В работе уже есть сделка ({len(state['trades'])}/{MAX_CONCURRENT}), новые входы пропускаем")
        save_state(state)
        return

    print(f"📊 Сканируем {len(TESTED_TICKERS)} монет...")
    open_keys = {(t['ticker'], t['direction']) for t in state['trades']}
    seen_keys = {(s['ticker'], s['direction'], s['bar_ts']) for s in state.get('seen_signals', [])}
    new_signals = []

    for ticker in TESTED_TICKERS:
        try:
            ohlcv_symbol = resolve_okx_symbol(ticker, markets)
            if not ohlcv_symbol:
                continue

            df = fetch_h1_with_indicators(exchange, ohlcv_symbol)
            if df is None or len(df) < 5:
                continue

            last = df.iloc[-1]
            prev = df.iloc[-2]
            bar_ts = int(last['ts'])

            age_min = (now_ms - (bar_ts + H1_MS)) / 60000
            if age_min > 75:
                continue

            c, atr = float(last['C']), float(last['ATR'])
            kc_up, kc_dn = float(last['KC_UP']), float(last['KC_DN'])
            prev_c = float(prev['C'])
            prev_kc_up, prev_kc_dn = float(prev['KC_UP']), float(prev['KC_DN'])

            is_bull_break = (c > kc_up and prev_c <= prev_kc_up)
            is_bear_break = (c < kc_dn and prev_c >= prev_kc_dn)

            if not (is_bull_break or is_bear_break):
                continue

            h4_info = fetch_h4_trend(exchange, ohlcv_symbol)
            if h4_info is None:
                continue
            h4_trend, _, _ = h4_info

            if is_bull_break:
                if (ticker, 'ЛОНГ', bar_ts) in seen_keys:
                    continue
                if h4_trend != 'UP':
                    print(f"   ℹ️ {ticker}: пробой вверх, но H4 тренд DOWN — отфильтровано")
                    continue

                entry = c - PULLBACK_ATR * atr
                stop = c - STOP_ATR * atr
                risk = entry - stop
                if risk > 0 and (risk / entry) >= MIN_RISK_PCT:
                    new_signals.append({
                        'ticker': ticker, 'ohlcv_symbol': ohlcv_symbol,
                        'direction': 'ЛОНГ', 'entry': entry, 'stop': stop,
                        'risk': risk, 'bar_ts': bar_ts,
                        'strength': (c - kc_up) / atr,
                    })

            elif is_bear_break:
                if (ticker, 'ШОРТ', bar_ts) in seen_keys:
                    continue
                if h4_trend != 'DOWN':
                    print(f"   ℹ️ {ticker}: пробой вниз, но H4 тренд UP — отфильтровано")
                    continue

                entry = c + PULLBACK_ATR * atr
                stop = c + STOP_ATR * atr
                risk = stop - entry
                if risk > 0 and (risk / entry) >= MIN_RISK_PCT:
                    new_signals.append({
                        'ticker': ticker, 'ohlcv_symbol': ohlcv_symbol,
                        'direction': 'ШОРТ', 'entry': entry, 'stop': stop,
                        'risk': risk, 'bar_ts': bar_ts,
                        'strength': (kc_dn - c) / atr,
                    })

        except Exception as e:
            print(f"❌ Ошибка {ticker}: {e}")

    new_signals.sort(key=lambda s: s['strength'])

    for sig in new_signals:
        if len(state['trades']) >= MAX_CONCURRENT:
            print(f"⏭️ Пропуск {sig['ticker']}: лимит {MAX_CONCURRENT} сделка")
            break
        if (sig['ticker'], sig['direction']) in open_keys:
            continue

        coin_name = sig['ticker'].split('/')[0]
        msg = f"""💰 Монета: <b>{sig['ticker']}</b>
📊 Направление: <b>{sig['direction']}</b>

📍 Вход: {fmt_price(sig['entry'])}
🛑 Стоп: {fmt_price(sig['stop'])}"""
        send_telegram(msg)

        # Сразу записываем сигнал и сохраняем на диск ДО ожидания ответа (чтобы 100% исключить дубли)
        calc_info = {'ticker': sig['ticker'], 'coin': coin_name, 'risk': sig['risk'], 'ts': now_ms}
        state['pending_calc'] = calc_info
        state['trades'].append({
            'ticker': sig['ticker'],
            'ohlcv_symbol': sig['ohlcv_symbol'],
            'direction': sig['direction'],
            'entry': sig['entry'],
            'stop': sig['stop'],
            'notified_stop': sig['stop'],
            'best': sig['entry'],
            'risk': sig['risk'],
            'trail_atr': TRAIL_ATR,
            'active': False,
            'wait_bars': 0,
            'max_away_r': 0.0,
            'open_ts': sig['bar_ts'],
            'last_ts': sig['bar_ts'],
            'bars_held': 0,
        })
        state.setdefault('seen_signals', []).append({
            'ticker': sig['ticker'],
            'direction': sig['direction'],
            'bar_ts': sig['bar_ts'],
            'ts': now_ms
        })
        open_keys.add((sig['ticker'], sig['direction']))
        save_state(state)

        send_telegram("💵 Введите размер вашего депозита:")
        wait_for_deposit_reply(state, calc_info, WAIT_DEPOSIT_SEC)

    if not new_signals:
        print("📭 Пробоев канала Кельтнера 2.5 по тренду H4 не найдено")

    save_state(state)
    print(f"💾 {STATE_FILE}: в работе {len(state['trades'])}/{MAX_CONCURRENT}, закрыто {state['stats']['n']}, суммарно {state['stats']['total_r']:+.2f}R")


if __name__ == '__main__':
    if not TELEGRAM_TOKEN or not CHAT_ID:
        print("❌ TELEGRAM_TOKEN или CHAT_ID не заданы в Secrets!")
        sys.exit(1)
    scan_market()
