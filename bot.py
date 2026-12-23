import ccxt
import pandas as pd
import requests
import os
import sys
import json
import time
import re
from datetime import datetime, timezone

# ==============================================================================
# НАСТРОЙКИ СТРАТЕГИИ: SMASH DAY (1D, 22:00 МСК) | EMA50 | ВЫХОД EMA20
# ==============================================================================
TELEGRAM_TOKEN = os.environ.get('TELEGRAM_TOKEN')
CHAT_ID = str(os.environ.get('CHAT_ID', '')).strip()

EXCHANGE_ORDER = ['okx', 'bybit']   # OKX первым (защита от 403 в GitHub Actions), Bybit резерв
CLOSE_HOUR_UTC = 19                 # 19:00 UTC = 22:00 МСК (закрытие 24ч-свечи)
EMA_TREND_LEN = 50                  # фильтр тренда: лонг выше EMA50, шорт ниже EMA50
EMA_EXIT_LEN = 20                   # выход по закрытию 24ч-свечи за EMA20
MIN_RISK_PCT = 0.015                # мин. стоп 1.5% (защита от комиссий)
MAX_HOLD_DAYS = 45                  # аварийный таймаут: 45 дней
MAX_CONCURRENT = 4                  # макс. 4 одновременных сделки (по 1 на монету)
MAX_SIGNAL_AGE_MIN = 180            # допускаем задержку запуска GitHub Actions до 3 часов

DEFAULT_DEPOSIT_USD = 650.0
RISK_PCT = 3.0                      # риск на одну сделку (%)
WAIT_DEPOSIT_SEC = 60               # сколько секунд ждать прямой ответ с депозитом
NOTIFY_NO_SIGNALS = False           # молчать, если новых сигналов нет

STATE_FILE = 'state_smash_22msk.json'
H1_MS = 60 * 60 * 1000
D1_MS = 24 * 60 * 60 * 1000
TARGET_H1_BARS = 2400               # ~100 дней H1 истории для точного прогрева EMA50
MIN_DAILY_BARS = 65                 # минимум закрытых 24ч-свечей для расчёта

TICKERS = [
    'BTC/USDT', 'ETH/USDT', 'SOL/USDT', 'XRP/USDT', 'ADA/USDT',
    'DOGE/USDT', 'AVAX/USDT', 'LINK/USDT', 'HYPE/USDT', 'UNI/USDT',
    'SUI/USDT', 'NEAR/USDT', 'PEPE/USDT', 'WLD/USDT', 'ZEC/USDT',
    'STRK/USDT', 'AAVE/USDT', 'BNB/USDT', 'ENA/USDT', 'ALGO/USDT',
    'ONDO/USDT', 'VVV/USDT', 'LTC/USDT', 'XMR/USDT', 'TAO/USDT',
]


# ---------- ФОРМАТИРОВАНИЕ ----------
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


def fmt_days(n):
    n = int(n)
    if 11 <= (n % 100) <= 14:
        word = "дней"
    elif n % 10 == 1:
        word = "день"
    elif n % 10 in (2, 3, 4):
        word = "дня"
    else:
        word = "дней"
    return f"{n} {word}"


def fmt_msk(ts_ms):
    return datetime.fromtimestamp(ts_ms / 1000 + 3 * 3600, tz=timezone.utc).strftime('%d.%m %H:%M МСК')


def last_closed_24h_ts(now_ms):
    """Метка времени последнего закрытия нашей 24ч-свечи (19:00 UTC = 22:00 МСК)."""
    off_ms = CLOSE_HOUR_UTC * H1_MS
    shifted = now_ms - off_ms
    return (shifted // D1_MS) * D1_MS + off_ms


# ---------- БИРЖА (СТРОГО USDT-ФЬЮЧЕРСЫ) ----------
def init_exchange():
    for name in EXCHANGE_ORDER:
        try:
            cls = getattr(ccxt, name)
            ex = cls({
                'enableRateLimit': True,
                'options': {'defaultType': 'swap'},
                'timeout': 20000,
            })
            markets = ex.load_markets()
            print(f"✅ Подключена биржа: {name.upper()} USDT-SWAP ({len(markets)} рынков)")
            return name, ex, markets
        except Exception as e:
            print(f"⚠️ Не удалось подключиться к {name.upper()}: {e}")
    raise RuntimeError("Не удалось подключиться ни к одной бирже (OKX / Bybit)")


def resolve_swap_symbol(ticker, markets):
    """Ищет только линейный USDT-перпетуал (поддерживает 1000PEPE и аналоги)."""
    base = ticker.split('/')[0]
    for cand in (f"{base}/USDT:USDT", f"1000{base}/USDT:USDT"):
        m = markets.get(cand)
        if m and m.get('active', True) and m.get('swap') and m.get('linear'):
            return cand
    return None


def fetch_daily_22msk(exchange, ex_name, swap_symbol, close_boundary_ms):
    """
    Скачивает ~100 дней H1-свечей, отсекает незакрытую текущую 24ч-свечу
    и пересобирает в 24ч-бары с закрытием в 19:00 UTC (22:00 МСК).
    """
    limit = 1000 if ex_name == 'bybit' else 100
    all_c = []
    cur_end = close_boundary_ms
    earliest_needed = close_boundary_ms - TARGET_H1_BARS * H1_MS

    while cur_end > earliest_needed:
        since = cur_end - limit * H1_MS
        batch = None
        for att in range(3):
            try:
                batch = exchange.fetch_ohlcv(swap_symbol, '1h', since=since, limit=limit)
                break
            except Exception:
                time.sleep(0.8 * (att + 1))
        if not batch:
            break
        all_c.extend(batch)
        oldest = int(batch[0][0])
        if oldest < cur_end:
            cur_end = oldest
        else:
            cur_end -= limit * H1_MS
        if len(batch) < max(5, limit // 4):
            break

    if not all_c:
        return None

    df = pd.DataFrame(all_c, columns=['ts', 'O', 'H', 'L', 'C', 'V'])
    df['ts'] = df['ts'].astype('int64')
    df = df[df['ts'] < close_boundary_ms].drop_duplicates('ts').sort_values('ts').reset_index(drop=True)
    if len(df) < MIN_DAILY_BARS * 20:
        return None

    df['dt'] = pd.to_datetime(df['ts'], unit='ms', utc=True)
    d24 = (
        df.set_index('dt')
        .resample('24h', offset=f'{CLOSE_HOUR_UTC}h')
        .agg(ts=('ts', 'first'), O=('O', 'first'), H=('H', 'max'),
             L=('L', 'min'), C=('C', 'last'), cnt=('C', 'count'))
        .dropna()
        .reset_index()
    )
    d24 = d24[d24['cnt'] >= 20].reset_index(drop=True)
    if len(d24) < MIN_DAILY_BARS:
        return None

    d24['E20'] = d24['C'].ewm(span=EMA_EXIT_LEN, adjust=False).mean()
    d24['E50'] = d24['C'].ewm(span=EMA_TREND_LEN, adjust=False).mean()
    return d24.dropna().reset_index(drop=True)


# ---------- СОСТОЯНИЕ ----------
def load_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, 'r', encoding='utf-8') as f:
                st = json.load(f)
                st.setdefault('trades', [])
                st.setdefault('stats', {'n': 0, 'win': 0, 'be': 0, 'loss': 0, 'timeout': 0, 'total_r': 0.0})
                st.setdefault('by_ticker', {})
                st.setdefault('seen_signals', [])
                st.setdefault('deposit', DEFAULT_DEPOSIT_USD)
                st.setdefault('tg_offset', 0)
                st.setdefault('pending_calc', None)
                return st
        except Exception as e:
            print(f"⚠️ {STATE_FILE} повреждён: {e}")
    return {
        'trades': [],
        'stats': {'n': 0, 'win': 0, 'be': 0, 'loss': 0, 'timeout': 0, 'total_r': 0.0},
        'by_ticker': {},
        'seen_signals': [],
        'deposit': DEFAULT_DEPOSIT_USD,
        'tg_offset': 0,
        'pending_calc': None,
    }


def save_state(state):
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    cutoff = now_ms - 14 * D1_MS
    state['seen_signals'] = [s for s in state.get('seen_signals', []) if s.get('ts', 0) > cutoff]
    tmp = STATE_FILE + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(state, f, ensure_ascii=False, indent=1)
    os.replace(tmp, STATE_FILE)


# ---------- TELEGRAM И РАСЧЁТ ПОЗИЦИИ ----------
def send_telegram(message):
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    payload = {'chat_id': CHAT_ID, 'text': message, 'parse_mode': 'HTML'}
    try:
        r = requests.post(url, json=payload, timeout=10)
        if r.status_code == 200:
            print("✅ Отправлено в Telegram")
        else:
            print(f"❌ Telegram {r.status_code}: {r.text}")
    except Exception as e:
        print(f"❌ Ошибка Telegram: {e}")


def calc_qty_text(dep, risk_pct, entry, sig_risk, label_coin):
    risk_usd = dep * (risk_pct / 100.0)
    qty = risk_usd / sig_risk
    notional = qty * entry
    lev = notional / dep if dep > 0 else 0.0
    return (
        f"📦 Позиция ({label_coin}): <b>{fmt_qty(qty)} {label_coin}</b>\n"
        f"💵 Объём: ~<b>${notional:,.1f}</b> (риск ${risk_usd:.2f}, плечо ~{lev:.2f}x)"
    )


def extract_deposit_number(text):
    text = text.replace('$', '').replace('usd', '').replace('usdt', '').replace(' ', '').strip()
    match = re.search(r'(\d+(?:[.,]\d+)?)', text)
    if match:
        try:
            val = float(match.group(1).replace(',', '.'))
            if val >= 5:
                return val
        except Exception:
            pass
    return None


def process_telegram_commands(state):
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates"
    try:
        r = requests.get(url, params={'offset': state.get('tg_offset', 0), 'timeout': 0}, timeout=10)
        if r.status_code != 200:
            return
        data = r.json()
        if not data.get('ok'):
            return

        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        for upd in data.get('result', []):
            state['tg_offset'] = max(state.get('tg_offset', 0), upd['update_id'] + 1)
            msg = upd.get('message')
            if not msg or str(msg.get('chat', {}).get('id', '')).strip() != CHAT_ID:
                continue
            raw_text = (msg.get('text') or '').strip()
            if not raw_text:
                continue
            text = raw_text.lower()

            if text in ('/status', 'status', 'статус', '/start', '/help'):
                if state['trades']:
                    open_lines = "\n".join(
                        f"• <b>{tr['swap_label']}</b> {tr['direction']} | "
                        f"вход <code>{fmt_price(tr['entry'])}</code> | "
                        f"SL <code>{fmt_price(tr['stop'])}</code> | "
                        f"EMA20 <code>{fmt_price(tr.get('last_e20', tr['stop']))}</code> "
                        f"({fmt_days(tr['days_held'])})"
                        for tr in state['trades']
                    )
                else:
                    open_lines = "нет"
                send_telegram(
                    f"ℹ️ <b>Smash Day 1D (22:00 МСК) | Выход EMA20</b>\n"
                    f"💼 Депозит: <b>${state['deposit']:,.2f}</b> | Риск: <b>{RISK_PCT:g}%</b> | Слоты: <b>{len(state['trades'])}/{MAX_CONCURRENT}</b>\n\n"
                    f"📂 <b>В работе:</b>\n{open_lines}\n\n{stats_line(state)}"
                )
                continue

            val = extract_deposit_number(text)
            if val is not None:
                state['deposit'] = round(val, 2)
                pcalc = state.get('pending_calc')
                if pcalc and (now_ms - pcalc.get('ts', 0)) <= D1_MS:
                    send_telegram(calc_qty_text(state['deposit'], RISK_PCT, pcalc['entry'], pcalc['risk'], pcalc['coin']))
                else:
                    send_telegram(f"✅ Депозит сохранён: <b>${state['deposit']:,.2f}</b> (риск {RISK_PCT:g}% = ${state['deposit']*RISK_PCT/100:.2f})")
    except Exception as e:
        print(f"⚠️ Ошибка чтения команд TG: {e}")


def wait_for_deposit_reply(state, calc_info, wait_sec=WAIT_DEPOSIT_SEC):
    deadline = time.time() + wait_sec
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates"
    print(f"⏳ Ждём ответ с депозитом ({wait_sec} сек)...")
    while time.time() < deadline:
        rem = int(deadline - time.time())
        if rem <= 0:
            break
        pt = min(3, rem)
        try:
            r = requests.get(url, params={'offset': state.get('tg_offset', 0), 'timeout': pt}, timeout=pt + 5)
            if r.status_code != 200:
                time.sleep(1); continue
            data = r.json()
            if not data.get('ok'):
                time.sleep(1); continue
            for upd in data.get('result', []):
                state['tg_offset'] = max(state.get('tg_offset', 0), upd['update_id'] + 1)
                msg = upd.get('message')
                if not msg or str(msg.get('chat', {}).get('id', '')).strip() != CHAT_ID:
                    continue
                val = extract_deposit_number((msg.get('text') or '').strip())
                if val is not None:
                    state['deposit'] = round(val, 2)
                    send_telegram(calc_qty_text(state['deposit'], RISK_PCT, calc_info['entry'], calc_info['risk'], calc_info['coin']))
                    save_state(state)
                    return True
        except Exception:
            time.sleep(1)
    return False


def update_ticker_stats(state, label, r):
    bt = state.setdefault('by_ticker', {})
    row = bt.setdefault(label, {'n': 0, 'pos': 0, 'be': 0, 'loss': 0, 'total_r': 0.0})
    row['n'] += 1
    row['total_r'] = round(row['total_r'] + r, 2)
    if r > 0:
        row['pos'] += 1
    elif r == 0:
        row['be'] += 1
    else:
        row['loss'] += 1


def stats_line(state):
    s = state['stats']
    if s['n'] == 0:
        return "📊 Статистика: закрытых сделок пока нет"
    bt = state.get('by_ticker', {})
    header = f"{'Монета':<8} {'Сд':>2} {'+':>2} {'-':>2} {'WR%':>4} {'Итог':>8}"
    sep = "-" * len(header)
    lines = [header, sep]
    for k in sorted(bt.keys()):
        row = bt[k]
        if row['n'] == 0: continue
        wr = round(row['pos'] / row['n'] * 100)
        lines.append(f"{k.replace('/USDT','')[:8]:<8} {row['n']:>2} {row['pos']:>2} {row['loss']:>2} {wr:>3}% {row['total_r']:>+7.2f}R")
    lines.append(sep)
    tot_wr = round(s['win'] / s['n'] * 100) if s['n'] > 0 else 0
    lines.append(f"{'ИТОГО':<8} {s['n']:>2} {s['win']:>2} {s['loss']:>2} {tot_wr:>3}% {s['total_r']:>+7.2f}R")
    ev = s['total_r'] / s['n']
    return f"<pre>{chr(10).join(lines)}</pre>\n💰 Суммарно: <b>{s['total_r']:+.2f}R</b> | EV: {ev:+.2f}R"


# ---------- СОПРОВОЖДЕНИЕ ОТКРЫТЫХ СДЕЛОК (СТОП И ВЫХОД ПО EMA20) ----------
def update_open_trades(state, exchange, ex_name, markets, close_boundary_ms, d24_cache):
    still_open = []
    for tr in state['trades']:
        try:
            swap_sym = resolve_swap_symbol(tr['ticker'], markets)
            if not swap_sym:
                still_open.append(tr); continue
            if swap_sym not in d24_cache:
                d24_cache[swap_sym] = fetch_daily_22msk(exchange, ex_name, swap_sym, close_boundary_ms)
            df = d24_cache[swap_sym]
            if df is None:
                still_open.append(tr); continue

            new_bars = df[df['ts'] > tr['last_ts']].reset_index(drop=True)
            if new_bars.empty:
                still_open.append(tr); continue

            outcome = None
            for _, row in new_bars.iterrows():
                h, l, c, e20 = float(row['H']), float(row['L']), float(row['C']), float(row['E20'])
                tr['last_ts'] = int(row['ts'])
                tr['last_e20'] = e20
                tr['days_held'] = tr.get('days_held', 0) + 1

                if tr['direction'] == 'ЛОНГ':
                    if l <= tr['stop']:
                        outcome = ('LOSS', -1.0, 'стоп-лосс', tr['stop']); break
                    if c < e20:
                        r_val = round((c - tr['entry']) / tr['risk'], 2)
                        st = 'WIN' if r_val > 0 else ('BE' if r_val == 0 else 'LOSS')
                        outcome = (st, r_val, f"закрытие дня ниже EMA20 ({fmt_price(e20)})", c); break
                else:
                    if h >= tr['stop']:
                        outcome = ('LOSS', -1.0, 'стоп-лосс', tr['stop']); break
                    if c > e20:
                        r_val = round((tr['entry'] - c) / tr['risk'], 2)
                        st = 'WIN' if r_val > 0 else ('BE' if r_val == 0 else 'LOSS')
                        outcome = (st, r_val, f"закрытие дня выше EMA20 ({fmt_price(e20)})", c); break

                if tr['days_held'] >= MAX_HOLD_DAYS:
                    r_val = round(((c - tr['entry']) / tr['risk']) if tr['direction'] == 'ЛОНГ' else ((tr['entry'] - c) / tr['risk']), 2)
                    outcome = ('TIMEOUT', r_val, f"таймаут {MAX_HOLD_DAYS} дн.", c); break

            if outcome is None:
                still_open.append(tr)
                continue

            status, r_val, reason, exit_price = outcome
            s = state['stats']
            s['n'] += 1
            s['total_r'] = round(s['total_r'] + r_val, 2)
            if status == 'TIMEOUT': s['timeout'] += 1
            if r_val > 0: s['win'] += 1
            elif r_val == 0: s['be'] += 1
            else: s['loss'] += 1

            update_ticker_stats(state, tr['swap_label'], r_val)
            emoji = '🏆' if r_val > 0 else ('➖' if r_val == 0 else '❌')

            if 'EMA20' in reason or 'таймаут' in reason:
                action_note = (
                    f"\n\n⚡ <b>Закройте позицию по цене ~<code>{fmt_price(exit_price)}</code> "
                    f"(лимит Post-Only; если за 10–15 мин не налило — по рынку)!</b>"
                )
            else:
                action_note = ""

            msg = (
                f"{emoji} <b>СДЕЛКА ЗАКРЫТА: {status} {r_val:+.2f}R</b>\n\n"
                f"💰 Монета: <b>{tr['swap_label']}</b>\n"
                f"📊 Направление: <b>{tr['direction']}</b>\n\n"
                f"📍 <b>Цена входа:</b> <code>{fmt_price(tr['entry'])}</code>\n"
                f"🚪 <b>Цена выхода:</b> <code>{fmt_price(exit_price)}</code>\n"
                f"🏁 Причина: {reason}\n"
                f"⏱️ В сделке: {fmt_days(tr['days_held'])}"
                f"{action_note}\n\n{stats_line(state)}"
            )
            send_telegram(msg)
            print(f"🏁 {tr['swap_label']} {tr['direction']} → {status} {r_val:+.2f}R ({reason})")
        except Exception as e:
            print(f"⚠️ Ошибка проверки {tr['ticker']}: {e}")
            still_open.append(tr)

    state['trades'] = still_open


# ---------- ГЛАВНЫЙ ЦИКЛ (ЗАПУСК 1 РАЗ В СУТКИ В 22:05 МСК) ----------
def scan_market():
    now_utc = datetime.now(timezone.utc)
    now_ms = int(now_utc.timestamp() * 1000)
    close_boundary_ms = last_closed_24h_ts(now_ms)
    print(f"🔍 [SMASH DAY 1D 22:00 МСК | EMA50 | ВЫХОД EMA20 | {MAX_CONCURRENT} сл. | Риск {RISK_PCT:g}%] {now_utc.isoformat()}")
    print(f"   Последнее закрытие 24ч-свечи: {fmt_msk(close_boundary_ms)}")

    state = load_state()
    process_telegram_commands(state)

    ex_name, exchange, markets = init_exchange()
    d24_cache = {}

    # 1) Сопровождаем открытые позиции (проверка SL / выход по EMA20)
    if state['trades']:
        print(f"📂 Открытых сделок: {len(state['trades'])}")
        update_open_trades(state, exchange, ex_name, markets, close_boundary_ms, d24_cache)

    # 2) Проверяем лимит слотов
    free_slots = MAX_CONCURRENT - len(state['trades'])
    if free_slots <= 0:
        print(f"⏸️ Все слоты заняты ({len(state['trades'])}/{MAX_CONCURRENT})")
        if NOTIFY_NO_SIGNALS:
            send_telegram(f"📋 <b>Проверка 22:00 МСК ({ex_name.upper()})</b>\nВсе слоты заняты ({len(state['trades'])}/{MAX_CONCURRENT}), новых входов не ищем.")
        save_state(state)
        return

    # 3) Сканируем 25 монет
    open_bases = {tr['ticker'].split('/')[0] for tr in state['trades']}
    seen_keys = {(s['ticker'], s['direction'], s['bar_ts']) for s in state.get('seen_signals', [])}
    new_signals = []

    print(f"📊 Сканируем {len(TICKERS)} фьючерсов ({ex_name.upper()})...")
    for ticker in TICKERS:
        try:
            swap_sym = resolve_swap_symbol(ticker, markets)
            if not swap_sym:
                print(f"   ⚠️ {ticker}: не найден линейный swap на {ex_name.upper()}")
                continue
            if swap_sym not in d24_cache:
                d24_cache[swap_sym] = fetch_daily_22msk(exchange, ex_name, swap_sym, close_boundary_ms)
            df = d24_cache[swap_sym]
            if df is None or len(df) < MIN_DAILY_BARS:
                continue

            b3, b2, b1 = df.iloc[-1], df.iloc[-2], df.iloc[-3]
            bar_ts = int(b3['ts'])

            # Проверяем, что свеча закрылась недавно (не старше MAX_SIGNAL_AGE_MIN минут)
            age_min = (now_ms - (bar_ts + D1_MS)) / 60000.0
            if age_min < 0 or age_min > MAX_SIGNAL_AGE_MIN:
                continue

            c3 = float(b3['C']); e50 = float(b3['E50']); e20 = float(b3['E20'])
            c2, h2, l2 = float(b2['C']), float(b2['H']), float(b2['L'])
            h1, l1 = float(b1['H']), float(b1['L'])
            swap_label = swap_sym.replace(':USDT', '')

            # ЛОНГ: бар 2 закрылся ниже Low бара 1, бар 3 закрылся выше High бара 2, и выше EMA50
            if c2 < l1 and c3 > h2 and c3 > e50:
                if (ticker, 'ЛОНГ', bar_ts) not in seen_keys and ticker.split('/')[0] not in open_bases:
                    rk = c3 - l2
                    if rk > 0 and (rk / c3) >= MIN_RISK_PCT:
                        new_signals.append({
                            'ticker': ticker, 'swap_label': swap_label, 'direction': 'ЛОНГ',
                            'entry': c3, 'stop': l2, 'risk': rk, 'e20': e20, 'e50': e50,
                            'bar_ts': bar_ts, 'rk_pct': rk / c3 * 100.0,
                        })

            # ШОРТ: бар 2 закрылся выше High бара 1, бар 3 закрылся ниже Low бара 2, и ниже EMA50
            elif c2 > h1 and c3 < l2 and c3 < e50:
                if (ticker, 'ШОРТ', bar_ts) not in seen_keys and ticker.split('/')[0] not in open_bases:
                    rk = h2 - c3
                    if rk > 0 and (rk / c3) >= MIN_RISK_PCT:
                        new_signals.append({
                            'ticker': ticker, 'swap_label': swap_label, 'direction': 'ШОРТ',
                            'entry': c3, 'stop': h2, 'risk': rk, 'e20': e20, 'e50': e50,
                            'bar_ts': bar_ts, 'rk_pct': rk / c3 * 100.0,
                        })
        except Exception as e:
            print(f"❌ Ошибка {ticker}: {e}")

    # Сортируем по компактному стопу % (меньше риска на проскальзывание)
    new_signals.sort(key=lambda s: s['rk_pct'])

    sent_count = 0
    for sig in new_signals:
        if len(state['trades']) >= MAX_CONCURRENT:
            print(f"⏭️ Пропуск {sig['swap_label']}: лимит {MAX_CONCURRENT} слота")
            break

        coin_label = sig['swap_label'].split('/')[0]
        dep = state['deposit']
        qty_block = calc_qty_text(dep, RISK_PCT, sig['entry'], sig['risk'], coin_label)

        msg = (
            f"🚀 <b>СИГНАЛ SMASH DAY (1D · {ex_name.upper()} SWAP)</b>\n\n"
            f"💰 Монета: <b>{sig['swap_label']}</b>\n"
            f"📊 Направление: <b>{sig['direction']}</b>\n\n"
            f"📍 <b>Цена входа (лимит Post-Only):</b> <code>{fmt_price(sig['entry'])}</code>\n"
            f"<i>(если за 15–60 мин не налило — вход по рынку)</i>\n"
            f"🛑 <b>Выход по стопу (Stop-Market):</b> <code>{fmt_price(sig['stop'])}</code> ({sig['rk_pct']:.2f}%)\n"
            f"🎯 <b>Выход по EMA20 (сейчас ориентир):</b> <code>{fmt_price(sig['e20'])}</code>\n"
            f"<i>(фикс. тейк-профит не ставим — закрытие при закрытии 22:00 МСК за EMA20)</i>\n\n"
            f"{qty_block}\n"
            f"<i>(Если депозит изменился — ответьте числом, пересчитаю)</i>"
        )
        send_telegram(msg)

        calc_info = {'entry': sig['entry'], 'risk': sig['risk'], 'coin': coin_label, 'ts': now_ms}
        state['pending_calc'] = calc_info
        state['trades'].append({
            'ticker': sig['ticker'],
            'swap_label': sig['swap_label'],
            'direction': sig['direction'],
            'entry': sig['entry'],
            'stop': sig['stop'],
            'last_e20': sig['e20'],
            'risk': sig['risk'],
            'open_ts': sig['bar_ts'],
            'last_ts': sig['bar_ts'],
            'days_held': 0,
        })
        state.setdefault('seen_signals', []).append({
            'ticker': sig['ticker'], 'direction': sig['direction'],
            'bar_ts': sig['bar_ts'], 'ts': now_ms
        })
        open_bases.add(sig['ticker'].split('/')[0])
        save_state(state)
        sent_count += 1

        # Если сигнал 1 — подождём 60 сек ответ с новым депозитом
        if len(new_signals) == 1:
            wait_for_deposit_reply(state, calc_info, WAIT_DEPOSIT_SEC)

    if sent_count == 0 and NOTIFY_NO_SIGNALS:
        send_telegram(
            f"📭 <b>Проверка 22:00 МСК ({ex_name.upper()})</b>\n"
            f"Новых сигналов нет | В работе: <b>{len(state['trades'])}/{MAX_CONCURRENT}</b>"
        )

    save_state(state)
    print(f"💾 Готово | В работе: {len(state['trades'])}/{MAX_CONCURRENT} | Закрыто: {state['stats']['n']} | Итог: {state['stats']['total_r']:+.2f}R")


if __name__ == '__main__':
    if not TELEGRAM_TOKEN or not CHAT_ID:
        print("❌ TELEGRAM_TOKEN или CHAT_ID не заданы в Secrets!")
        sys.exit(1)
    scan_market()
