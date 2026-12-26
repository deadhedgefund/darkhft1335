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

# ==============================================================================
# ЕДИНЫЙ БОТ: 1335 (SMASH 1D + EMA20) + P5 (RIDE PUMP 1D + EMA30) | РИСК 2.5%
# ==============================================================================
TELEGRAM_TOKEN = os.environ.get('TELEGRAM_TOKEN')
CHAT_ID = str(os.environ.get('CHAT_ID', '')).strip()

EXCHANGE_ORDER = ['okx', 'bybit']             # OKX первым (защита от 403 в GitHub Actions), Bybit резерв
FALLBACK_EXCHANGES = ['gate', 'kucoinfutures']  # резервный подхват монет, которых нет на OKX (напр. XMR)
CLOSE_HOUR_UTC = 19                           # 19:00 UTC = 22:00 МСК (закрытие 24ч-свечи)

# Общие настройки портфеля (1 счёт, 1 монета = 1 позиция)
RISK_PCT = 2.5                                # рабочий риск на сделку (%)
MAX_TOTAL_SLOTS = 10                          # общий лимит одновременных позиций
MAX_1335_SLOTS = 5                            # макс. слотов под 1335
MAX_P5_SLOTS = 8                              # макс. слотов под P5
MAX_HOLD_DAYS = 45                            # аварийный таймаут для обеих стратегий
MAX_SIGNAL_AGE_MIN = 180                      # допускаем задержку запуска GitHub Actions до 3 часов
WAIT_DEPOSIT_SEC = 180                        # ждём ввод депозита до 3 минут
NOTIFY_NO_SIGNALS = False                     # молчать, если новых сигналов нет

# Параметры 1335
EMA_TREND_LEN = 50                            # фильтр тренда для обеих стратегий
EMA_SLOPE_DAYS = 5                            # наклон EMA50 для 1335
EMA_EXIT_1335 = 20                            # выход 1335: EMA20
MIN_RISK_1335 = 0.015                         # мин. стоп 1335 = 1.5%

# Параметры P5 (Ride Pump, LONG-ONLY)
P5_RET_MIN = 0.10                             # дневной рост >= +10%
P5_HI_LEN = 20                                # закрытие выше хая последних 20 дней
EMA_EXIT_P5 = 30                              # выход P5: EMA30
P5_MIN_RISK = 0.02                            # мин. стоп P5 = 2.0%
P5_MAX_RISK = 0.30                            # макс. стоп P5 = 30.0%

STATE_FILE = 'state.json'
H1_MS = 60 * 60 * 1000
D1_MS = 24 * 60 * 60 * 1000
TARGET_H1_BARS = 2400                         # ~100 дней H1 истории для прогрева EMA50 и HI20
MIN_DAILY_BARS = 65                           # минимум закрытых 24ч-свечей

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
    """Метка времени последнего закрытия 24ч-свечи (19:00 UTC = 22:00 МСК)."""
    off_ms = CLOSE_HOUR_UTC * H1_MS
    shifted = now_ms - off_ms
    return (shifted // D1_MS) * D1_MS + off_ms


def safe_leverage(rk_pct):
    """Безопасное изолированное плечо, чтобы ликвидация была ~в 2 раза дальше стопа."""
    if rk_pct <= 0:
        return 3
    return max(2, min(10, int(50.0 / rk_pct)))


def is_pepe_1x_label(swap_label):
    """True для OKX PEPE/USDT (на Bybit цена ×1000 как 1000PEPE/USDT)."""
    return swap_label.upper().startswith('PEPE/')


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


def get_fallback_exchange(fb_pool, name):
    """Лениво подключает резервную биржу только если на основной нет нужной монеты."""
    if name in fb_pool:
        return fb_pool[name]
    try:
        cls = getattr(ccxt, name)
        ex = cls({
            'enableRateLimit': True,
            'options': {'defaultType': 'swap'},
            'timeout': 20000,
        })
        markets = ex.load_markets()
        print(f"🔄 Подключён резерв: {name.upper()} USDT-SWAP ({len(markets)} рынков)")
        fb_pool[name] = (ex, markets)
        return fb_pool[name]
    except Exception as e:
        print(f"⚠️ Резерв {name.upper()} недоступен: {e}")
        fb_pool[name] = None
        return None


def resolve_swap_symbol(ticker, markets):
    """Ищет только линейный USDT-перпетуал (поддерживает 1000PEPE и аналоги)."""
    base = ticker.split('/')[0]
    for cand in (f"{base}/USDT:USDT", f"1000{base}/USDT:USDT"):
        m = markets.get(cand)
        if m and m.get('active', True) and m.get('swap') and m.get('linear'):
            return cand
    return None


def find_coin_source(ticker, primary_name, primary_ex, primary_markets, fb_pool):
    """Возвращает (ex_name, ex_obj, swap_symbol) с основной биржи или с резерва (gate / kucoinfutures)."""
    swap_sym = resolve_swap_symbol(ticker, primary_markets)
    if swap_sym:
        return primary_name, primary_ex, swap_sym
    for fb_name in FALLBACK_EXCHANGES:
        if fb_name == primary_name:
            continue
        pair = get_fallback_exchange(fb_pool, fb_name)
        if not pair:
            continue
        fb_ex, fb_markets = pair
        fb_sym = resolve_swap_symbol(ticker, fb_markets)
        if fb_sym:
            return fb_name, fb_ex, fb_sym
    return None, None, None


def fetch_daily_22msk(exchange, ex_name, swap_symbol, close_boundary_ms):
    limit_map = {'bybit': 1000, 'gate': 500, 'kucoinfutures': 200, 'okx': 100}
    limit = limit_map.get(ex_name, 100)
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

    d24['E20'] = d24['C'].ewm(span=EMA_EXIT_1335, adjust=False).mean()
    d24['E30'] = d24['C'].ewm(span=EMA_EXIT_P5, adjust=False).mean()
    d24['E50'] = d24['C'].ewm(span=EMA_TREND_LEN, adjust=False).mean()
    d24['HI20'] = d24['H'].shift(1).rolling(P5_HI_LEN).max()
    d24['R1'] = d24['C'].pct_change(1)
    return d24.reset_index(drop=True)


# ---------- СОСТОЯНИЕ ----------
def load_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, 'r', encoding='utf-8') as f:
                st = json.load(f)
                st.setdefault('trades', [])
                st.setdefault('stats', {'n': 0, 'win': 0, 'be': 0, 'loss': 0, 'timeout': 0, 'total_r': 0.0})
                st.setdefault('by_ticker', {})
                st.setdefault('by_strat', {})
                st.setdefault('seen_signals', [])
                st.setdefault('deposit', 0.0)
                st.setdefault('tg_offset', 0)
                st.setdefault('pending_calcs', [])
                return st
        except Exception as e:
            print(f"⚠️ {STATE_FILE} повреждён: {e}")
    return {
        'trades': [],
        'stats': {'n': 0, 'win': 0, 'be': 0, 'loss': 0, 'timeout': 0, 'total_r': 0.0},
        'by_ticker': {},
        'by_strat': {},
        'seen_signals': [],
        'deposit': 0.0,
        'tg_offset': 0,
        'pending_calcs': [],
    }


def save_state(state):
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    cutoff = now_ms - 14 * D1_MS
    state['seen_signals'] = [s for s in state.get('seen_signals', []) if s.get('ts', 0) > cutoff]
    state['pending_calcs'] = [p for p in state.get('pending_calcs', []) if (now_ms - p.get('ts', 0)) <= 2 * H1_MS]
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


def calc_qty_text(dep, risk_pct, calcs):
    risk_usd = dep * (risk_pct / 100.0)
    lines = [f"💼 Депозит: <b>${dep:,.2f}</b> | Риск ({risk_pct:g}%): <b>${risk_usd:.2f}</b>\n"]
    for c in calcs:
        qty = risk_usd / c['risk']
        notional = qty * c['entry']
        lev = c['lev']
        margin = notional / lev
        st_tag = c.get('strat', '1335')
        block = (
            f"📦 <b>[{st_tag}] {c['coin']}</b>: <code>{fmt_qty(qty)}</code> {c['coin']}\n"
            f"   Объём: ~<b>${notional:,.1f}</b> | Плечо (Изол.): <b>{lev}x</b> (маржа ~${margin:,.1f})"
        )
        if c.get('bybit_1000'):
            block += (
                f"\n   ↳ <b>Bybit 1000PEPE:</b> <code>{fmt_qty(qty / 1000.0)}</code> 1000PEPE "
                f"(объём $ и маржа те же)"
            )
        lines.append(block)
    return "\n".join(lines)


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


def slot_counts(trades):
    n13 = sum(1 for tr in trades if tr.get('strat', '1335') == '1335')
    np5 = sum(1 for tr in trades if tr.get('strat', '1335') == 'P5')
    return n13, np5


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
                    open_rows = []
                    for tr in state['trades']:
                        st_tag = tr.get('strat', '1335')
                        ma_lbl = 'EMA30' if st_tag == 'P5' else 'EMA20'
                        ma_val = tr.get('last_exit_ma', tr.get('last_e20', tr['stop']))
                        open_rows.append(
                            f"• <b>[{st_tag}] {tr['swap_label']}</b> {tr['direction']} | "
                            f"вход <code>{fmt_price(tr['entry'])}</code> | "
                            f"SL <code>{fmt_price(tr['stop'])}</code> | "
                            f"{ma_lbl} <code>{fmt_price(ma_val)}</code> "
                            f"({fmt_days(tr['days_held'])})"
                        )
                    open_lines = "\n".join(open_rows)
                else:
                    open_lines = "нет"
                n13, np5 = slot_counts(state['trades'])
                dep_str = f"${state['deposit']:,.2f}" if state.get('deposit', 0) > 0 else "вводится вручную"
                send_telegram(
                    f"ℹ️ <b>1335 (EMA20) + P5 (EMA30) | 1D 22:00 МСК</b>\n"
                    f"💼 Депозит: <b>{dep_str}</b> | Риск: <b>{RISK_PCT:g}%</b>\n"
                    f"🎰 Слоты: <b>{len(state['trades'])}/{MAX_TOTAL_SLOTS}</b> "
                    f"(1335: {n13}/{MAX_1335_SLOTS} | P5: {np5}/{MAX_P5_SLOTS})\n\n"
                    f"📂 <b>В работе:</b>\n{open_lines}\n\n{stats_line(state)}"
                )
                continue

            val = extract_deposit_number(text)
            if val is not None:
                state['deposit'] = round(val, 2)
                pcalcs = [p for p in state.get('pending_calcs', []) if (now_ms - p.get('ts', 0)) <= 2 * H1_MS]
                if pcalcs:
                    send_telegram(calc_qty_text(state['deposit'], RISK_PCT, pcalcs))
                    state['pending_calcs'] = []
                else:
                    send_telegram(f"✅ Депозит запомнен: <b>${state['deposit']:,.2f}</b> (риск {RISK_PCT:g}% = ${state['deposit']*RISK_PCT/100:.2f})")
                save_state(state)
    except Exception as e:
        print(f"⚠️ Ошибка чтения команд TG: {e}")


def wait_for_deposit_reply(state, calcs, wait_sec=WAIT_DEPOSIT_SEC):
    deadline = time.time() + wait_sec
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates"
    print(f"⏳ Ждём ввод депозита ({wait_sec} сек)...")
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
                    send_telegram(calc_qty_text(state['deposit'], RISK_PCT, calcs))
                    state['pending_calcs'] = []
                    save_state(state)
                    return True
        except Exception:
            time.sleep(1)
    print("⌛ Ответ не пришёл за отведённое время.")
    return False


def update_ticker_stats(state, label, strat, r):
    bt = state.setdefault('by_ticker', {})
    row = bt.setdefault(label, {'n': 0, 'pos': 0, 'be': 0, 'loss': 0, 'total_r': 0.0})
    row['n'] += 1
    row['total_r'] = round(row['total_r'] + r, 2)
    if r > 0: row['pos'] += 1
    elif r == 0: row['be'] += 1
    else: row['loss'] += 1

    bs = state.setdefault('by_strat', {})
    srow = bs.setdefault(strat, {'n': 0, 'win': 0, 'loss': 0, 'total_r': 0.0})
    srow['n'] += 1
    srow['total_r'] = round(srow['total_r'] + r, 2)
    if r > 0: srow['win'] += 1
    elif r < 0: srow['loss'] += 1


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

    bs = state.get('by_strat', {})
    strat_parts = []
    for st_k in ('1335', 'P5'):
        sr = bs.get(st_k)
        if sr and sr['n'] > 0:
            strat_parts.append(f"{st_k}: {sr['n']} сд ({sr['total_r']:+.2f}R)")
    strat_txt = f"\n📌 По стратегиям: {' | '.join(strat_parts)}" if strat_parts else ""
    return f"<pre>{chr(10).join(lines)}</pre>\n💰 Суммарно: <b>{s['total_r']:+.2f}R</b> | EV: {ev:+.2f}R{strat_txt}"


# ---------- СОПРОВОЖДЕНИЕ ОТКРЫТЫХ СДЕЛОК (1335 -> EMA20, P5 -> EMA30) ----------
def update_open_trades(state, exchange, ex_name, markets, close_boundary_ms, d24_cache, fb_pool):
    still_open = []
    for tr in state['trades']:
        try:
            st_tag = tr.get('strat', '1335')
            ma_col = 'E30' if st_tag == 'P5' else 'E20'
            ma_lbl = 'EMA30' if st_tag == 'P5' else 'EMA20'

            src_name, src_ex, swap_sym = find_coin_source(tr['ticker'], ex_name, exchange, markets, fb_pool)
            if not swap_sym:
                still_open.append(tr); continue
            ckey = (src_name, swap_sym)
            if ckey not in d24_cache:
                d24_cache[ckey] = fetch_daily_22msk(src_ex, src_name, swap_sym, close_boundary_ms)
            df = d24_cache[ckey]
            if df is None:
                still_open.append(tr); continue

            new_bars = df[df['ts'] > tr['last_ts']].reset_index(drop=True)
            if new_bars.empty:
                still_open.append(tr); continue

            outcome = None
            for _, row in new_bars.iterrows():
                h, l, c, ma_val = float(row['H']), float(row['L']), float(row['C']), float(row[ma_col])
                tr['last_ts'] = int(row['ts'])
                tr['last_exit_ma'] = ma_val
                if st_tag == '1335':
                    tr['last_e20'] = ma_val
                tr['days_held'] = tr.get('days_held', 0) + 1

                if tr['direction'] == 'ЛОНГ':
                    if l <= tr['stop']:
                        outcome = ('LOSS', -1.0, 'стоп-лосс', tr['stop']); break
                    if c < ma_val:
                        r_val = round((c - tr['entry']) / tr['risk'], 2)
                        st = 'WIN' if r_val > 0 else ('BE' if r_val == 0 else 'LOSS')
                        outcome = (st, r_val, f"закрытие дня ниже {ma_lbl} ({fmt_price(ma_val)})", c); break
                else:
                    if h >= tr['stop']:
                        outcome = ('LOSS', -1.0, 'стоп-лосс', tr['stop']); break
                    if c > ma_val:
                        r_val = round((tr['entry'] - c) / tr['risk'], 2)
                        st = 'WIN' if r_val > 0 else ('BE' if r_val == 0 else 'LOSS')
                        outcome = (st, r_val, f"закрытие дня выше {ma_lbl} ({fmt_price(ma_val)})", c); break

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

            update_ticker_stats(state, tr['swap_label'], st_tag, r_val)
            emoji = '🏆' if r_val > 0 else ('➖' if r_val == 0 else '❌')

            if 'EMA' in reason or 'таймаут' in reason:
                pepe_exit_hint = (
                    f"\n💡 <b>Bybit 1000PEPE:</b> ~<code>{fmt_price(exit_price * 1000.0)}</code>"
                    if is_pepe_1x_label(tr['swap_label']) else ""
                )
                action_note = (
                    f"\n\n⚡ <b>Закройте позицию по цене ~<code>{fmt_price(exit_price)}</code> "
                    f"(лимит Post-Only; если за 10–15 мин не налило — по рынку)!</b>{pepe_exit_hint}"
                )
            else:
                action_note = ""

            msg = (
                f"{emoji} <b>[{st_tag}] СДЕЛКА ЗАКРЫТА: {status} {r_val:+.2f}R</b>\n\n"
                f"💰 Монета: <b>{tr['swap_label']}</b>\n"
                f"📊 Направление: <b>{tr['direction']}</b>\n\n"
                f"📍 Вход: <code>{fmt_price(tr['entry'])}</code>\n"
                f"🚪 Выход: <code>{fmt_price(exit_price)}</code>\n"
                f"🏁 Причина: {reason}\n"
                f"⏱️ В сделке: {fmt_days(tr['days_held'])}"
                f"{action_note}\n\n{stats_line(state)}"
            )
            send_telegram(msg)
            print(f"🏁 [{st_tag}] {tr['swap_label']} {tr['direction']} → {status} {r_val:+.2f}R ({reason})")
        except Exception as e:
            print(f"⚠️ Ошибка проверки {tr['ticker']}: {e}")
            still_open.append(tr)

    state['trades'] = still_open
    save_state(state)


# ---------- ГЛАВНЫЙ ЦИКЛ (ЗАПУСК 1 РАЗ В СУТКИ В 22:05 МСК) ----------
def scan_market():
    now_utc = datetime.now(timezone.utc)
    now_ms = int(now_utc.timestamp() * 1000)
    close_boundary_ms = last_closed_24h_ts(now_ms)
    print(f"🔍 [1335 (EMA20) + P5 (EMA30) | до {MAX_TOTAL_SLOTS} сл. | 1 монета = 1 поз. | Риск {RISK_PCT:g}%] {now_utc.isoformat()}")
    print(f"   Последнее закрытие 24ч-свечи: {fmt_msk(close_boundary_ms)}")

    state = load_state()
    process_telegram_commands(state)

    ex_name, exchange, markets = init_exchange()
    fb_pool = {}
    d24_cache = {}

    # 1) Сопровождаем открытые позиции (проверка SL / выход по EMA20 или EMA30)
    if state['trades']:
        print(f"📂 Открытых сделок: {len(state['trades'])}")
        update_open_trades(state, exchange, ex_name, markets, close_boundary_ms, d24_cache, fb_pool)

    # 2) Проверяем общий лимит слотов
    if len(state['trades']) >= MAX_TOTAL_SLOTS:
        print(f"⏸️ Все слоты заняты ({len(state['trades'])}/{MAX_TOTAL_SLOTS})")
        if NOTIFY_NO_SIGNALS:
            send_telegram(f"📋 Все слоты заняты ({len(state['trades'])}/{MAX_TOTAL_SLOTS}), новых входов не ищем.")
        save_state(state)
        return

    open_bases = {tr['ticker'].split('/')[0] for tr in state['trades']}
    seen_keys = {
        (s.get('strat', '1335'), s.get('ticker', '').split('/')[0], s.get('direction'), s.get('bar_ts'))
        for s in state.get('seen_signals', [])
    }

    sigs_1335 = []
    sigs_p5 = []

    print(f"📊 Сканируем {len(TICKERS)} фьючерсов ({ex_name.upper()} + резерв {'/'.join(x.upper() for x in FALLBACK_EXCHANGES)})...")
    for ticker in TICKERS:
        try:
            base_coin = ticker.split('/')[0]
            # 1 монета = максимум 1 позиция (защита от слияния на Bybit)
            if base_coin in open_bases:
                continue

            src_name, src_ex, swap_sym = find_coin_source(ticker, ex_name, exchange, markets, fb_pool)
            if not swap_sym:
                print(f"⏭️ Не найдена ни на одной бирже: {ticker}")
                continue
            if src_name != ex_name:
                print(f"🔄 {ticker}: нет на {ex_name.upper()} → берём с {src_name.upper()} ({swap_sym})")

            ckey = (src_name, swap_sym)
            if ckey not in d24_cache:
                d24_cache[ckey] = fetch_daily_22msk(src_ex, src_name, swap_sym, close_boundary_ms)
            df = d24_cache[ckey]
            if df is None or len(df) < MIN_DAILY_BARS:
                continue

            b3, b2, b1 = df.iloc[-1], df.iloc[-2], df.iloc[-3]
            bar_ts = int(b3['ts'])

            age_min = (now_ms - (bar_ts + D1_MS)) / 60000.0
            if age_min < 0 or age_min > MAX_SIGNAL_AGE_MIN:
                continue

            c3, l3 = float(b3['C']), float(b3['L'])
            e20, e30, e50 = float(b3['E20']), float(b3['E30']), float(b3['E50'])
            e50_prev = float(df.iloc[-1 - EMA_SLOPE_DAYS]['E50'])
            c2, h2, l2 = float(b2['C']), float(b2['H']), float(b2['L'])
            h1, l1 = float(b1['H']), float(b1['L'])
            swap_label = swap_sym.replace(':USDT', '')

            # --- 1) ПРОВЕРКА 1335 (Smash + Reclaim + наклон EMA50 5д -> выход EMA20) ---
            if c2 < l1 and c3 > h2 and c3 > e50 and e50 > e50_prev:
                if ('1335', base_coin, 'ЛОНГ', bar_ts) not in seen_keys:
                    rk = c3 - l2
                    if rk > 0 and (rk / c3) >= MIN_RISK_1335:
                        sigs_1335.append({
                            'strat': '1335', 'ticker': ticker, 'base_coin': base_coin, 'swap_label': swap_label,
                            'src_ex': src_name, 'direction': 'ЛОНГ',
                            'entry': c3, 'stop': l2, 'risk': rk, 'exit_ma': e20,
                            'bar_ts': bar_ts, 'rk_pct': rk / c3 * 100.0, 'imp_pct': 0.0,
                        })
            elif c2 > h1 and c3 < l2 and c3 < e50 and e50 < e50_prev:
                if ('1335', base_coin, 'ШОРТ', bar_ts) not in seen_keys:
                    rk = h2 - c3
                    if rk > 0 and (rk / c3) >= MIN_RISK_1335:
                        sigs_1335.append({
                            'strat': '1335', 'ticker': ticker, 'base_coin': base_coin, 'swap_label': swap_label,
                            'src_ex': src_name, 'direction': 'ШОРТ',
                            'entry': c3, 'stop': h2, 'risk': rk, 'exit_ma': e20,
                            'bar_ts': bar_ts, 'rk_pct': rk / c3 * 100.0, 'imp_pct': 0.0,
                        })

            # --- 2) ПРОВЕРКА P5 (Ride Pump: рост >= +10%, закрытие > HI20, C > EMA50 -> выход EMA30) ---
            r1 = b3['R1']
            hi20 = b3['HI20']
            if pd.notna(r1) and pd.notna(hi20):
                r1 = float(r1); hi20 = float(hi20)
                if r1 >= P5_RET_MIN and c3 > hi20 and c3 > e50:
                    if ('P5', base_coin, 'ЛОНГ', bar_ts) not in seen_keys:
                        rk = c3 - l3
                        rkp = rk / c3 if c3 > 0 else 0.0
                        if P5_MIN_RISK <= rkp <= P5_MAX_RISK:
                            sigs_p5.append({
                                'strat': 'P5', 'ticker': ticker, 'base_coin': base_coin, 'swap_label': swap_label,
                                'src_ex': src_name, 'direction': 'ЛОНГ',
                                'entry': c3, 'stop': l3, 'risk': rk, 'exit_ma': e30,
                                'bar_ts': bar_ts, 'rk_pct': rkp * 100.0, 'imp_pct': r1 * 100.0,
                            })
        except Exception as e:
            print(f"❌ Ошибка {ticker}: {e}")

    # Приоритеты: 1335 (узкий стоп) первыми, потом P5 (самый сильный % импульса)
    sigs_1335.sort(key=lambda s: s['rk_pct'])
    sigs_p5.sort(key=lambda s: -s['imp_pct'])

    calcs_batch = []
    for sig in sigs_1335 + sigs_p5:
        n13, np5 = slot_counts(state['trades'])
        if len(state['trades']) >= MAX_TOTAL_SLOTS:
            print(f"⏭️ Пропуск [{sig['strat']}] {sig['swap_label']}: общий лимит {MAX_TOTAL_SLOTS} слотов")
            break
        if sig['strat'] == '1335' and n13 >= MAX_1335_SLOTS:
            print(f"⏭️ Пропуск [1335] {sig['swap_label']}: лимит 1335 ({MAX_1335_SLOTS} сл.)")
            continue
        if sig['strat'] == 'P5' and np5 >= MAX_P5_SLOTS:
            print(f"⏭️ Пропуск [P5] {sig['swap_label']}: лимит P5 ({MAX_P5_SLOTS} сл.)")
            continue
        if sig['base_coin'] in open_bases:
            print(f"⏭️ Пропуск [{sig['strat']}] {sig['swap_label']}: монета уже занята другой сделкой")
            continue

        coin_label = sig['swap_label'].split('/')[0]
        rec_lev = safe_leverage(sig['rk_pct'])
        bybit_1000 = is_pepe_1x_label(sig['swap_label'])
        ma_lbl = 'EMA30' if sig['strat'] == 'P5' else 'EMA20'

        # СРАЗУ ЗАПИСЫВАЕМ В STATE ДО ОТПРАВКИ В TG (защита от дублей)
        tr_obj = {
            'strat': sig['strat'],
            'ticker': sig['ticker'],
            'swap_label': sig['swap_label'],
            'direction': sig['direction'],
            'entry': sig['entry'],
            'stop': sig['stop'],
            'last_exit_ma': sig['exit_ma'],
            'risk': sig['risk'],
            'open_ts': sig['bar_ts'],
            'last_ts': sig['bar_ts'],
            'days_held': 0,
        }
        if sig['strat'] == '1335':
            tr_obj['last_e20'] = sig['exit_ma']
        state['trades'].append(tr_obj)

        state.setdefault('seen_signals', []).append({
            'strat': sig['strat'],
            'ticker': sig['ticker'],
            'direction': sig['direction'],
            'bar_ts': sig['bar_ts'],
            'ts': now_ms,
        })
        open_bases.add(sig['base_coin'])
        seen_keys.add((sig['strat'], sig['base_coin'], sig['direction'], sig['bar_ts']))

        calcs_batch.append({
            'strat': sig['strat'], 'entry': sig['entry'], 'risk': sig['risk'],
            'coin': coin_label, 'lev': rec_lev, 'bybit_1000': bybit_1000, 'ts': now_ms
        })

        if sig['strat'] == 'P5':
            hdr = f"🚀 <b>[P5 · выход {ma_lbl}]</b> (импульс +{sig['imp_pct']:.1f}%)"
        else:
            hdr = f"📊 <b>[1335 · выход {ma_lbl}]</b>"

        extra_lines = []
        if sig['src_ex'] != ex_name:
            extra_lines.append(f"🔄 Свечи: {sig['src_ex'].upper()}")
        if bybit_1000:
            extra_lines.append(
                f"💡 <b>Bybit 1000PEPE:</b> вход ~<code>{fmt_price(sig['entry'] * 1000.0)}</code> | "
                f"стоп ~<code>{fmt_price(sig['stop'] * 1000.0)}</code> (цена ×1000, монеты ÷1000)"
            )
        extra_block = ("\n" + "\n".join(extra_lines)) if extra_lines else ""

        msg = (
            f"{hdr}\n"
            f"💰 Монета: <b>{sig['swap_label']}</b>\n"
            f"📊 Направление: <b>{sig['direction']}</b>\n\n"
            f"📍 Вход: <code>{fmt_price(sig['entry'])}</code>\n"
            f"🛑 Стоп: <code>{fmt_price(sig['stop'])}</code>\n"
            f"🎯 Выход: по {ma_lbl} (ожидается){extra_block}"
        )
        send_telegram(msg)

    save_state(state)

    if calcs_batch:
        state['pending_calcs'] = calcs_batch
        save_state(state)
        send_telegram(f"💵 Введите размер вашего депозита (риск {RISK_PCT:g}%):")
        wait_for_deposit_reply(state, calcs_batch, WAIT_DEPOSIT_SEC)
    else:
        print("📭 Новых сигналов нет")

    save_state(state)
    n13, np5 = slot_counts(state['trades'])
    print(f"💾 Готово | В работе: {len(state['trades'])}/{MAX_TOTAL_SLOTS} (1335: {n13}, P5: {np5}) | "
          f"Закрыто: {state['stats']['n']} | Итог: {state['stats']['total_r']:+.2f}R")


if __name__ == '__main__':
    if not TELEGRAM_TOKEN or not CHAT_ID:
        print("❌ TELEGRAM_TOKEN или CHAT_ID не заданы в Secrets!")
        sys.exit(1)
    scan_market()
