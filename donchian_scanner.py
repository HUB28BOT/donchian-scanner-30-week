import sys
from types import ModuleType

# ─── FAKE NUMBA (pandas_ta ke liye) ───────────────────────────
fake_numba = ModuleType('numba')
fake_numba.njit = lambda x=None, *args, **kwargs: x if callable(x) else lambda f: f
fake_numba.jit = fake_numba.njit
fake_numba.vectorize = lambda *args, **kwargs: lambda f: f
fake_numba.guvectorize = lambda *args, **kwargs: lambda f: f
sys.modules['numba'] = fake_numba

import os
os.environ['PANDAS_TA_NUMBA'] = '0'

import requests
import pandas as pd
import time
import threading
import pytz
from datetime import datetime, timedelta

# ============================================================
# 🔑 CONFIGURATION
# ============================================================
ACCESS_TOKEN = os.environ.get("ACCESS_TOKEN", "")
TG_TOKEN     = os.environ.get("TG_TOKEN", "")
TG_CHAT_ID   = os.environ.get("TG_CHAT_ID", "")

SCAN_INTERVAL_MIN = 10   # Har 10 minute mein scan
DONCHIAN_PERIOD   = 30   # Weekly 30-candle Donchian Channel

# ============================================================
# 📋 WATCHLIST — Full NSE F&O Universe
# ============================================================
WATCHLIST = {
    # ── NIFTY 50 ──────────────────────────────────────────────
    'NSE_EQ|INE002A01018': 'RELIANCE',
    'NSE_EQ|INE040A01034': 'HDFCBANK',
    'NSE_EQ|INE009A01021': 'INFOSYS',
    'NSE_EQ|INE467B01029': 'TCS',
    'NSE_EQ|INE030A01027': 'ICICIBANK',
    'NSE_EQ|INE062A01020': 'KOTAKBANK',
    'NSE_EQ|INE021A01026': 'AXISBANK',
    'NSE_EQ|INE155A01022': 'SBIN',
    'NSE_EQ|INE238A01034': 'BAJFINANCE',
    'NSE_EQ|INE018A01030': 'HINDUNILVR',
    'NSE_EQ|INE066A01021': 'ITC',
    'NSE_EQ|INE101A01026': 'SUNPHARMA',
    'NSE_EQ|INE081A01020': 'LT',
    'NSE_EQ|INE196A01026': 'ULTRACEMCO',
    'NSE_EQ|INE752E01010': 'TITAN',
    'NSE_EQ|INE585B01010': 'MARUTI',
    'NSE_EQ|INE242A01010': 'ONGC',
    'NSE_EQ|INE245A01021': 'NTPC',
    'NSE_EQ|INE216A01028': 'BHARTIARTL',
    'NSE_EQ|INE158A01026': 'WIPRO',
    'NSE_EQ|INE397D01024': 'HCLTECH',
    'NSE_EQ|INE001A01036': 'ADANIPORTS',
    'NSE_EQ|INE160A01022': 'POWERGRID',
    'NSE_EQ|INE233A01035': 'COALINDIA',
    'NSE_EQ|INE414G01012': 'JSWSTEEL',
    'NSE_EQ|INE692A01016': 'BAJAJFINSV',
    'NSE_EQ|INE296A01024': 'TATAMOTORS',
    'NSE_EQ|INE669C01036': 'TATASTEEL',
    'NSE_EQ|INE528G01035': 'TATACONSUM',
    'NSE_EQ|INE523B01011': 'TECHM',
    'NSE_EQ|INE117A01022': 'DIVISLAB',
    'NSE_EQ|INE326A01037': 'DRREDDY',
    'NSE_EQ|INE129A01019': 'GRASIM',
    'NSE_EQ|INE090A01021': 'HEROMOTOCO',
    'NSE_EQ|INE356A01018': 'HINDALCO',
    'NSE_EQ|INE094A01015': 'BPCL',
    'NSE_EQ|INE628A01036': 'CIPLA',
    'NSE_EQ|INE079A01024': 'EICHERMOT',
    'NSE_EQ|INE047A01021': 'BRITANNIA',
    'NSE_EQ|INE205A01025': 'M&M',
    'NSE_EQ|INE437A01024': 'APOLLOHOSP',
    'NSE_EQ|INE038A01020': 'INDUSINDBK',
    'NSE_EQ|INE059A01026': 'ASIANPAINT',
    'NSE_EQ|INE053A01029': 'BAJAJ-AUTO',
    'NSE_EQ|INE121A01024': 'SBILIFE',
    'NSE_EQ|INE271C01023': 'HDFCLIFE',
    'NSE_EQ|INE481G01011': 'ADANIENT',
    'NSE_EQ|INE070A01015': 'GAIL',
    'NSE_EQ|INE154A01025': 'IOC',
    'NSE_EQ|INE050A01018': 'BHEL',
    # ── NIFTY NEXT 50 ─────────────────────────────────────────
    'NSE_EQ|INE211A01020': 'PIDILITIND',
    'NSE_EQ|INE263A01024': 'SIEMENS',
    'NSE_EQ|INE298A01020': 'HAVELLS',
    'NSE_EQ|INE318A01026': 'ABB',
    'NSE_EQ|INE775A01035': 'GODREJCP',
    'NSE_EQ|INE112A01023': 'TATAPOWER',
    'NSE_EQ|INE463A01038': 'ZOMATO',
    'NSE_EQ|INE208A01029': 'IRCTC',
    'NSE_EQ|INE733E01010': 'INFOEDGE',
    'NSE_EQ|INE476A01014': 'MUTHOOTFIN',
    'NSE_EQ|INE522F01014': 'CHOLAFIN',
    'NSE_EQ|INE171A01029': 'DLF',
    'NSE_EQ|INE028A01039': 'AMBUJACEM',
    'NSE_EQ|INE102A01028': 'BOSCHLTD',
    'NSE_EQ|INE111A01025': 'PERSISTENT',
    'NSE_EQ|INE406A01037': 'POLYCAB',
    'NSE_EQ|INE423A01024': 'MPHASIS',
    'NSE_EQ|INE494B01023': 'FEDERALBNK',
    'NSE_EQ|INE176A01025': 'SHREECEM',
    'NSE_EQ|INE115A01026': 'NESTLEIND',
    'NSE_EQ|INE591G01017': 'IRFC',
    'NSE_EQ|INE134E01011': 'RECLTD',
    'NSE_EQ|INE647A01010': 'MCDOWELL-N',
    'NSE_EQ|INE721A01013': 'CONCOR',
    'NSE_EQ|INE306A01010': 'VOLTAS',
    'NSE_EQ|INE017A01032': 'SOLARINDS',
    'NSE_EQ|INE192A01025': 'PAYTM',
    'NSE_EQ|INE364U01010': 'NYKAA',
    'NSE_EQ|INE758T01015': 'JIOFIN',
    'NSE_EQ|INE532F01054': 'ICICIGI',
    # ── BANKING & FINANCE ─────────────────────────────────────
    'NSE_EQ|INE020B01018': 'BANKBARODA',
    'NSE_EQ|INE092T01019': 'IDFCFIRSTB',
    'NSE_EQ|INE010B01027': 'PNB',
    'NSE_EQ|INE016A01026': 'CANBK',
    'NSE_EQ|INE239A01016': 'UNIONBANK',
    'NSE_EQ|INE457A01014': 'INDIANB',
    'NSE_EQ|INE141A01014': 'CENTRALBANK',
    'NSE_EQ|INE614G01033': 'AUBANK',
    'NSE_EQ|INE029A01011': 'LICHSGFIN',
    'NSE_EQ|INE752H01013': 'L&TFH',
    'NSE_EQ|INE918I01026': 'ABCAPITAL',
    'NSE_EQ|INE572A01036': 'PFC',
    # ── IT & TECH ─────────────────────────────────────────────
    'NSE_EQ|INE039A01010': 'LTIM',
    'NSE_EQ|INE012A01025': 'COFORGE',
    'NSE_EQ|INE019A01038': 'KPITTECH',
    'NSE_EQ|INE049A01011': 'LTTS',
    'NSE_EQ|INE466L01020': 'DIXON',
    'NSE_EQ|INE683A01023': 'OFSS',
    # ── PSU & INFRA ───────────────────────────────────────────
    'NSE_EQ|INE089A01023': 'SAIL',
    'NSE_EQ|INE259A01022': 'NMDC',
    'NSE_EQ|INE603J01030': 'HUDCO',
    'NSE_EQ|INE099V01019': 'RVNL',
    'NSE_EQ|INE335Y01020': 'IREDA',
    'NSE_EQ|INE003A01024': 'HINDPETRO',
    # ── AUTO & ANCILLARY ─────────────────────────────────────
    'NSE_EQ|INE455K01017': 'MOTHERSON',
    'NSE_EQ|INE214G01026': 'TVSMOTOR',
    'NSE_EQ|INE237A01028': 'ASHOKLEY',
    'NSE_EQ|INE917I01010': 'BALKRISIND',
    'NSE_EQ|INE163A01018': 'EXIDEIND',
    # ── PHARMA ───────────────────────────────────────────────
    'NSE_EQ|INE078A01026': 'AUROPHARMA',
    'NSE_EQ|INE406T01029': 'GRANULES',
    'NSE_EQ|INE149A01033': 'IPCALAB',
    'NSE_EQ|INE213A01029': 'TORNTPHARM',
    # ── ENERGY & POWER ───────────────────────────────────────
    'NSE_EQ|INE262H01013': 'SUZLON',
    'NSE_EQ|INE123W01016': 'ADANIGREEN',
    'NSE_EQ|INE040H01021': 'CESC',
    'NSE_EQ|INE694A01020': 'TORNTPOWER',
    'NSE_EQ|INE545U01014': 'JSWENERGY',
    # ── METALS & MINING ──────────────────────────────────────
    'NSE_EQ|INE758E01017': 'NATIONALUM',
    'NSE_EQ|INE389A01011': 'HINDCOPPER',
    # ── FMCG & CONSUMER ─────────────────────────────────────
    'NSE_EQ|INE003B01033': 'DABUR',
    'NSE_EQ|INE030B01039': 'MARICO',
    'NSE_EQ|INE364C01017': 'EMAMILTD',
    'NSE_EQ|INE058A01010': 'COLPAL',
    'NSE_EQ|INE044A01036': 'SUNTV',
    # ── CEMENT & CONSTRUCTION ────────────────────────────────
    'NSE_EQ|INE070B01035': 'RAMCOCEM',
    'NSE_EQ|INE079C01026': 'JKCEMENT',
    # ── INSURANCE ────────────────────────────────────────────
    'NSE_EQ|INE247A01024': 'ICICIPRULI',
    # ── REAL ESTATE ──────────────────────────────────────────
    'NSE_EQ|INE136B01020': 'GODREJPROP',
    'NSE_EQ|INE451H01013': 'PHOENIXLTD',
    'NSE_EQ|INE417A01006': 'OBEROIRLTY',
    'NSE_EQ|INE621A01019': 'BRIGADE',
    # ── TELECOM ──────────────────────────────────────────────
    'NSE_EQ|INE737B01033': 'IDEA',
    # ── SPECIALTY ────────────────────────────────────────────
    'NSE_EQ|INE655C01011': 'PAGEIND',
    'NSE_EQ|INE361B01024': 'INDHOTEL',
    'NSE_EQ|INE195A01028': 'LALPATHLAB',
    'NSE_EQ|INE584A01023': 'METROPOLIS',
    'NSE_EQ|INE434A01013': 'MFSL',
    'NSE_EQ|INE301A01014': 'KAJARIACER',
}

# ============================================================
# 🕒 HELPERS
# ============================================================
IST = pytz.timezone("Asia/Kolkata")

def get_now_str():
    return datetime.now(IST).strftime("%d-%b %H:%M")

def is_market_hours():
    now = datetime.now(IST)
    if now.weekday() >= 5:          # Saturday/Sunday
        return False
    market_open  = now.replace(hour=9,  minute=15, second=0, microsecond=0)
    market_close = now.replace(hour=15, minute=30, second=0, microsecond=0)
    return market_open <= now <= market_close

# ============================================================
# 📨 TELEGRAM
# ============================================================
def send_telegram(msg: str):
    if not TG_TOKEN or not TG_CHAT_ID:
        print("⚠️  TG_TOKEN / TG_CHAT_ID not set")
        return
    url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
    try:
        r = requests.post(url, json={
            "chat_id": TG_CHAT_ID,
            "text": msg,
            "parse_mode": "Markdown"
        }, timeout=10)
        if not r.ok:
            print(f"  TG Error: {r.text[:200]}")
    except Exception as e:
        print(f"  TG Exception: {e}")

# ============================================================
# 📡 UPSTOX API — Weekly Candles fetch
# ============================================================
def get_weekly_candles(instrument_key: str, num_weeks: int = 60) -> pd.DataFrame | None:
    """
    Weekly candles fetch karo.
    num_weeks: kitne weeks ka data chahiye (30 period ke liye min 35+ chahiye)
    """
    headers = {
        "Authorization": f"Bearer {ACCESS_TOKEN}",
        "Accept": "application/json"
    }

    # Date range — enough weeks ka data
    to_date   = datetime.now(IST).date()
    from_date = to_date - timedelta(weeks=num_weeks + 5)

    url = (
        f"https://api.upstox.com/v2/historical-candle/"
        f"{requests.utils.quote(instrument_key, safe='')}"
        f"/week/{to_date}/{from_date}"
    )

    try:
        r = requests.get(url, headers=headers, timeout=15)
        if r.status_code == 401:
            print("  ❌ ACCESS_TOKEN expired! Renew karo.")
            return None
        if not r.ok:
            return None

        data = r.json().get("data", {}).get("candles", [])
        if not data:
            return None

        df = pd.DataFrame(data, columns=["datetime", "open", "high", "low", "close", "volume", "oi"])
        df["datetime"] = pd.to_datetime(df["datetime"])
        df = df.sort_values("datetime").reset_index(drop=True)
        df[["open","high","low","close","volume"]] = df[["open","high","low","close","volume"]].astype(float)
        return df

    except Exception as e:
        print(f"  API Err ({instrument_key}): {e}")
        return None

# ============================================================
# 📐 DONCHIAN CHANNEL LOGIC
# ============================================================
def calc_donchian(df: pd.DataFrame, period: int = 30) -> dict | None:
    """
    Weekly 30-period Donchian Channel calculate karo.
    Returns: upper (highest high), lower (lowest low), prev candle info
    """
    if len(df) < period + 2:
        return None

    # Last candle = current (incomplete) week, usse exclude karo comparison ke liye
    # prev_candle = last completed week
    prev_candle = df.iloc[-2]   # last completed candle
    curr_candle = df.iloc[-1]   # current/latest candle

    # Donchian: period ke pehle ke candles pe calculate karo (last 30 completed weeks)
    # Window = df[-period-1 : -1]  (exclude current incomplete week)
    window = df.iloc[-(period + 1):-1]

    upper = window["high"].max()   # 30-week highest high
    lower = window["low"].min()    # 30-week lowest low

    return {
        "upper": upper,
        "lower": lower,
        "prev_close": prev_candle["close"],
        "curr_close": curr_candle["close"],
        "curr_high":  curr_candle["high"],
        "curr_low":   curr_candle["low"],
        "prev_high":  prev_candle["high"],
        "prev_low":   prev_candle["low"],
    }

def check_breakout(dc: dict) -> str | None:
    """
    Breakout/breakdown check karo.
    Returns: 'BREAKOUT', 'BREAKDOWN', ya None
    """
    # BREAKOUT: Current candle ka close, 30-week upper band ke upar gaya
    if dc["curr_close"] > dc["upper"]:
        return "BREAKOUT"

    # BREAKDOWN: Current candle ka close, 30-week lower band ke neeche gaya
    if dc["curr_close"] < dc["lower"]:
        return "BREAKDOWN"

    return None

# ============================================================
# 🔍 ALREADY ALERTED — Duplicate alert avoid karo
# ============================================================
alerted_this_cycle: dict[str, str] = {}
# { instrument_key: "BREAKOUT" / "BREAKDOWN" }
# Har scan cycle ke baad reset hoga nahi — sirf jab signal change ho tab nayi alert

# ============================================================
# 🚀 MAIN SCAN FUNCTION
# ============================================================
total_scans = 0

def run_scan():
    global total_scans

    if not is_market_hours():
        print(f"[{get_now_str()}] 🔴 Market band hai — scan skip")
        return

    scan_start = time.time()
    print(f"\n{'='*50}")
    print(f"[{get_now_str()}] 🔍 Donchian Scan #{total_scans + 1} shuru...")
    print(f"{'='*50}")

    breakouts  = []   # list of dicts
    breakdowns = []

    for i, (sym, name) in enumerate(WATCHLIST.items()):
        try:
            df = get_weekly_candles(sym, num_weeks=DONCHIAN_PERIOD + 10)
            time.sleep(0.5)   # Rate limit

            if df is None or len(df) < DONCHIAN_PERIOD + 2:
                print(f"  ⚠️  {name}: Data insufficient ({len(df) if df is not None else 0} candles)")
                continue

            dc = calc_donchian(df, DONCHIAN_PERIOD)
            if dc is None:
                continue

            signal = check_breakout(dc)

            if signal:
                prev_alert = alerted_this_cycle.get(sym)

                # Sirf tab alert bhejo jab signal naya ho ya pehle se alag ho
                if prev_alert != signal:
                    entry = {
                        "name":       name,
                        "sym":        sym,
                        "signal":     signal,
                        "price":      dc["curr_close"],
                        "upper":      dc["upper"],
                        "lower":      dc["lower"],
                        "curr_high":  dc["curr_high"],
                        "curr_low":   dc["curr_low"],
                    }
                    if signal == "BREAKOUT":
                        breakouts.append(entry)
                        print(f"  🟢 BREAKOUT: {name} | Close={dc['curr_close']:.1f} > Upper={dc['upper']:.1f}")
                    else:
                        breakdowns.append(entry)
                        print(f"  🔴 BREAKDOWN: {name} | Close={dc['curr_close']:.1f} < Lower={dc['lower']:.1f}")

                    alerted_this_cycle[sym] = signal
                else:
                    print(f"  ↩️  {name}: {signal} already alerted — skip")
            else:
                # Signal clear ho gaya — reset karo taki agli baar alert mile
                if sym in alerted_this_cycle:
                    del alerted_this_cycle[sym]

            # Batch pause every 30 stocks
            if (i + 1) % 30 == 0:
                print(f"  ⏸️  Batch pause {i+1}/{len(WATCHLIST)}...")
                time.sleep(3)

        except Exception as e:
            print(f"  Err ({name}): {e}")

    elapsed = round(time.time() - scan_start)
    print(f"\n  ✅ Scan done: {elapsed}s | Breakouts: {len(breakouts)} | Breakdowns: {len(breakdowns)}")

    # ── TELEGRAM ALERTS BHEJO ─────────────────────────────────

    if not breakouts and not breakdowns:
        print("  ℹ️  Koi Donchian breakout/breakdown nahi mila.")
        total_scans += 1
        return

    now_str = get_now_str()

    # Breakout Alert
    if breakouts:
        msg = (
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🟢 *DONCHIAN BREAKOUT (Weekly 30)*\n"
            f"⏰ {now_str}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        )
        for s in breakouts:
            pct_above = ((s["price"] - s["upper"]) / s["upper"]) * 100
            msg += (
                f"🔼 *{s['name']}*\n"
                f"💰 Close: ₹{s['price']:.1f}\n"
                f"📊 30W Upper Band: ₹{s['upper']:.1f}\n"
                f"📈 Band se {pct_above:.2f}% upar\n"
                f"🎯 *CE trade ke liye consider karo*\n\n"
            )
        msg += "⚠️ _Sirf scanner alert hai — apna analysis jaroor karo_"
        send_telegram(msg)
        print(f"  📤 Breakout alert sent: {len(breakouts)} stocks")

    # Breakdown Alert
    if breakdowns:
        msg = (
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🔴 *DONCHIAN BREAKDOWN (Weekly 30)*\n"
            f"⏰ {now_str}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        )
        for s in breakdowns:
            pct_below = ((s["lower"] - s["price"]) / s["lower"]) * 100
            msg += (
                f"🔽 *{s['name']}*\n"
                f"💰 Close: ₹{s['price']:.1f}\n"
                f"📊 30W Lower Band: ₹{s['lower']:.1f}\n"
                f"📉 Band se {pct_below:.2f}% neeche\n"
                f"🎯 *PE trade ke liye consider karo*\n\n"
            )
        msg += "⚠️ _Sirf scanner alert hai — apna analysis jaroor karo_"
        send_telegram(msg)
        print(f"  📤 Breakdown alert sent: {len(breakdowns)} stocks")

    total_scans += 1
    print(f"[{get_now_str()}] Scan #{total_scans} complete.\n")

# ============================================================
# 📲 TELEGRAM COMMANDS (/status, /help)
# ============================================================
last_update_id = 0

def check_telegram_commands():
    global last_update_id
    while True:
        try:
            url = f"https://api.telegram.org/bot{TG_TOKEN}/getUpdates"
            r = requests.get(url, params={"offset": last_update_id + 1, "timeout": 20}, timeout=25)
            if r.ok:
                updates = r.json().get("result", [])
                for upd in updates:
                    last_update_id = upd["update_id"]
                    msg_obj = upd.get("message", {})
                    text = msg_obj.get("text", "").strip().lower()

                    if text == "/status":
                        alerted_count = len(alerted_this_cycle)
                        reply = (
                            f"🤖 *Donchian Scanner Status*\n"
                            f"⏰ {get_now_str()}\n"
                            f"📊 Watchlist: {len(WATCHLIST)} stocks\n"
                            f"📐 Strategy: Weekly {DONCHIAN_PERIOD}-period Donchian\n"
                            f"🔄 Scan interval: {SCAN_INTERVAL_MIN} min\n"
                            f"✅ Total scans: {total_scans}\n"
                            f"🔔 Active signals: {alerted_count}\n"
                            f"🟢 Market: {'Open' if is_market_hours() else 'Closed'}"
                        )
                        send_telegram(reply)

                    elif text == "/help":
                        reply = (
                            f"📖 *Donchian Scanner Commands*\n\n"
                            f"/status — Bot ki current status\n"
                            f"/help — Ye help message\n\n"
                            f"*Strategy:*\n"
                            f"• Weekly {DONCHIAN_PERIOD}-candle Donchian Channel\n"
                            f"• Breakout = Close > 30W Highest High\n"
                            f"• Breakdown = Close < 30W Lowest Low\n"
                            f"• Scan: Har {SCAN_INTERVAL_MIN} min (market hours)\n"
                            f"• Duplicate alerts filter hote hain"
                        )
                        send_telegram(reply)

        except Exception as e:
            print(f"  TG Poll Err: {e}")
        time.sleep(3)

# ============================================================
# 🚀 START
# ============================================================
if __name__ == "__main__":
    print("=" * 55)
    print("  📐  Donchian Channel Weekly 30 Scanner")
    print("=" * 55)
    print(f"  ⏰ Started  : {get_now_str()}")
    print(f"  📊 Watchlist: {len(WATCHLIST)} stocks")
    print(f"  📐 Strategy : Weekly {DONCHIAN_PERIOD}-period Donchian Channel")
    print(f"  🔄 Interval : Har {SCAN_INTERVAL_MIN} min scan")
    print("=" * 55 + "\n")

    send_telegram(
        f"📐 *Donchian Scanner Online!*\n"
        f"⏰ {get_now_str()}\n"
        f"📊 {len(WATCHLIST)} stocks scan ho rahe hain\n"
        f"📐 Weekly {DONCHIAN_PERIOD}-period Donchian Channel\n"
        f"🔄 Har {SCAN_INTERVAL_MIN} min mein scan\n"
        f"📲 Commands: /status | /help"
    )

    # Telegram command listener background mein chalao
    threading.Thread(target=check_telegram_commands, daemon=True, name="TG-Thread").start()

    # Main scan loop
    while True:
        try:
            run_scan()
        except Exception as e:
            print(f"⚠️  System Error: {e}")
            time.sleep(30)
        print(f"⏳ Next scan in {SCAN_INTERVAL_MIN} min...\n")
        time.sleep(SCAN_INTERVAL_MIN * 60)
