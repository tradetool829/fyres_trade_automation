import os
import json
import logging
import sqlite3
import time
import threading
from datetime import datetime, timedelta, date, timezone
from typing import List, Tuple, Optional

from fyers_apiv3 import fyersModel
from fyers_apiv3.FyersWebsocket import data_ws

# ---------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------
BASE_DIR = r"D:\trade"
DB_PATH = os.path.join(BASE_DIR, "live_option_data.db")
TOKEN_PATH = os.path.join(BASE_DIR, "token.json")
LOG_DIR = os.path.join(BASE_DIR, "logs")

os.makedirs(LOG_DIR, exist_ok=True)

APP_ID = "6Y2UFVQU4G-100"

# ---------------------------------------------------------------------
# LOGGING
# ---------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s, %(levelname)s: %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(os.path.join(LOG_DIR, "option_collector.log"))
    ]
)
logger = logging.getLogger("option_ws_collector")

# ---------------------------------------------------------------------
# DB
# ---------------------------------------------------------------------
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS live_option_data (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_utc TEXT,
    symbol TEXT,
    expiry TEXT,
    strike INTEGER,
    opt_type TEXT,
    ltp REAL,
    atp REAL,
    open_price REAL,
    high REAL,
    low REAL,
    close_price REAL,
    volume INTEGER,
    oi INTEGER,
    prev_oi INTEGER,
    total_buy_qty INTEGER,
    total_sell_qty INTEGER
);
"""

def init_db(path):
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.execute(CREATE_TABLE_SQL)
    conn.commit()
    logger.info(f"DB initialized at {path}")
    return conn

# ---------------------------------------------------------------------
# FYERS HELPERS
# ---------------------------------------------------------------------
def load_token():
    with open(TOKEN_PATH, "r") as f:
        data = json.load(f)
    return APP_ID, data["access_token"]

def build_rest(app_id, token):
    return fyersModel.FyersModel(
        client_id=app_id,
        token=token,
        log_path=LOG_DIR,
        is_async=False
    )

# ---------------------------------------------------------------------
# EXPIRY LOGIC (FYERS CORRECT)
# ---------------------------------------------------------------------
def next_thursday(today: Optional[date] = None, include_today: bool = True) -> date:
    """
    Return the nearest upcoming Thursday.

    - If include_today is True and today is Thursday, returns today.
    - If include_today is False and today is Thursday, returns the next Thursday (7 days ahead).
    """
    if today is None:
        today = date.today()
    target = 3  # Thursday (Monday=0, Sunday=6)
    days_ahead = (target - today.weekday()) % 7
    if days_ahead == 0 and not include_today:
        days_ahead = 7
    return today + timedelta(days=days_ahead)

# backward-compatible name used elsewhere in the script
def get_next_expiry_thursday(today: Optional[date] = None) -> date:
    return next_thursday(today=today, include_today=True)

def format_expiry_code(expiry_dt: date) -> str:
    """
    FYERS FORMAT:
    YY + MMM   (NO DAY)
    Example: 6JAN
    """
    yy = expiry_dt.year % 100
    mmm = expiry_dt.strftime("%b").upper()
    return f"{yy:02d}{mmm}"

# ---------------------------------------------------------------------
# SYMBOL BUILDING
# ---------------------------------------------------------------------
def get_spot(fyers):
    r = fyers.quotes({"symbols": "NSE:NIFTY50-INDEX"})
    return float(r["d"][0]["v"]["lp"])

def get_atm(spot):
    return int(round(spot / 50) * 50)

def build_option_symbols(atm, expiry_dt, rng=10):
    exp = format_expiry_code(expiry_dt)
    symbols = []
    for i in range(-rng, rng + 1):
        strike = atm + i * 50
        symbols.append(f"NSE:NIFTY{exp}{strike}CE")
        symbols.append(f"NSE:NIFTY{exp}{strike}PE")
    logger.info(f"Expiry code used: {exp}")
    logger.info(f"Sample symbols: {symbols[:4]}")
    return symbols

def parse_option_symbol(symbol: str):
    core = symbol.split(":")[1]
    core = core.replace("NIFTY", "")
    expiry = core[:6]       # 6JAN
    rest = core[6:]
    strike = int(rest[:-2])
    opt_type = rest[-2:]
    return expiry, strike, opt_type

# ---------------------------------------------------------------------
# INSERT TICK
# ---------------------------------------------------------------------
def insert_tick(conn, symbol, payload):
    expiry, strike, opt_type = parse_option_symbol(symbol)

    ts = payload.get("exch_feed_time")
    ts_utc = datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

    row = (
        ts_utc,
        symbol,
        expiry,
        strike,
        opt_type,
        payload.get("ltp"),
        payload.get("avg_price"),
        payload.get("open_price"),
        payload.get("high_price"),
        payload.get("low_price"),
        payload.get("prev_close_price"),
        payload.get("vol_traded_today"),
        payload.get("oi", 0),
        payload.get("prev_oi", 0),
        payload.get("tot_buy_qty", 0),
        payload.get("tot_sell_qty", 0),
    )

    conn.execute("""
        INSERT INTO live_option_data
        (ts_utc, symbol, expiry, strike, opt_type,
         ltp, atp, open_price, high, low, close_price,
         volume, oi, prev_oi, total_buy_qty, total_sell_qty)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, row)
    conn.commit()

# ---------------------------------------------------------------------
# WEBSOCKET
# ---------------------------------------------------------------------
class Collector:
    def __init__(self, token, symbols, conn):
        self.conn = conn
        self.symbols = symbols
        self.ws = data_ws.FyersDataSocket(
            access_token=token,
            log_path=LOG_DIR,
            litemode=False,
            reconnect=True,
            on_connect=self.on_connect,
            on_message=self.on_message,
            on_error=self.on_error
        )

    def on_connect(self):
        logger.info("WebSocket connected")
        self.ws.subscribe(self.symbols, "SymbolUpdate")

    def on_message(self, msg):
        if "symbol" in msg:
            insert_tick(self.conn, msg["symbol"], msg)
            logger.info(f"{msg['symbol']} | LTP={msg.get('ltp')}")

    def on_error(self, msg):
        logger.error(msg)

    def start(self):
        self.ws.connect()

# ---------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------
def main():
    conn = init_db(DB_PATH)

    app_id, token = load_token()
    fyers = build_rest(app_id, token)

    expiry = get_next_expiry_thursday()
    spot = get_spot(fyers)
    atm = get_atm(spot)

    symbols = build_option_symbols(atm, expiry)

    ws_token = f"{app_id}:{token}"
    Collector(ws_token, symbols, conn).start()

    while True:
        time.sleep(1)

if __name__ == "__main__":
    main()
r"""
option_ws_collector.py

Collect NIFTY option ticks via FYERS WebSocket v3 and store into SQLite.

Features:
- Uses FYERS v3 WebSocket (FyersDataSocket)
- NIFTY expiry uses "Thursday rule" (weekly/monthly Thursday)
- Option symbols built with FYERS format: YY{MonthLetter}DD + Strike + CE/PE
- ATM from NIFTY spot (rounded to nearest 50)
- ±10 strikes around ATM (configurable)
- Inserts live ticks into SQLite: D:\trade\live_option_data.db
- Auto-migrates DB to add missing columns
- Validates option symbols via REST before subscribing (filters invalid symbols)
"""
import os
import json
import logging
import sqlite3
import time
import threading
import re
from datetime import datetime, timedelta, date, timezone
from typing import List, Tuple, Optional, Set

from fyers_apiv3 import fyersModel
from fyers_apiv3.Fyerswebsocket import data_ws as _data_ws  # fallback name
# some installations use different case/path; import both ways guarded below
try:
    from fyers_apiv3.FyersWebsocket import data_ws
except Exception:
    data_ws = _data_ws

# ---------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------
BASE_DIR = r"D:\\trade"
DB_PATH = os.path.join(BASE_DIR, "live_option_data.db")
TOKEN_PATH = os.path.join(BASE_DIR, "token.json")
LOG_DIR = os.path.join(BASE_DIR, "logs")

os.makedirs(LOG_DIR, exist_ok=True)

# Your FYERS APP ID (client_id)
APP_ID = "6Y2UFVQU4G-100"

# ---------------------------------------------------------------------
# LOGGING
# ---------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s, %(levelname)s: %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(os.path.join(LOG_DIR, "option_collector.log"))
    ]
)
logger = logging.getLogger("option_ws_collector")

# ---------------------------------------------------------------------
# DB HELPERS
# ---------------------------------------------------------------------
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS live_option_data (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_utc TEXT NOT NULL,
    symbol TEXT NOT NULL,
    expiry TEXT,
    strike INTEGER,
    opt_type TEXT,
    ltp REAL,
    atp REAL,
    open_price REAL,
    high REAL,
    low REAL,
    close_price REAL,
    volume INTEGER,
    oi INTEGER,
    prev_oi INTEGER,
    total_buy_qty INTEGER,
    total_sell_qty INTEGER
);
"""

# Desired columns (used for auto-migration)
DESIRED_COLUMNS = {
    "ts_utc": "TEXT",
    "symbol": "TEXT",
    "expiry": "TEXT",
    "strike": "INTEGER",
    "opt_type": "TEXT",
    "ltp": "REAL",
    "atp": "REAL",
    "open_price": "REAL",
    "high": "REAL",
    "low": "REAL",
    "close_price": "REAL",
    "volume": "INTEGER",
    "oi": "INTEGER",
    "prev_oi": "INTEGER",
    "total_buy_qty": "INTEGER",
    "total_sell_qty": "INTEGER",
}


def ensure_schema(conn: sqlite3.Connection) -> None:
    """
    Ensure the live_option_data table has all desired columns.
    Adds missing columns using ALTER TABLE ... ADD COLUMN.
    """
    try:
        cur = conn.cursor()
        cur.execute("PRAGMA table_info(live_option_data);")
        rows = cur.fetchall()
        existing_cols = {row[1] for row in rows}  # row[1] is column name

        if not rows:
            # Table doesn't exist -> CREATE handled by init_db
            logger.info("live_option_data table not found prior to migration.")
            return

        missing = [c for c in DESIRED_COLUMNS.keys() if c not in existing_cols]

        if not missing:
            logger.info("Database schema OK — no missing columns.")
            return

        logger.info(f"Schema migration: missing columns detected: {missing}")
        for col in missing:
            col_type = DESIRED_COLUMNS[col]
            try:
                cur.execute(f"ALTER TABLE live_option_data ADD COLUMN {col} {col_type};")
                conn.commit()
                logger.info(f"Added missing column: {col} {col_type}")
            except sqlite3.OperationalError as e:
                logger.error(f"Failed to add column {col}: {e}")

        cur.execute("PRAGMA table_info(live_option_data);")
        schema_rows = cur.fetchall()
        schema_cols = [r[1] for r in schema_rows]
        logger.info(f"Final columns: {schema_cols}")
    except Exception as e:
        logger.error(f"Error ensuring DB schema: {e}")


def init_db(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, check_same_thread=False)
    cur = conn.cursor()
    cur.execute(CREATE_TABLE_SQL)
    conn.commit()
    logger.info(f"DB initialized at {db_path}")
    ensure_schema(conn)
    return conn


def insert_tick(
    conn: sqlite3.Connection,
    *,
    symbol: str,
    expiry: Optional[str],
    strike: Optional[int],
    opt_type: Optional[str],
    payload: dict,
) -> Optional[dict]:
    """
    Insert one tick row into live_option_data.
    Returns normalized dict (for logging) or None on error.
    """
    try:
        data = payload

        ltp = data.get("ltp")
        o = data.get("open_price") or data.get("open")
        h = data.get("high_price") or data.get("high")
        l = data.get("low_price") or data.get("low")
        c = data.get("prev_close_price") or data.get("close_price") or data.get("close")

        vol = (
            data.get("vol_traded_today")
            or data.get("volume")
            or data.get("total_traded_quantity")
            or 0
        )

        atp = (
            data.get("avg_price")
            or data.get("atp")
            or data.get("average_price")
            or data.get("avg")
            or None
        )

        oi = data.get("oi") or 0
        prev_oi = data.get("prev_oi") or data.get("previous_oi") or 0

        tbq = (
            data.get("tot_buy_qty")
            or data.get("total_buy_qty")
            or data.get("total_buy_quantity")
            or data.get("buy_qty")
            or 0
        )
        tsq = (
            data.get("tot_sell_qty")
            or data.get("total_sell_qty")
            or data.get("total_sell_quantity")
            or data.get("sell_qty")
            or 0
        )

        ts_epoch = (
            data.get("last_traded_time")
            or data.get("exch_feed_time")
            or data.get("timestamp")
            or data.get("t")
        )

        if ts_epoch is not None:
            try:
                ts_int = int(float(ts_epoch))
                if ts_int > 1_000_000_000_000:
                    ts_sec = ts_int / 1000.0
                else:
                    ts_sec = ts_int
                ts_utc = datetime.fromtimestamp(ts_sec, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            except Exception:
                ts_utc = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        else:
            ts_utc = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO live_option_data
            (ts_utc, symbol, expiry, strike, opt_type,
             ltp, atp, open_price, high, low, close_price,
             volume, oi, prev_oi, total_buy_qty, total_sell_qty)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                ts_utc,
                symbol,
                expiry,
                strike,
                opt_type,
                ltp,
                atp,
                o,
                h,
                l,
                c,
                vol,
                oi,
                prev_oi,
                tbq,
                tsq,
            ),
        )
        conn.commit()

        return {
            "ts_utc": ts_utc,
            "symbol": symbol,
            "ltp": ltp,
            "open": o,
            "volume": vol,
            "atp": atp,
            "oi": oi,
            "prev_oi": prev_oi,
            "total_buy_qty": tbq,
            "total_sell_qty": tsq,
        }

    except Exception as e:
        logger.error(f"Error inserting tick for {symbol}: {e}")
        return None


# ---------------------------------------------------------------------
# TOKEN / FYERS HELPERS
# ---------------------------------------------------------------------
def load_token(token_path: str) -> Tuple[str, str]:
    try:
        with open(token_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        access_token = data.get("access_token")
        if not access_token:
            raise KeyError(f"token.json missing access_token. Keys: {list(data.keys())}")
        logger.info(f"Loaded access_token from {token_path} with app_id={APP_ID}")
        return APP_ID, access_token
    except Exception as e:
        logger.error(f"Failed to load token from {token_path}: {e}")
        raise


def build_rest_client(app_id: str, access_token: str, log_dir: str):
    return fyersModel.FyersModel(
        client_id=app_id,
        token=access_token,
        log_path=log_dir,
        is_async=False,
    )


# ---------------------------------------------------------------------
# EXPIRY & SYMBOL GENERATION
# ---------------------------------------------------------------------
def next_thursday(today: Optional[date] = None, include_today: bool = True) -> date:
    """
    Return the next Thursday (nearest upcoming Thursday).
    If include_today=True and today is Thursday, returns today.
    """
    if today is None:
        today = date.today()
    target = 3  # Thursday
    days_ahead = (target - today.weekday()) % 7
    if days_ahead == 0 and not include_today:
        days_ahead = 7
    expiry_date = today + timedelta(days=days_ahead)
    logger.info(f"Today: {today}, Weekday: {today.weekday()}, Days ahead: {days_ahead}, Expiry (Thursday rule): {expiry_date}")
    return expiry_date

# backward-compatible alias used in older parts of the script
def get_next_expiry_thursday(today: Optional[date] = None) -> date:
    return next_thursday(today=today, include_today=True)


def format_expiry_code(expiry_dt: date, pad_day: bool = True) -> str:
    """
    Build FYERS-style expiry code: YY + MonthLetter + DD
    If pad_day=False, day is not zero-padded (e.g. 26J8 instead of 26J08).
    """
    yy = expiry_dt.year % 100
    month_letter_map = {
        1: "J", 2: "F", 3: "M", 4: "A", 5: "M", 6: "J",
        7: "J", 8: "A", 9: "S", 10: "O", 11: "N", 12: "D"
    }
    month_letter = month_letter_map.get(expiry_dt.month)
    if not month_letter:
        raise ValueError(f"Invalid month: {expiry_dt.month}")
    if pad_day:
        expiry_code = f"{yy:02d}{month_letter}{expiry_dt.day:02d}"
    else:
        expiry_code = f"{yy:02d}{month_letter}{expiry_dt.day}"
    logger.debug(f"Expiry date: {expiry_dt} -> Expiry code (pad={pad_day}): {expiry_code}")
    return expiry_code


def get_spot_nifty_simple(fyers_rest) -> Optional[float]:
    try:
        response = fyers_rest.quotes({"symbols": "NSE:NIFTY50-INDEX"})
        logger.debug(f"Raw API response type: {type(response)}")
        if isinstance(response, str):
            try:
                response = json.loads(response)
            except json.JSONDecodeError:
                logger.error(f"Cannot parse response as JSON: {response[:200]}")
                return None
        if isinstance(response, dict):
            if response.get("s") == "ok" and "d" in response:
                data_list = response.get("d", [])
                if data_list:
                    symbol_data = data_list[0]
                    v_data = symbol_data.get("v", {})
                    ltp = v_data.get("lp") or v_data.get("ltp")
                    if ltp:
                        logger.info(f"Got NIFTY spot (Format 1): {ltp}")
                        return float(ltp)
            if "ltp" in response:
                logger.info(f"Got NIFTY spot (Direct): {response['ltp']}")
                return float(response["ltp"])
            if "lp" in response:
                logger.info(f"Got NIFTY spot (LP): {response['lp']}")
                return float(response["lp"])
        logger.warning(f"Unexpected response format: {response}")
        return None
    except Exception as e:
        logger.error(f"Error getting spot price: {e}")
        return None


def get_atm_strike(spot: Optional[float], fallback: int = 26000) -> int:
    if spot is None:
        logger.warning(f"Using fallback ATM: {fallback}")
        return fallback
    atm = int(round(spot / 50.0) * 50)
    logger.info(f"Spot: {spot}, Calculated ATM: {atm}")
    return atm


def build_option_symbols(
    atm_strike: int,
    expiry_dt: date,
    strike_range: int = 10,
    pad_day: bool = True,
) -> List[str]:
    expiry_code = format_expiry_code(expiry_dt, pad_day=pad_day)
    symbols: List[str] = []
    logger.info(f"Building symbols with ATM: {atm_strike}, Expiry code: {expiry_code}")
    for offset in range(-strike_range, strike_range + 1):
        strike = atm_strike + (offset * 50)
        ce_symbol = f"NSE:NIFTY{expiry_code}{strike}CE"
        pe_symbol = f"NSE:NIFTY{expiry_code}{strike}PE"
        symbols.append(ce_symbol)
        symbols.append(pe_symbol)
    logger.info(f"Built {len(symbols)} symbols")
    if symbols:
        logger.info(f"First few symbols: {symbols[:4]}")
    return symbols


def parse_option_symbol(symbol: str) -> Tuple[Optional[str], Optional[int], Optional[str]]:
    try:
        if ":" in symbol:
            _, core = symbol.split(":", 1)
        else:
            core = symbol
        if core.startswith("NIFTY"):
            core = core[5:]
        expiry_code = core[:5]
        rest = core[5:]
        opt_type = rest[-2:]
        strike_str = rest[:-2]
        try:
            strike = int(strike_str)
        except ValueError:
            strike = None
        return expiry_code, strike, opt_type
    except Exception as e:
        logger.error(f"Error parsing symbol {symbol}: {e}")
        return None, None, None


# ---------------------------------------------------------------------
# SYMBOL VALIDATION (via REST) - prevents invalid WS subscribe errors
# ---------------------------------------------------------------------
def _normalize_quotes_response(resp) -> Set[str]:
    """
    Given a fyers REST quotes response (dict), return a set of symbol strings present.
    """
    present: Set[str] = set()
    if not isinstance(resp, dict):
        return present
    if resp.get("s") == "ok" and "d" in resp:
        for item in resp.get("d", []) or []:
            sym = item.get("symbol")
            if sym:
                present.add(sym)
    else:
        # Some single-symbol responses may return directly
        sym = resp.get("symbol")
        if sym:
            present.add(sym)
    return present


def validate_symbols(fyers_rest, symbols: List[str], batch_size: int = 10) -> List[str]:
    """
    Validate symbols by calling fyers_rest.quotes in batches.
    Returns the subset of symbols accepted by the API.
    """
    valid: List[str] = []
    try:
        for i in range(0, len(symbols), batch_size):
            batch = symbols[i : i + batch_size]
            try:
                resp = fyers_rest.quotes({"symbols": ",".join(batch)})
            except Exception as e:
                logger.debug(f"validate_symbols: REST call failed for batch {batch[:3]}... -> {e}")
                continue
            if isinstance(resp, str):
                try:
                    resp = json.loads(resp)
                except Exception:
                    logger.debug("validate_symbols: couldn't parse string response")
                    continue
            present = _normalize_quotes_response(resp)
            # If response contained items, mark them as valid, otherwise nothing valid in this batch
            if present:
                for s in batch:
                    if s in present:
                        valid.append(s)
            else:
                # No structured 'd' results: try heuristic - if resp has top-level ltp and batch len==1, treat that symbol as valid
                if isinstance(resp, dict) and ("ltp" in resp or "lp" in resp) and len(batch) == 1:
                    valid.append(batch[0])
    except Exception as e:
        logger.error(f"validate_symbols unexpected error: {e}")
    logger.info(f"Validation result: {len(valid)} / {len(symbols)} symbols valid")
    return valid


def try_alternate_expiry_formats_and_validate(
    fyers_rest, atm: int, expiry_dt: date, strike_range: int = 10
) -> List[str]:
    """
    Try common alternate expiry code formats (zero-padded day vs non-padded) and validate.
    Returns the first valid list found (or empty).
    """
    # First try padded (default)
    symbols_padded = build_option_symbols(atm_strike=atm, expiry_dt=expiry_dt, strike_range=strike_range, pad_day=True)
    valid = validate_symbols(fyers_rest, symbols_padded)
    if valid:
        return valid

    # Try non-padded day (e.g., 26J8 instead of 26J08)
    symbols_not_padded = build_option_symbols(atm_strike=atm, expiry_dt=expiry_dt, strike_range=strike_range, pad_day=False)
    valid = validate_symbols(fyers_rest, symbols_not_padded)
    if valid:
        logger.info("Using non-padded expiry day format")
        return valid

    # Potential future fallbacks (e.g., alternative month letters) could be added here.

    return []


# ---------------------------------------------------------------------
# WEBSOCKET COLLECTOR
# ---------------------------------------------------------------------
class OptionWSCollector:
    def __init__(
        self,
        access_token: str,
        db_conn: sqlite3.Connection,
        expiry_dt: date,
        logger: logging.Logger,
        fyers_rest=None,
        strike_range: int = 10,
        poll_interval: int = 15,
    ):
        self.logger = logger
        self.db_conn = db_conn
        self.expiry_dt = expiry_dt
        self.expiry_code = format_expiry_code(expiry_dt)

        self.access_token = access_token
        self.ws = None
        self.symbols: List[str] = []
        self.data_type = "SymbolUpdate"  # WS v3 data type

        self.tick_count = 0

        self.fyers_rest = fyers_rest
        self.strike_range = strike_range
        self.poll_interval = poll_interval
        self._monitor_thread = None
        self._monitoring = False
        self._symbols_lock = threading.Lock()
        self.current_atm: Optional[int] = None

    def _on_connect(self):
        self.logger.info("WebSocket connected!")
        try:
            with self._symbols_lock:
                self.logger.info(f"Subscribing to {len(self.symbols)} symbols.")
                if self.symbols:
                    self.ws.subscribe(symbols=self.symbols, data_type=self.data_type)
            self.logger.info("Subscription sent successfully")
            try:
                if hasattr(self.ws, "keep_running"):
                    self.ws.keep_running()
            except Exception:
                pass
        except Exception as e:
            self.logger.error(f"Subscription error: {e}")

    def _on_close(self, message):
        self.logger.info(f"WebSocket closed: {message}")

    def _on_error(self, message):
        self.logger.error(f"WebSocket error: {message}")
        if isinstance(message, dict) and message.get("type") == "sub":
            invalid_symbols = message.get("invalid_symbols", [])
            if invalid_symbols:
                self.logger.error(f"Invalid symbols (first 5): {invalid_symbols[:5]}")
                try:
                    self.logger.info("Trying test subscription to NIFTY spot.")
                    self.ws.subscribe(symbols=["NSE:NIFTY50-INDEX"], data_type=self.data_type)
                except Exception as e:
                    self.logger.error(f"Test subscription also failed: {e}")

    def _on_message(self, message):
        try:
            self.tick_count += 1
            if self.tick_count <= 5:
                self.logger.info(f"Message {self.tick_count}: {message}")

            msg_type = message.get("type", "")
            if msg_type in ("cn", "ful", "sub"):
                return
            if msg_type == "ping":
                try:
                    if hasattr(self.ws, "send_pong"):
                        self.ws.send_pong()
                except Exception:
                    pass
                return

            symbol = message.get("symbol")
            if not symbol:
                return

            expiry_code, strike, opt_type = parse_option_symbol(symbol)

            normalized = insert_tick(
                self.db_conn,
                symbol=symbol,
                expiry=expiry_code,
                strike=strike,
                opt_type=opt_type,
                payload=message,
            )

            if normalized:
                self.logger.info(
                    f"{normalized['symbol']} | LTP={normalized['ltp']} | Open={normalized['open']} | "
                    f"Volume={normalized['volume']} | ATP={normalized['atp']} | OI={normalized['oi']} | "
                    f"PrevOI={normalized['prev_oi']} | BuyQty={normalized['total_buy_qty']} | SellQty={normalized['total_sell_qty']}"
                )

            if self.tick_count % 100 == 0:
                self.logger.info(f"Processed {self.tick_count} ticks")
        except Exception as e:
            self.logger.error(f"Error processing message: {e}")

    def _update_subscription(self, new_symbols: List[str]):
        try:
            with self._symbols_lock:
                old_symbols = self.symbols[:]
                self.logger.info(f"Updating subscription: {len(old_symbols)} -> {len(new_symbols)} symbols")
                try:
                    if hasattr(self.ws, "unsubscribe"):
                        self.ws.unsubscribe(symbols=old_symbols, data_type=self.data_type)
                        self.logger.debug("Unsubscribed old symbols")
                except Exception as e:
                    self.logger.debug(f"Unsubscribe failed or not supported: {e}")
                try:
                    self.ws.subscribe(symbols=new_symbols, data_type=self.data_type)
                    self.symbols = new_symbols
                    self.logger.info("Subscription updated successfully")
                except Exception as e:
                    self.logger.error(f"Failed to subscribe to new symbols: {e}")
        except Exception as e:
            self.logger.error(f"Error in _update_subscription: {e}")

    def _monitor_spot_loop(self):
        self.logger.info(f"Starting ATM monitor thread (poll_interval={self.poll_interval}s, strike_range=±{self.strike_range})")
        self._monitoring = True
        while self._monitoring:
            try:
                if not self.fyers_rest:
                    self.logger.debug("No REST client provided; ATM monitor sleeping.")
                    time.sleep(self.poll_interval)
                    continue

                spot = get_spot_nifty_simple(self.fyers_rest)
                if spot is None:
                    self.logger.debug("Could not get spot; will retry")
                    time.sleep(self.poll_interval)
                    continue

                new_atm = get_atm_strike(spot)
                if self.current_atm is None:
                    self.current_atm = new_atm
                elif new_atm != self.current_atm:
                    self.logger.info(f"ATM changed from {self.current_atm} -> {new_atm}; rebuilding subscription (±{self.strike_range} strikes)")
                    new_symbols = build_option_symbols(
                        atm_strike=new_atm,
                        expiry_dt=self.expiry_dt,
                        strike_range=self.strike_range,
                    )
                    if self.ws:
                        self._update_subscription(new_symbols)
                    else:
                        with self._symbols_lock:
                            self.symbols = new_symbols
                    self.current_atm = new_atm
            except Exception as e:
                self.logger.error(f"ATM monitor exception: {e}")
            finally:
                time.sleep(self.poll_interval)
        self.logger.info("ATM monitor thread exiting")

    def start(self, symbols: List[str]) -> None:
        """
        Start collector and subscribe to the provided symbol list.
        (Symbols are expected to be pre-validated; otherwise WS may report invalid symbols.)
        """
        with self._symbols_lock:
            self.symbols = symbols[:]

        if self.fyers_rest:
            try:
                spot = get_spot_nifty_simple(self.fyers_rest)
                if spot is not None:
                    self.current_atm = get_atm_strike(spot)
                    self.logger.info(f"Initial ATM from REST: {self.current_atm}")
            except Exception as e:
                self.logger.debug(f"Could not initialize ATM from REST: {e}")

        self.logger.info(f"Starting collector with {len(self.symbols)} symbols")
        if self.symbols:
            self.logger.info(f"Sample symbols: {self.symbols[:4]}")

        self.ws = data_ws.FyersDataSocket(
            access_token=self.access_token,
            log_path=LOG_DIR,
            litemode=False,
            write_to_file=False,
            reconnect=True,
            on_connect=self._on_connect,
            on_close=self._on_close,
            on_error=self._on_error,
            on_message=self._on_message,
        )

        self.logger.info("Connecting to WebSocket.")
        self._monitor_thread = threading.Thread(target=self._monitor_spot_loop, daemon=True)
        self._monitor_thread.start()
        self.ws.connect()


# ---------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------
def main():
    try:
        conn = init_db(DB_PATH)

        app_id, raw_access_token = load_token(TOKEN_PATH)
        fyers_rest = build_rest_client(app_id, raw_access_token, LOG_DIR)

        expiry_dt = get_next_expiry_thursday()
        logger.info(f"NIFTY expiry (Thursday rule): {expiry_dt}")

        logger.info("Attempting to get NIFTY spot price.")
        spot = get_spot_nifty_simple(fyers_rest)
        atm = get_atm_strike(spot, fallback=26000)
        logger.info(f"Using ATM strike: {atm}")

        logger.info("Building option symbols (and validating before subscribing).")
        # First attempt: padded-day format
        candidate_symbols = build_option_symbols(atm_strike=atm, expiry_dt=expiry_dt, strike_range=10, pad_day=True)

        # Validate candidates via REST to filter out invalid symbols
        valid_symbols = validate_symbols(fyers_rest, candidate_symbols)
        if not valid_symbols:
            # Try alternate expiry formats (non-padded)
            logger.info("No valid symbols found with padded-day format; trying alternate expiry formats.")
            valid_symbols = try_alternate_expiry_formats_and_validate(fyers_rest, atm=atm, expiry_dt=expiry_dt, strike_range=10)

        if not valid_symbols:
            logger.error("No valid option symbols found for expiry/ATM. Will subscribe only to NIFTY spot to keep collector alive.")
            valid_symbols = ["NSE:NIFTY50-INDEX"]

        ws_access_token = f"{app_id}:{raw_access_token}"

        collector = OptionWSCollector(
            access_token=ws_access_token,
            db_conn=conn,
            expiry_dt=expiry_dt,
            logger=logger,
            fyers_rest=fyers_rest,
            strike_range=10,
            poll_interval=15,
        )

        collector.start(valid_symbols)

        logger.info("Collector started. Press Ctrl+C to stop.")
        while True:
            time.sleep(1)

    except KeyboardInterrupt:
        logger.info("Shutdown requested by user")
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        raise


if __name__ == "__main__":
    main()