"""Configuración 100% por variables de entorno (Railway -> Variables).
Tolera comentarios '# ...' y comillas pegadas en los valores, y variables vacías."""
import os


def _s(n, d=""):
    """Texto crudo (claves/secretos): solo quita espacios y comillas."""
    v = os.environ.get(n)
    return d if v is None else v.strip().strip('"').strip("'")


def _raw(n, d):
    v = os.environ.get(n)
    if v is None:
        return str(d)
    v = v.split("#", 1)[0].strip().strip('"').strip("'")
    return v if v else str(d)


def _f(n, d): return float(_raw(n, d))
def _i(n, d): return int(float(_raw(n, d)))
def _b(n, d): return _raw(n, d).lower() in ("1", "true", "yes", "si", "sí")


# --- Seguridad: dinero real solo con LIVE_TRADING=YES ---
LIVE_TRADING = _raw("LIVE_TRADING", "").upper() == "YES"
BINGX_API_KEY = _s("BINGX_API_KEY")
BINGX_API_SECRET = _s("BINGX_API_SECRET")
BINGX_BASE_URL = _s("BINGX_BASE_URL", "https://open-api.bingx.com")

TELEGRAM_TOKEN = _s("TELEGRAM_TOKEN")
TELEGRAM_CHAT_ID = _s("TELEGRAM_CHAT_ID")

BINANCE_FAPI = _s("BINANCE_FAPI", "https://fapi.binance.com")
BINANCE_FWS = _s("BINANCE_FWS", "wss://fstream.binance.com")
STREAMS_PER_CONN = _i("STREAMS_PER_CONN", 100)

# Estado persistente (pérdida diaria, pausas). En Railway: monta un Volume en /data y pon STATE_FILE=/data/state.json
STATE_FILE = _s("STATE_FILE", "state.json")

# --- Señal ---
WINDOW = _i("WINDOW", 20)
VOL_RATIO = _f("VOL_RATIO", 5)
MIN_QUOTE_VOL = _f("MIN_QUOTE_VOL", 80000)
MIN_MOVE = _f("MIN_MOVE", 0.004)
MAX_MOVE = _f("MAX_MOVE", 0.04)
MIN_TAKER = _f("MIN_TAKER", 0.62)
MIN_CLOSE_POS = _f("MIN_CLOSE_POS", 0.75)
ALLOW_SHORT = _b("ALLOW_SHORT", False)
COOLDOWN = _i("COOLDOWN", 900)
BTC_FILTER_PCT = _f("BTC_FILTER_PCT", 0.006)   # no LONG si BTC cae >0.6% en 5m (y viceversa)
MAX_SIGNAL_AGE_S = _f("MAX_SIGNAL_AGE_S", 3)   # retraso máx. Binance -> bot
MAX_QUEUE_AGE_S = _f("MAX_QUEUE_AGE_S", 8)     # señal que espera turno más de esto = obsoleta

# --- Filtros en BingX (donde se ejecuta) ---
MAX_SPREAD = _f("MAX_SPREAD", 0.0015)
MAX_SLIPPAGE = _f("MAX_SLIPPAGE", 0.002)
MAX_PRICE_DIVERGENCE = _f("MAX_PRICE_DIVERGENCE", 0.004)

# --- Riesgo ---
RISK_PCT = _f("RISK_PCT", 1.5)
MAX_RISK_USDT = _f("MAX_RISK_USDT", 0)
LEVERAGE = _i("LEVERAGE", 3)
MAX_OPEN = _i("MAX_OPEN", 2)
MAX_MARGIN_PCT = _f("MAX_MARGIN_PCT", 45)
DAILY_LOSS_PCT = _f("DAILY_LOSS_PCT", 8)
MAX_CONSEC_LOSSES = _i("MAX_CONSEC_LOSSES", 3)
PAUSE_MIN = _i("PAUSE_MIN", 60)
TRADE_COOLDOWN_S = _i("TRADE_COOLDOWN_S", 900)
# True = el bot "adopta" y gestiona CUALQUIER posición abierta en la cuenta (útil tras un reinicio).
# Pon false si operas a mano en la misma cuenta.
ADOPT_EXISTING = _b("ADOPT_EXISTING", True)

# --- Salidas ---
ATR_PERIOD = _i("ATR_PERIOD", 14)
SL_ATR_MULT = _f("SL_ATR_MULT", 1.5)
SL_MIN_PCT = _f("SL_MIN_PCT", 0.8)
SL_MAX_PCT = _f("SL_MAX_PCT", 3.0)
SL_FALLBACK_PCT = _f("SL_FALLBACK_PCT", 1.5)
TP_R = _f("TP_R", 2.5)
BE_R = _f("BE_R", 0.8)
TRAIL_ACTIVATE_R = _f("TRAIL_ACTIVATE_R", 1.0)
TRAIL_CALLBACK_R = _f("TRAIL_CALLBACK_R", 0.6)
TIME_STOP_MIN = _i("TIME_STOP_MIN", 45)
TAKER_FEE_PCT = _f("TAKER_FEE_PCT", 0.05)
MANAGE_INTERVAL = _f("MANAGE_INTERVAL", 2)
SL_RETRY_S = _f("SL_RETRY_S", 8)               # mínimo entre intentos de mover/recolocar el SL
