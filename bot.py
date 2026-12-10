"""
Escáner de volumen en Binance (spot) con alertas a tu Telegram.
Opcionalmente (TRADE_MODE=test|live) abre y gestiona operaciones en BingX: ver bingx_trader.py.
Con TRADE_MODE=off (por defecto) NO ejecuta órdenes, solo avisa.

v2 - alertas tempranas
  * Analiza cada actualización de la vela en curso (cada ~2 s). Ya no espera al cierre de la vela.
  * Ventana móvil de 60 s: da igual en qué segundo del minuto empiece el movimiento.
  * Dos niveles de aviso:
      CALENTAMIENTO -> entra volumen + compras agresivas, el precio apenas se ha movido.
      PUMP          -> el precio ya está despegando con volumen anómalo.
  * Telegram sale por una cola aparte: nunca frena la lectura del mercado.
  * Al arrancar carga el historial por REST, así que funciona en segundos (antes: 20 min de espera).
"""
import asyncio
import collections
import json
import logging
import os
import time

import httpx
import websockets

from bingx_trader import TRADE_MODE, Trader

TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
QUOTE = os.environ.get("QUOTE_ASSET", "USDT")
WINDOW = int(os.environ.get("WINDOW", "20"))                      # velas de 1m de referencia
ROLL_SECS = int(os.environ.get("ROLL_SECS", "60"))                # ventana móvil que se vigila

# --- Nivel PUMP (el precio ya despega) ---
VOL_RATIO = float(os.environ.get("VOL_RATIO", "3"))               # volumen vs. promedio
MIN_MOVE = float(os.environ.get("MIN_MOVE", "0.02"))              # subida mínima en la ventana
MIN_QUOTE_VOL = float(os.environ.get("MIN_QUOTE_VOL", "50000"))   # volumen mínimo en USDT
COOLDOWN = int(os.environ.get("COOLDOWN", "900"))                 # segundos entre alertas por par

# --- Nivel CALENTAMIENTO (aviso anticipado) ---
EARLY_ENABLED = os.environ.get("EARLY_ENABLED", "1") == "1"
EARLY_VOL_RATIO = float(os.environ.get("EARLY_VOL_RATIO", "2"))
EARLY_MIN_MOVE = float(os.environ.get("EARLY_MIN_MOVE", "0.003"))
EARLY_MIN_QUOTE_VOL = float(os.environ.get("EARLY_MIN_QUOTE_VOL", "15000"))
EARLY_TAKER_BUY = float(os.environ.get("EARLY_TAKER_BUY", "0.65"))  # % del volumen que son compras agresivas
EARLY_COOLDOWN = int(os.environ.get("EARLY_COOLDOWN", "900"))
MAX_EARLY_PER_MIN = int(os.environ.get("MAX_EARLY_PER_MIN", "8"))   # tope global para no inundarte

BOOK_CONTEXT = os.environ.get("BOOK_CONTEXT", "1") == "1"         # añade estado del libro de órdenes
STREAMS_PER_CONN = int(os.environ.get("STREAMS_PER_CONN", "100"))
REFRESH_SECS = int(os.environ.get("REFRESH_SECS", "1800"))        # busca pares nuevos (listings)

REST_BASE = os.environ.get("BINANCE_REST_BASE", "https://api.binance.com")
WS_BASE = os.environ.get("BINANCE_WS_BASE", "wss://stream.binance.com:9443")

ROLL_MS = ROLL_SECS * 1000
MIN_ANY = min(MIN_QUOTE_VOL, EARLY_MIN_QUOTE_VOL) if EARLY_ENABLED else MIN_QUOTE_VOL

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")
for _noisy in ("httpx", "httpcore"):          # httpx imprime la URL completa (token de Telegram, firmas de BingX)
    logging.getLogger(_noisy).setLevel(logging.WARNING)


# --------------------------------------------------------------------------- estado


class Sym:
    """Estado de un par: volumen acumulado continuo + instantáneas de los últimos ROLL_SECS."""

    __slots__ = ("closed", "cur_t", "cur_q", "cur_tq", "tot_q", "tot_tq",
                 "snaps", "price", "valid_from", "last", "resync")

    def __init__(self):
        self.closed = {}              # inicio de vela (ms) -> volumen final en QUOTE
        self.cur_t = 0                # inicio de la vela en curso
        self.cur_q = 0.0              # volumen QUOTE acumulado en la vela en curso
        self.cur_tq = 0.0             # ... de ese volumen, el comprado a mercado (taker buy)
        self.tot_q = 0.0              # volumen acumulado continuo (suma de deltas)
        self.tot_tq = 0.0
        self.snaps = collections.deque()   # (evento_ms, precio, tot_q, tot_tq)
        self.price = 0.0
        self.valid_from = 0           # no evaluar antes de este instante (si falló el historial)
        self.last = {"early": 0.0, "pump": 0.0}
        self.resync = False           # True tras (re)conectar: el 1er mensaje solo sincroniza, no suma volumen


states = {}
_early_times = collections.deque()
_tasks = set()


def spawn(coro):
    t = asyncio.create_task(coro)
    _tasks.add(t)
    t.add_done_callback(_tasks.discard)
    return t


def baseline(st, cur_t):
    """Volumen medio por minuto de las últimas WINDOW velas cerradas (los minutos sin operaciones cuentan 0)."""
    total = 0.0
    for i in range(1, WINDOW + 1):
        total += st.closed.get(cur_t - i * 60000, 0.0)
    return total / WINDOW


def early_budget(now):
    while _early_times and now - _early_times[0] > 60:
        _early_times.popleft()
    if len(_early_times) >= MAX_EARLY_PER_MIN:
        return False
    _early_times.append(now)
    return True


# --------------------------------------------------------------------------- detección


def process(st, k, E, now):
    """
    Procesa una actualización de vela 1m (abierta o cerrada).
    Devuelve (nivel, ratio, move, vol, taker, precio, aviso_previo_s) o None.
    """
    t = k["t"]
    qv = float(k["q"])
    tq = float(k["Q"])
    price = float(k["c"])
    closed = bool(k["x"])

    if st.resync:
        # Primer mensaje tras (re)conectar. Su volumen acumulado incluye lo negociado mientras no
        # escuchábamos; sumarlo como "volumen de este minuto" inflaba el ratio y podía disparar
        # una señal (y una operación) falsa. Solo sincronizamos.
        if t < st.cur_t:
            if closed:
                st.closed[t] = qv
            return None
        if t > st.cur_t and st.cur_t:
            st.closed.setdefault(st.cur_t, st.cur_q)
        st.cur_t, st.cur_q, st.cur_tq = t, qv, tq
        if closed:
            st.closed[t] = qv
        st.price = price
        st.snaps.clear()
        st.snaps.append((E, price, st.tot_q, st.tot_tq))
        st.resync = False
        return None

    if t < st.cur_t:                       # actualización tardía de una vela ya superada
        if closed:
            st.closed[t] = qv
        return None

    if t == st.cur_t:
        dq = max(qv - st.cur_q, 0.0)
        dtq = max(tq - st.cur_tq, 0.0)
    else:                                  # vela nueva
        if st.cur_t:
            st.closed.setdefault(st.cur_t, st.cur_q)
            if len(st.closed) > 3 * WINDOW:
                limit = t - 2 * WINDOW * 60000
                for old in [m for m in st.closed if m < limit]:
                    del st.closed[old]
        dq, dtq = qv, tq

    st.cur_t, st.cur_q, st.cur_tq = t, qv, tq
    if closed:
        st.closed[t] = qv
    st.tot_q += dq
    st.tot_tq += dtq
    st.price = price
    st.snaps.append((E, price, st.tot_q, st.tot_tq))

    cutoff = E - ROLL_MS                   # conserva UNA instantánea <= cutoff como referencia
    while len(st.snaps) > 1 and st.snaps[1][0] <= cutoff:
        st.snaps.popleft()

    if E < st.valid_from:
        return None
    ref_ts, _, ref_q, ref_tq = st.snaps[0]
    if E - ref_ts < ROLL_MS * 0.8:         # aún no hay ventana completa (recién conectado)
        return None
    vol = st.tot_q - ref_q
    if vol < MIN_ANY:                      # filtro barato: la inmensa mayoría de mensajes acaba aquí
        return None

    base = baseline(st, t) * ROLL_SECS / 60.0
    ratio = vol / max(base, 1.0)
    lo = min((s[1] for s in st.snaps if s[1] > 0), default=0.0)
    if lo <= 0:
        return None
    move = (price - lo) / lo
    taker = (st.tot_tq - ref_tq) / vol

    if (ratio >= VOL_RATIO and move >= MIN_MOVE and vol >= MIN_QUOTE_VOL
            and now - st.last["pump"] > COOLDOWN):
        age = now - st.last["early"] if now - st.last["early"] < 900 else None
        st.last["pump"] = now
        return ("pump", ratio, move, vol, taker, price, age)

    if (EARLY_ENABLED and ratio >= EARLY_VOL_RATIO and EARLY_MIN_MOVE <= move < MIN_MOVE
            and vol >= EARLY_MIN_QUOTE_VOL and taker >= EARLY_TAKER_BUY
            and now - st.last["early"] > EARLY_COOLDOWN
            and now - st.last["pump"] > EARLY_COOLDOWN
            and early_budget(now)):
        st.last["early"] = now
        return ("early", ratio, move, vol, taker, price, None)

    return None


# --------------------------------------------------------------------------- Telegram


class Notifier:
    """Cola de envío: la lectura del mercado nunca espera a Telegram."""

    def __init__(self, client):
        self.client = client
        self.q = asyncio.Queue()

    def send(self, text):
        self.q.put_nowait(text)

    async def run(self):
        while True:
            text = await self.q.get()
            for attempt in range(4):
                try:
                    r = await self.client.post(
                        f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
                        json={"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": True},
                        timeout=10,
                    )
                    if r.status_code == 429:
                        wait = r.json().get("parameters", {}).get("retry_after", 5)
                        await asyncio.sleep(wait + 1)
                        continue
                    if r.status_code != 200:
                        # no usar raise_for_status(): su mensaje incluye la URL con el token del bot
                        raise RuntimeError(f"HTTP {r.status_code}: {r.text[:200]}")
                    break
                except Exception as e:
                    log.error("Error enviando a Telegram (intento %d): %s: %s",
                              attempt + 1, type(e).__name__, str(e).replace(TELEGRAM_TOKEN, "***"))
                    await asyncio.sleep(2)
            await asyncio.sleep(0.3)      # Telegram admite ~1 mensaje/seg por chat


async def book_context(client, sym):
    """Contexto opcional: equilibrio compras/ventas del libro y spread (20 niveles)."""
    try:
        r = await client.get(f"{REST_BASE}/api/v3/depth", params={"symbol": sym, "limit": 20}, timeout=1.5)
        r.raise_for_status()
        d = r.json()
        bids = [(float(p), float(q)) for p, q in d["bids"]]
        asks = [(float(p), float(q)) for p, q in d["asks"]]
        bid_n = sum(p * q for p, q in bids)
        ask_n = sum(p * q for p, q in asks)
        spread = (asks[0][0] - bids[0][0]) / bids[0][0]
        return f"Libro (20 niveles): {bid_n / (bid_n + ask_n) * 100:.0f}% compras, spread {spread * 100:.2f}%\n"
    except Exception:
        return ""


async def outcome(sym, tier, price0):
    """Solo log: qué hizo el precio después de cada alerta, para que midas si te sirven."""
    waited = 0
    for delay in (60, 180, 300):
        await asyncio.sleep(delay - waited)
        waited = delay
        p = states[sym].price
        if p > 0 and price0 > 0:
            log.info("RESULTADO %s %s a +%ds: %+.2f%%", sym, tier, delay, (p / price0 - 1) * 100)


async def emit(client, notifier, sym, sig):
    tier, ratio, move, vol, taker, price, age = sig
    base = sym[: -len(QUOTE)]
    book = await book_context(client, sym) if BOOK_CONTEXT else ""
    link = f"https://www.binance.com/en/trade/{base}_{QUOTE}"
    body = (
        f"Volumen {ROLL_SECS} s: {ratio:.1f}x el promedio ({vol:,.0f} {QUOTE})\n"
        f"Precio {ROLL_SECS} s: {move * 100:+.2f}%\n"
        f"Compras agresivas: {taker * 100:.0f}%\n"
        f"{book}{link}\n\n"
    )
    if tier == "pump":
        extra = f"Ya te avisé en CALENTAMIENTO hace {age:.0f} s.\n" if age else ""
        text = f"🚀 PUMP EN CURSO: {base}/{QUOTE}\n" + body + extra + "Solo es una alerta. Revisa el gráfico tú mismo."
    else:
        text = (f"⚡ CALENTAMIENTO: {base}/{QUOTE}\nEntra volumen comprador antes de que el precio despegue.\n"
                + body + "Es una señal de probabilidad, no una predicción. Muchas se quedan en nada.")
    notifier.send(text)
    log.info("ALERTA %s %s ratio=%.1f move=%.2f%% vol=%.0f taker=%.0f%% precio=%.8g",
             tier.upper(), sym, ratio, move * 100, vol, taker * 100, price)
    spawn(outcome(sym, tier, price))


# --------------------------------------------------------------------------- Binance


async def fetch_symbols(client):
    for attempt in range(5):
        try:
            r = await client.get(f"{REST_BASE}/api/v3/exchangeInfo", timeout=20)
            r.raise_for_status()
            return [
                s["symbol"]
                for s in r.json()["symbols"]
                if s["status"] == "TRADING"
                and s["quoteAsset"] == QUOTE
                and s.get("isSpotTradingAllowed")
            ]
        except Exception as e:
            log.warning("No pude leer exchangeInfo (%s), reintento %d", e, attempt + 1)
            await asyncio.sleep(10 * (attempt + 1))
    raise RuntimeError("No se pudo obtener la lista de pares de Binance")


async def preload(client, sym, sem):
    """Carga las últimas velas de 1m para tener el promedio de referencia desde el primer segundo."""
    st = states[sym]
    now_ms = int(time.time() * 1000)
    cur_min = now_ms // 60000 * 60000
    async with sem:
        for attempt in range(3):
            try:
                r = await client.get(
                    f"{REST_BASE}/api/v3/klines",
                    params={"symbol": sym, "interval": "1m",
                            "startTime": cur_min - WINDOW * 60000, "limit": WINDOW + 1},
                    timeout=15,
                )
                if r.status_code in (418, 429):
                    await asyncio.sleep(min(int(r.headers.get("Retry-After", "10")), 60))
                    continue
                r.raise_for_status()
                for row in r.json():
                    t = row[0]
                    if t == cur_min:
                        st.cur_t, st.cur_q, st.cur_tq = t, float(row[7]), float(row[10])
                    elif t < cur_min:
                        st.closed[t] = float(row[7])
                return True
            except Exception as e:
                log.debug("preload %s fallo: %s", sym, e)
                await asyncio.sleep(1 + attempt)
    st.valid_from = cur_min + WINDOW * 60000     # sin historial fiable: espera WINDOW minutos en vivo
    return False


async def setup_symbols(client, symbols):
    for s in symbols:
        states.setdefault(s, Sym())
    try:
        r = await client.get(f"{REST_BASE}/api/v3/ticker/price", timeout=20)
        r.raise_for_status()
        for row in r.json():
            st = states.get(row["symbol"])
            if st:
                st.price = float(row["price"])
    except Exception as e:
        log.warning("No pude leer precios iniciales (%s)", e)
    sem = asyncio.Semaphore(10)
    results = await asyncio.gather(*(preload(client, s, sem) for s in symbols))
    log.info("Historial cargado: %d/%d pares", sum(results), len(symbols))


async def watch_group(group, client, notifier, trader=None):
    streams = "/".join(f"{s.lower()}@kline_1m" for s in group)
    url = f"{WS_BASE}/stream?streams={streams}"
    backoff = 5
    last_rx = None
    while True:
        try:
            if last_rx and time.time() - last_rx > 50:
                # Corte largo: se perdieron velas enteras y el promedio de referencia quedaría
                # artificialmente bajo (ratios inflados). Se recarga el historial por REST.
                log.info("Corte de %.0f s: recargo historial de %d pares", time.time() - last_rx, len(group))
                sem = asyncio.Semaphore(5)
                await asyncio.gather(*(preload(client, s, sem) for s in group))
            async with websockets.connect(url, ping_interval=20, max_size=2**22) as ws:
                log.info("Conectado a %d pares", len(group))
                backoff = 5
                for s in group:                       # ventana nueva tras (re)conectar
                    st = states[s]
                    st.snaps.clear()
                    st.resync = True
                async for raw in ws:
                    last_rx = time.time()
                    try:
                        msg = json.loads(raw)
                        if msg.get("stream") == "!serverShutdown":
                            log.info("Binance pide reconectar (serverShutdown)")
                            break
                        data = msg.get("data", {})
                        k = data.get("k")
                        if not k:
                            continue
                        st = states.get(k["s"])
                        if st is None:
                            continue
                        sig = process(st, k, data["E"], time.time())
                        lag_ms = int(time.time() * 1000) - data["E"]
                    except (KeyError, ValueError, TypeError) as e:
                        log.debug("Mensaje ignorado: %s", e)
                        continue
                    if sig:
                        if trader:        # primero la orden: emit() espera al libro de órdenes (hasta 1,5 s)
                            spawn(trader.on_signal(k["s"], sig, lag_ms))
                        spawn(emit(client, notifier, k["s"], sig))
            await asyncio.sleep(1)
        except Exception as e:
            log.warning("Conexión caída (%s). Reintento en %ds", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 120)


async def refresh_symbols(client, notifier, known, trader=None):
    """Cada REFRESH_SECS busca pares recién listados y empieza a vigilarlos."""
    while True:
        await asyncio.sleep(REFRESH_SECS)
        try:
            fresh = await fetch_symbols(client)
        except Exception as e:
            log.warning("Refresco de pares fallido: %s", e)
            continue
        if trader:
            try:
                await trader.load_contracts()
                fresh = [s for s in fresh if trader.to_bx(s)]
            except Exception as e:
                log.warning("Refresco de contratos BingX fallido: %s", e)
        new = [s for s in fresh if s not in known]
        if not new:
            continue
        log.info("Pares nuevos: %s", ", ".join(new))
        known.update(new)
        await setup_symbols(client, new)
        for i in range(0, len(new), STREAMS_PER_CONN):
            spawn(watch_group(new[i:i + STREAMS_PER_CONN], client, notifier, trader))


async def main():
    async with httpx.AsyncClient() as client:
        notifier = Notifier(client)
        spawn(notifier.run())
        trader = None
        symbols = await fetch_symbols(client)
        if TRADE_MODE != "off":
            trader = Trader(notifier.send)
            await trader.setup()
            symbols = [s for s in symbols if trader.to_bx(s)]    # solo pares que se pueden operar en BingX
        log.info("Escaneando %d pares %s", len(symbols), QUOTE)
        await setup_symbols(client, symbols)
        notifier.send(
            f"Bot iniciado: {len(symbols)} pares {QUOTE}, ventana móvil de {ROLL_SECS} s, "
            f"aviso CALENTAMIENTO {'activo' if EARLY_ENABLED else 'desactivado'}. "
            f"Trading BingX: {TRADE_MODE}."
        )
        if trader:
            trader.start_background([trader.to_bx(s) for s in symbols])
        known = set(symbols)
        groups = [symbols[i:i + STREAMS_PER_CONN] for i in range(0, len(symbols), STREAMS_PER_CONN)]
        await asyncio.gather(
            *(watch_group(g, client, notifier, trader) for g in groups),
            refresh_symbols(client, notifier, known, trader),
        )


if __name__ == "__main__":
    asyncio.run(main())
