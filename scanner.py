"""
Escáner de volumen sobre Binance FUTURES (USDT-M) por WebSocket.
- Evalúa en CADA actualización de la vela 1m (≈250 ms), no solo al cierre -> entra horas antes que esperar el cierre.
- Usa el volumen taker-compra del propio kline (campo Q): sin llamadas REST extra.
- Solo pares que existen en BingX.
"""
import asyncio
import collections
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Callable, Dict

import httpx
import websockets

import config

log = logging.getLogger("scanner")


@dataclass
class Signal:
    binance_symbol: str
    symbol: str          # BingX
    direction: str
    ratio: float
    move: float
    quote_vol: float
    taker: float
    close_pos: float
    price: float
    lag: float           # segundos entre evento Binance y recepción local
    ts: float = field(default_factory=time.time)   # momento en que se generó la señal


class Scanner:
    def __init__(self, mapping: Dict[str, str], on_signal: Callable):
        self.map = mapping                    # BTCUSDT -> BTC-USDT
        self.on_signal = on_signal
        self.hist: Dict[str, collections.deque] = {}
        self.fired_candle: Dict[str, int] = {}
        self.last_fire: Dict[str, float] = {}
        self.btc = collections.deque(maxlen=6)  # cierres 1m BTC
        self.btc_open_ref = 0.0
        self.msgs = 0
        self.clock_off = 0.0                    # reloj local - reloj Binance (s)
        self._tasks = set()                     # referencias para que no se recolecten las tareas

    async def sync_clock(self):
        """Mide el desfase del reloj local vs Binance para que el filtro de 'lag' no descarte todo por error."""
        try:
            async with httpx.AsyncClient(timeout=10, base_url=config.BINANCE_FAPI) as c:
                t0 = time.time()
                r = await c.get("/fapi/v1/time")
                t1 = time.time()
            self.clock_off = (t0 + t1) / 2 - r.json()["serverTime"] / 1000
            log.info("Desfase de reloj vs Binance: %+.0f ms", self.clock_off * 1000)
        except Exception as e:
            log.warning("No pude medir el reloj de Binance: %s", e)

    # ---- semilla de histórico ----
    async def seed(self):
        sem = asyncio.Semaphore(5)
        async with httpx.AsyncClient(timeout=15, base_url=config.BINANCE_FAPI) as c:
            async def one(sym):
                async with sem:
                    for _ in range(3):
                        try:
                            r = await c.get("/fapi/v1/klines",
                                            params={"symbol": sym, "interval": "1m", "limit": config.WINDOW + 2})
                            if r.status_code in (403, 451):
                                raise RuntimeError(
                                    f"Binance Futures bloqueado desde esta región (HTTP {r.status_code}). "
                                    "Cambia la región del servicio en Railway (UE/Asia).")
                            r.raise_for_status()
                            ks = r.json()[:-1][-config.WINDOW:]   # solo velas cerradas
                            self.hist[sym] = collections.deque((float(k[7]) for k in ks), maxlen=config.WINDOW)
                            if sym == "BTCUSDT":
                                for k in ks[-6:]:
                                    self.btc.append(float(k[4]))
                            await asyncio.sleep(0.05)
                            return
                        except RuntimeError:
                            raise
                        except Exception:
                            await asyncio.sleep(1)
            await asyncio.gather(*(one(s) for s in self.map))
        log.info("Histórico listo para %d pares", len(self.hist))

    def btc_change(self) -> float:
        if len(self.btc) < 2:
            return 0.0
        return (self.btc[-1] - self.btc[0]) / self.btc[0]

    # ---- evaluación ----
    def evaluate(self, sym: str, k: dict, lag: float, now: float):
        hist = self.hist.get(sym)
        if hist is None or len(hist) < config.WINDOW:
            return None
        t = k["t"]
        if self.fired_candle.get(sym) == t or now - self.last_fire.get(sym, 0) < config.COOLDOWN:
            return None
        o, h, l, c = float(k["o"]), float(k["h"]), float(k["l"]), float(k["c"])
        qv, tq = float(k["q"]), float(k["Q"])
        if o <= 0 or qv < config.MIN_QUOTE_VOL:
            return None
        avg = sum(hist) / len(hist)
        ratio = qv / avg if avg > 0 else 0.0
        if ratio < config.VOL_RATIO:
            return None
        move = (c - o) / o
        taker = tq / qv if qv > 0 else 0.5
        rng = h - l
        pos = (c - l) / rng if rng > 0 else 0.5
        direction = None
        if config.MIN_MOVE <= move <= config.MAX_MOVE and taker >= config.MIN_TAKER \
                and pos >= config.MIN_CLOSE_POS:
            direction = "LONG"
        elif config.ALLOW_SHORT and -config.MAX_MOVE <= move <= -config.MIN_MOVE \
                and (1 - taker) >= config.MIN_TAKER and pos <= 1 - config.MIN_CLOSE_POS:
            direction = "SHORT"
        if not direction:
            return None
        btc = self.btc_change()
        if direction == "LONG" and btc <= -config.BTC_FILTER_PCT:
            return None
        if direction == "SHORT" and btc >= config.BTC_FILTER_PCT:
            return None
        if lag > config.MAX_SIGNAL_AGE_S:
            return None
        self.fired_candle[sym] = t
        self.last_fire[sym] = now
        return Signal(sym, self.map[sym], direction, ratio, move, qv,
                      taker if direction == "LONG" else 1 - taker, pos, c, lag)

    def handle(self, data: dict):
        k = data.get("k")
        if not k:
            return
        sym = k["s"]
        now = time.time()
        if sym == "BTCUSDT" and k["x"]:
            self.btc.append(float(k["c"]))
        if sym in self.map:
            lag = max(0.0, now - data.get("E", now * 1000) / 1000 - self.clock_off)
            sig = self.evaluate(sym, k, lag, now)
            if sig:
                t = asyncio.create_task(self.on_signal(sig))
                self._tasks.add(t)
                t.add_done_callback(self._tasks.discard)
        if k["x"] and sym in self.hist:
            self.hist[sym].append(float(k["q"]))

    # ---- websockets ----
    async def _watch(self, group):
        url = f"{config.BINANCE_FWS}/stream?streams=" + "/".join(f"{s.lower()}@kline_1m" for s in group)
        backoff = 3
        while True:
            try:
                async with websockets.connect(url, ping_interval=20, max_size=2 ** 22) as ws:
                    log.info("WS conectado (%d streams)", len(group))
                    backoff = 3
                    async for raw in ws:
                        self.msgs += 1
                        try:
                            self.handle(json.loads(raw).get("data", {}))
                        except Exception:
                            log.exception("Error procesando mensaje WS (se ignora)")
            except Exception as e:
                log.warning("WS caído (%s). Reintento en %ds", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)

    async def run(self):
        syms = list(self.map)
        if "BTCUSDT" not in syms:
            syms.append("BTCUSDT")
        n = config.STREAMS_PER_CONN
        await asyncio.gather(*(self._watch(syms[i:i + n]) for i in range(0, len(syms), n)))
