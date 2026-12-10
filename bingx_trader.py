"""
Ejecución en BingX (futuros perpetuos USDT-M) a partir de las señales de bot.py.

Diseño pensado para latencia y para no perder dinero por fallos del propio bot:
  * UNA sola llamada abre la posición: orden MARKET con stopLoss y takeProfit adjuntos.
    El SL/TP vive en el servidor de BingX; si el bot se cae, la posición sigue protegida.
  * Conexión HTTPS persistente (keep-alive de 60 s + ping cada 15 s): la primera orden
    no paga el handshake TLS.
  * Apalancamiento y margen aislado se preparan en segundo plano, antes de que haga falta.
  * Solo se opera en largo (las señales son subidas).

TRADE_MODE:
  off  -> no hace nada (por defecto)
  test -> envía la orden a /trade/order/test: valida firma y parámetros, NO ejecuta
  live -> opera de verdad (con BINGX_BASE=https://open-api-vst.bingx.com es la cuenta DEMO)
"""
import asyncio
import hashlib
import hmac
import json
import logging
import math
import os
import time

import httpx

log = logging.getLogger("trader")

TRADE_MODE = os.environ.get("TRADE_MODE", "off").lower()            # off | test | live
BINGX_BASE = os.environ.get("BINGX_BASE", "https://open-api.bingx.com")
API_KEY = os.environ.get("BINGX_API_KEY", "")
API_SECRET = os.environ.get("BINGX_API_SECRET", "")

TRADE_TIERS = {t.strip() for t in os.environ.get("TRADE_TIERS", "pump").split(",") if t.strip()}
MARGIN_USDT = float(os.environ.get("MARGIN_USDT", "10"))            # margen por operación
LEVERAGE = int(os.environ.get("LEVERAGE", "3"))
SL_PCT = float(os.environ.get("SL_PCT", "0.02"))                    # stop-loss sobre el PRECIO (2 %)
TP_PCT = float(os.environ.get("TP_PCT", "0.04"))                    # take-profit sobre el precio (4 %)
TIME_STOP_SECS = int(os.environ.get("TIME_STOP_SECS", "300"))       # cierra a mercado si no salta SL/TP
MAX_OPEN = int(os.environ.get("MAX_OPEN", "2"))                     # posiciones simultáneas
MAX_DAILY_LOSS = float(os.environ.get("MAX_DAILY_LOSS_USDT", "20")) # pérdida diaria que pausa el bot
MAX_ENTRY_DEV = float(os.environ.get("MAX_ENTRY_DEV", "0.01"))      # desvío máx. BingX vs señal Binance
PRECHECK = os.environ.get("PRECHECK", "1") == "1"                   # 1 consulta de precio antes de entrar

ORDER_PATH = "/openApi/swap/v2/trade/order"

_tasks = set()


def spawn(coro):
    t = asyncio.create_task(coro)
    _tasks.add(t)
    t.add_done_callback(_tasks.discard)
    return t


class BingxError(Exception):
    def __init__(self, code, msg):
        super().__init__(f"{code}: {msg}")
        self.code = code
        self.msg = msg


def _fmt(x, decimals):
    return f"{x:.{decimals}f}"


class Trader:
    def __init__(self, notify):
        self.notify = notify                       # callable(str) -> Telegram
        self.http = httpx.AsyncClient(
            base_url=BINGX_BASE,
            timeout=httpx.Timeout(5.0),
            limits=httpx.Limits(max_connections=10, max_keepalive_connections=10, keepalive_expiry=60),
        )
        self.contracts = {}                        # "BTC-USDT" -> reglas del contrato
        self.hedge = True                          # modo de posición de la cuenta
        self.prepared = set()
        self.open = {}                             # símbolo BingX -> datos de la operación
        self.pending = set()
        self.halted = False
        self.day = None
        self.day_start = None

    # ------------------------------------------------------------------ HTTP firmado

    async def req(self, method, path, params=None, signed=True):
        items = dict(params or {})
        headers = {}
        if signed:
            items["timestamp"] = int(time.time() * 1000)
            items["recvWindow"] = 5000
            pairs = sorted(items.items())
            raw = "&".join(f"{k}={v}" for k, v in pairs)      # se firma el texto SIN codificar
            sig = hmac.new(API_SECRET.encode(), raw.encode(), hashlib.sha256).hexdigest()
            pairs.append(("signature", sig))                  # httpx codifica los valores al enviar
            headers["X-BX-APIKEY"] = API_KEY
        else:
            pairs = list(items.items())
        r = await self.http.request(method, path, params=pairs, headers=headers)
        try:
            j = r.json()
        except ValueError:
            raise BingxError(r.status_code, r.text[:200])
        if r.status_code != 200 or j.get("code", 0) != 0:
            raise BingxError(j.get("code", r.status_code), j.get("msg", ""))
        return j.get("data")

    # ------------------------------------------------------------------ arranque

    async def setup(self):
        if TRADE_MODE in ("test", "live") and not (API_KEY and API_SECRET):
            raise RuntimeError("Faltan BINGX_API_KEY / BINGX_API_SECRET")
        await self.load_contracts()
        d = await self.req("GET", "/openApi/swap/v1/positionSide/dual")
        self.hedge = str((d or {}).get("dualSidePosition", "true")).lower() == "true"
        log.info("BingX modo=%s base=%s contratos=%d posición=%s",
                 TRADE_MODE, BINGX_BASE, len(self.contracts), "hedge" if self.hedge else "one-way")

    async def load_contracts(self):
        data = await self.req("GET", "/openApi/swap/v2/quote/contracts", signed=False)
        c = {}
        for s in data or []:
            sym = s.get("symbol", "")
            if not sym.endswith("-USDT"):
                continue
            if str(s.get("status", "1")) != "1" or str(s.get("apiStateOpen", "true")).lower() == "false":
                continue
            c[sym] = {
                "qp": int(s.get("quantityPrecision", 0)),
                "pp": int(s.get("pricePrecision", 4)),
                "minq": float(s.get("tradeMinQuantity", 0) or 0),
                "minusdt": float(s.get("tradeMinUSDT", 0) or 0),
            }
        self.contracts = c

    def to_bx(self, binance_symbol, quote="USDT"):
        bx = f"{binance_symbol[:-len(quote)]}-{quote}"
        return bx if bx in self.contracts else None

    def start_background(self, bx_symbols):
        spawn(self.keepalive())
        spawn(self.risk_loop())
        if TRADE_MODE == "live":
            spawn(self.monitor())
            spawn(self.prewarm(bx_symbols))

    async def keepalive(self):
        """Mantiene viva la conexión TLS para que la primera orden no pague el handshake."""
        while True:
            try:
                await self.req("GET", "/openApi/swap/v2/server/time", signed=False)
            except Exception:
                pass
            await asyncio.sleep(15)

    async def prewarm(self, bx_symbols):
        for bx in bx_symbols:
            try:
                await self.prepare(bx)
            except Exception as e:
                log.debug("prewarm %s: %s", bx, e)
            await asyncio.sleep(0.35)

    async def prepare(self, bx):
        """Margen aislado + apalancamiento fijo. Si no se puede garantizar, no se opera ese par."""
        if bx in self.prepared:
            return
        side = "LONG" if self.hedge else "BOTH"
        try:
            await self.req("POST", "/openApi/swap/v2/trade/marginType",
                           {"symbol": bx, "marginType": "ISOLATED"})
        except BingxError as e:
            log.debug("marginType %s: %s", bx, e)       # suele fallar si ya estaba aislado
        try:
            await self.req("POST", "/openApi/swap/v2/trade/leverage",
                           {"symbol": bx, "side": side, "leverage": LEVERAGE})
        except BingxError as e:
            d = await self.req("GET", "/openApi/swap/v2/trade/leverage", {"symbol": bx})
            cur = int(float((d or {}).get("longLeverage", 0)))
            if cur != LEVERAGE:
                raise BingxError(e.code, f"no pude fijar {LEVERAGE}x en {bx} (actual {cur}x)")
        self.prepared.add(bx)

    # ------------------------------------------------------------------ entrada

    async def on_signal(self, sym, sig, lag_ms):
        tier, ratio, move, vol, taker, price, _ = sig
        if TRADE_MODE == "off" or tier not in TRADE_TIERS:
            return
        t0 = time.perf_counter()
        bx = self.to_bx(sym)
        if not bx:
            log.info("TRADE omitido %s: sin perpetuo en BingX", sym)
            return
        if self.halted:
            log.info("TRADE omitido %s: pausado por pérdida diaria", bx)
            return
        if bx in self.open or bx in self.pending:
            return
        if len(self.open) + len(self.pending) >= MAX_OPEN:
            log.info("TRADE omitido %s: ya hay %d operaciones", bx, len(self.open) + len(self.pending))
            return
        self.pending.add(bx)
        try:
            await self._enter(bx, tier, price, lag_ms, t0)
        except BingxError as e:
            log.error("TRADE fallo %s: %s", bx, e)
            self.notify(f"⚠️ No pude abrir {bx}: {e}")
        except Exception:
            log.exception("TRADE error inesperado %s", bx)
        finally:
            self.pending.discard(bx)

    async def _enter(self, bx, tier, sig_price, lag_ms, t0):
        info = self.contracts[bx]
        if TRADE_MODE == "live":
            await self.prepare(bx)
        p = sig_price
        if PRECHECK:
            d = await self.req("GET", "/openApi/swap/v2/quote/price", {"symbol": bx}, signed=False)
            if isinstance(d, list):
                d = d[0]
            p = float(d["price"])
            dev = p / sig_price - 1
            if abs(dev) > MAX_ENTRY_DEV:
                log.info("TRADE omitido %s: BingX %.8g vs señal %.8g (%+.2f%%)", bx, p, sig_price, dev * 100)
                self.notify(f"↩️ Omito {bx}: el precio en BingX difiere {dev * 100:+.2f}% de la señal.")
                return

        qp, pp = info["qp"], info["pp"]
        qty = math.floor(MARGIN_USDT * LEVERAGE / p * 10 ** qp + 1e-9) / 10 ** qp
        if qty <= 0 or qty < info["minq"] or qty * p < info["minusdt"]:
            log.info("TRADE omitido %s: cantidad %s por debajo del mínimo del contrato", bx, qty)
            return
        sl = _fmt(p * (1 - SL_PCT), pp)
        tp = _fmt(p * (1 + TP_PCT), pp)
        params = {
            "symbol": bx, "side": "BUY", "type": "MARKET",
            "positionSide": "LONG" if self.hedge else "BOTH",
            "quantity": _fmt(qty, qp),
            "stopLoss": '{"type":"STOP_MARKET","stopPrice":%s,"workingType":"MARK_PRICE"}' % sl,
            "takeProfit": '{"type":"TAKE_PROFIT_MARKET","stopPrice":%s,"workingType":"MARK_PRICE"}' % tp,
        }
        path = ORDER_PATH + ("/test" if TRADE_MODE == "test" else "")
        resp = await self.req("POST", path, params)
        ms = (time.perf_counter() - t0) * 1000

        order = (resp or {}).get("order", resp) if isinstance(resp, dict) else {}
        try:
            entry = float(order.get("avgPrice") or 0) or p
        except (TypeError, ValueError):
            entry = p
        log.info("ENTRADA %s %s modo=%s qty=%s entrada=%.8g SL=%s TP=%s | señal→orden %.0f ms "
                 "(retraso Binance→bot %d ms)", tier.upper(), bx, TRADE_MODE, params["quantity"], entry,
                 sl, tp, ms, lag_ms)
        if TRADE_MODE == "live":
            self.open[bx] = {"t": time.time(), "qty": qty, "qp": qp, "entry": entry, "seen": False,
                             "closing": False}
        tag = "PRUEBA (no ejecutada)" if TRADE_MODE == "test" else "ABIERTA"
        self.notify(f"🤖 {tag}: LONG {bx}\nCantidad {params['quantity']} · entrada ~{entry:.8g}\n"
                    f"SL {sl} · TP {tp} · {LEVERAGE}x aislado\nOrden enviada {ms:.0f} ms tras la señal.")

    # ------------------------------------------------------------------ salida

    async def monitor(self):
        """Vigila las posiciones: detecta cierres por SL/TP y aplica el cierre por tiempo."""
        while True:
            await asyncio.sleep(2)
            if not self.open:
                continue
            try:
                pos = await self.req("GET", "/openApi/swap/v2/user/positions")
            except Exception as e:
                log.warning("positions: %s", e)
                continue
            amt = {}
            for p in pos or []:
                try:
                    a = abs(float(p.get("positionAmt", 0) or 0))
                except (TypeError, ValueError):
                    continue
                if a > 0:
                    amt[p.get("symbol")] = amt.get(p.get("symbol"), 0.0) + a
            now = time.time()
            for bx, tr in list(self.open.items()):
                if tr["closing"]:
                    continue
                a = amt.get(bx)
                if a:
                    tr["seen"] = True
                    if now - tr["t"] >= TIME_STOP_SECS:
                        tr["closing"] = True
                        spawn(self.close_position(bx, a, f"cierre por tiempo ({TIME_STOP_SECS} s)"))
                elif tr["seen"] or now - tr["t"] > 15:
                    await self.finish(bx, "cerrada por SL/TP")

    async def close_position(self, bx, amt, why):
        tr = self.open.get(bx)
        qp = self.contracts[bx]["qp"]
        params = {"symbol": bx, "side": "SELL", "type": "MARKET", "quantity": _fmt(amt, qp)}
        if self.hedge:
            params["positionSide"] = "LONG"
        else:
            params["positionSide"] = "BOTH"
            params["reduceOnly"] = "true"
        try:
            await self.req("POST", ORDER_PATH, params)
        except BingxError as e:
            log.error("CIERRE fallo %s: %s", bx, e)
            self.notify(f"🚨 NO pude cerrar {bx}: {e}\nCiérrala a mano en BingX.")
            if tr:
                tr["closing"] = False
            return
        await self.finish(bx, why)

    async def finish(self, bx, why):
        try:
            await self.req("DELETE", "/openApi/swap/v2/trade/allOpenOrders", {"symbol": bx})
        except Exception as e:
            log.debug("cancel órdenes %s: %s", bx, e)
        tr = self.open.pop(bx, None)
        if tr:
            log.info("CERRADA %s: %s tras %.0f s", bx, why, time.time() - tr["t"])
            self.notify(f"✅ {bx}: {why}.")

    # ------------------------------------------------------------------ riesgo

    async def risk_loop(self):
        """Pausa las entradas nuevas si el equity cae más de MAX_DAILY_LOSS desde el inicio del día (UTC)."""
        while True:
            try:
                d = await self.req("GET", "/openApi/swap/v2/user/balance")
                b = d.get("balance", d) if isinstance(d, dict) else {}
                eq = float(b.get("equity") or b.get("balance"))
                day = time.strftime("%Y-%m-%d", time.gmtime())
                if day != self.day:
                    self.day, self.day_start, self.halted = day, eq, False
                if not self.halted and self.day_start - eq >= MAX_DAILY_LOSS:
                    self.halted = True
                    self.notify(f"⛔ Pérdida del día {self.day_start - eq:.2f} USDT ≥ límite {MAX_DAILY_LOSS:.2f}. "
                                f"No abriré más operaciones hoy. Las abiertas siguen con su SL/TP.")
            except Exception as e:
                log.warning("balance: %s", e)
            await asyncio.sleep(20)
