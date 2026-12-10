"""
Ejecución en BingX (futuros perpetuos USDT-M) a partir de las señales de bot.py.

Diseño pensado para latencia y para no perder dinero por fallos del propio bot:
  * UNA sola llamada abre la posición: orden MARKET con stopLoss y takeProfit adjuntos.
    El SL/TP vive en el servidor de BingX; si el bot se cae, la posición sigue protegida.
  * Conexión HTTPS persistente (keep-alive de 60 s + ping cada 15 s): la primera orden
    no paga el handshake TLS. El mismo ping sincroniza el reloj con BingX.
  * Apalancamiento y margen aislado se preparan en segundo plano y se VERIFICAN antes de operar.
  * Solo se opera en largo (las señales son subidas).

Protecciones para dinero real (v3):
  * Si la orden se envía pero no llega respuesta (timeout, 5xx), se asume que PUDO ejecutarse
    y se vigila la posición en vez de olvidarla.
  * Tras abrir, comprueba que el stop-loss existe de verdad en BingX; si no, cierra a mercado.
  * Estado en disco (volumen de Railway): un reinicio no resetea el límite de pérdida diaria
    ni deja huérfanas las posiciones abiertas (el cierre por tiempo se retoma).
  * Límite de operaciones por día, señales con retraso descartadas, PRECHECK obligatorio en live.
  * No toca pares en los que tengas posiciones abiertas a mano.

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
REAL_MONEY = TRADE_MODE == "live" and "vst" not in BINGX_BASE

TRADE_TIERS = {t.strip() for t in os.environ.get("TRADE_TIERS", "pump").split(",") if t.strip()}
MARGIN_USDT = float(os.environ.get("MARGIN_USDT", "10"))            # margen por operación
LEVERAGE = int(os.environ.get("LEVERAGE", "3"))
SL_PCT = float(os.environ.get("SL_PCT", "0.02"))                    # stop-loss sobre el PRECIO (2 %)
TP_PCT = float(os.environ.get("TP_PCT", "0.04"))                    # take-profit sobre el precio (4 %)
TIME_STOP_SECS = int(os.environ.get("TIME_STOP_SECS", "300"))       # cierra a mercado si no salta SL/TP
MAX_OPEN = int(os.environ.get("MAX_OPEN", "2"))                     # posiciones simultáneas
MAX_DAILY_LOSS = float(os.environ.get("MAX_DAILY_LOSS_USDT", "20")) # pérdida diaria que pausa el bot
MAX_TRADES_DAY = int(os.environ.get("MAX_TRADES_DAY", "10"))        # operaciones por día UTC (0 = sin límite)
MAX_ENTRY_DEV = float(os.environ.get("MAX_ENTRY_DEV", "0.01"))      # desvío máx. BingX vs señal Binance
MAX_SIGNAL_LAG_MS = int(os.environ.get("MAX_SIGNAL_LAG_MS", "1500"))  # no opera señales que llegan tarde
PRECHECK_ENV = os.environ.get("PRECHECK", "1") == "1"
PRECHECK = PRECHECK_ENV or TRADE_MODE == "live"                     # en live SIEMPRE se mira el precio de BingX
VERIFY_SL = os.environ.get("VERIFY_SL", "1") == "1"                 # comprueba que el SL existe tras abrir
STATE_PATH = os.environ.get("STATE_PATH") or os.path.join(
    os.environ.get("RAILWAY_VOLUME_MOUNT_PATH", "."), "trader_state.json")

ORDER_PATH = "/openApi/swap/v2/trade/order"
POSITIONS_PATH = "/openApi/swap/v2/user/positions"
AMBIGUOUS_CODES = {100500, 100503}       # errores internos de BingX: la orden pudo ejecutarse o no

_tasks = set()


def spawn(coro):
    t = asyncio.create_task(coro)
    _tasks.add(t)
    t.add_done_callback(_tasks.discard)
    return t


class BingxError(Exception):
    """BingX respondió con un error: la operación NO se realizó."""

    def __init__(self, code, msg):
        super().__init__(f"{code}: {msg}")
        self.code = code
        self.msg = msg


class BingxUnknown(BingxError):
    """Respuesta de servidor caído/ocupado (5xx): no se sabe si la operación se realizó."""


def _fmt(x, decimals):
    return f"{x:.{decimals}f}"


def _utc_day():
    return time.strftime("%Y-%m-%d", time.gmtime())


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
        self.foreign = set()                       # posiciones LONG que no abrió el bot
        self.halted = False
        self.day = None
        self.day_start = None
        self.trades_today = 0
        self.ts_offset = 0                         # ms: reloj de BingX - reloj local
        self._saved_open = {}

    # ------------------------------------------------------------------ HTTP firmado

    async def req(self, method, path, params=None, signed=True):
        items = dict(params or {})
        headers = {}
        if signed:
            items["timestamp"] = int(time.time() * 1000) + self.ts_offset
            items["recvWindow"] = 5000
            pairs = sorted(items.items())
            raw = "&".join(f"{k}={v}" for k, v in pairs)      # se firma el texto SIN codificar
            sig = hmac.new(API_SECRET.encode(), raw.encode(), hashlib.sha256).hexdigest()
            pairs.append(("signature", sig))                  # httpx codifica los valores al enviar
            headers["X-BX-APIKEY"] = API_KEY
        else:
            pairs = list(items.items())
        r = await self.http.request(method, path, params=pairs, headers=headers)
        if r.status_code >= 500:
            raise BingxUnknown(r.status_code, r.text[:200])
        try:
            j = r.json()
        except ValueError:
            raise BingxError(r.status_code, r.text[:200])
        if r.status_code != 200 or j.get("code", 0) != 0:
            code = j.get("code", r.status_code)
            cls = BingxUnknown if code in AMBIGUOUS_CODES else BingxError
            raise cls(code, j.get("msg", ""))
        return j.get("data")

    async def sync_time(self):
        try:
            t0 = time.time()
            d = await self.req("GET", "/openApi/swap/v2/server/time", signed=False)
            t1 = time.time()
            srv = int((d or {}).get("serverTime", 0))
            if srv:
                off = int(srv - (t0 + t1) / 2 * 1000)
                if abs(off - self.ts_offset) > 1000:
                    log.info("Reloj: desfase con BingX %+d ms (corregido)", off)
                self.ts_offset = off
        except Exception as e:
            log.debug("server/time: %s", e)

    # ------------------------------------------------------------------ estado persistente

    def _save(self):
        data = {
            "day": self.day, "day_start": self.day_start, "halted": self.halted,
            "trades_today": self.trades_today,
            "open": {bx: {"t": tr["t"], "entry": tr["entry"]} for bx, tr in self.open.items()},
        }
        try:
            tmp = STATE_PATH + ".tmp"
            with open(tmp, "w") as f:
                json.dump(data, f)
            os.replace(tmp, STATE_PATH)
        except OSError as e:
            log.warning("No pude guardar el estado en %s: %s", STATE_PATH, e)

    def _load(self):
        if not (os.environ.get("STATE_PATH") or os.environ.get("RAILWAY_VOLUME_MOUNT_PATH")):
            log.warning("Sin volumen: si el bot se reinicia, olvida la pérdida del día y las posiciones abiertas.")
        try:
            with open(STATE_PATH) as f:
                data = json.load(f)
        except FileNotFoundError:
            log.info("Sin estado previo en %s", STATE_PATH)
            return
        except (OSError, ValueError) as e:
            log.warning("Estado ilegible en %s (%s); empiezo de cero", STATE_PATH, e)
            return
        if data.get("day") == _utc_day():
            self.day = data["day"]
            self.day_start = data.get("day_start")
            self.halted = bool(data.get("halted"))
            self.trades_today = int(data.get("trades_today") or 0)
        self._saved_open = data.get("open") or {}
        log.info("Estado recuperado: día=%s pérdida-inicio=%s pausado=%s operaciones=%d abiertas=%d",
                 self.day, self.day_start, self.halted, self.trades_today, len(self._saved_open))

    def _roll_day(self):
        day = _utc_day()
        if day != self.day:
            self.day, self.day_start, self.halted, self.trades_today = day, None, False, 0
            self._save()

    @staticmethod
    def _new_trade(t, qty, entry, unknown=False):
        return {"t": t, "qty": qty, "entry": entry, "seen": False, "closing": False,
                "unknown": unknown, "force": None, "fails": 0, "next_try": 0.0, "last_alert": 0.0}

    # ------------------------------------------------------------------ arranque

    async def setup(self):
        if TRADE_MODE in ("test", "live") and not (API_KEY and API_SECRET):
            raise RuntimeError("Faltan BINGX_API_KEY / BINGX_API_SECRET")
        if TRADE_MODE == "live" and not PRECHECK_ENV:
            log.warning("PRECHECK=0 ignorado en live: siempre se comprueba el precio en BingX antes de entrar")
        await self.sync_time()
        await self.load_contracts()
        d = await self.req("GET", "/openApi/swap/v1/positionSide/dual")
        self.hedge = str((d or {}).get("dualSidePosition", "true")).lower() == "true"
        self._load()
        if TRADE_MODE == "live":
            await self.reconcile()
        log.info("BingX modo=%s base=%s contratos=%d posición=%s estado=%s",
                 TRADE_MODE, BINGX_BASE, len(self.contracts), "hedge" if self.hedge else "one-way", STATE_PATH)
        if REAL_MONEY:
            self.notify(f"⚠️ Trading con DINERO REAL en BingX: {MARGIN_USDT:g} USDT x{LEVERAGE}, "
                        f"máx. {MAX_OPEN} a la vez, {MAX_TRADES_DAY or 'sin límite de'} operaciones/día, "
                        f"pausa si pierde {MAX_DAILY_LOSS:g} USDT en el día.")

    async def reconcile(self):
        """Tras un reinicio: retoma las posiciones que abrió el bot y aparta las manuales."""
        pos = await self.long_positions()
        for bx, amt in pos.items():
            s = self._saved_open.get(bx)
            if s and bx in self.contracts:
                self.open[bx] = self._new_trade(float(s.get("t") or time.time()), amt,
                                                float(s.get("entry") or 0))
            else:
                self.foreign.add(bx)
        gone = [bx for bx in self._saved_open if bx not in pos]
        for bx in gone:                            # se cerraron (SL/TP) mientras el bot estaba parado
            try:
                await self.req("DELETE", "/openApi/swap/v2/trade/allOpenOrders", {"symbol": bx})
            except Exception as e:
                log.debug("cancel órdenes %s: %s", bx, e)
        if gone:
            self.notify(f"ℹ️ Mientras el bot estaba parado se cerraron: {', '.join(sorted(gone))}.")
        self._save()
        if self.open:
            self.notify(f"♻️ Retomo tras reiniciar: {', '.join(sorted(self.open))}. "
                        f"Sigo vigilando su SL y el cierre por tiempo.")
        if self.foreign:
            self.notify(f"ℹ️ Hay posiciones LONG que no abrió el bot ({', '.join(sorted(self.foreign))}). "
                        f"No las toco y no opero esos pares. Lo ideal es una subcuenta solo para el bot.")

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
        """Mantiene viva la conexión TLS y, de paso, el reloj sincronizado con BingX."""
        while True:
            await self.sync_time()
            await asyncio.sleep(15)

    async def prewarm(self, bx_symbols):
        for bx in bx_symbols:
            try:
                await self.prepare(bx)
            except Exception as e:
                log.debug("prewarm %s: %s", bx, e)
            await asyncio.sleep(0.6)               # 3 llamadas por par: sin prisa, para no rozar límites

    async def prepare(self, bx):
        """Margen aislado + apalancamiento fijo, verificados. Si no se puede garantizar, no se opera ese par."""
        if bx in self.prepared:
            return
        side = "LONG" if self.hedge else "BOTH"
        try:
            await self.req("POST", "/openApi/swap/v2/trade/marginType",
                           {"symbol": bx, "marginType": "ISOLATED"})
        except BingxError as e:
            log.debug("marginType %s: %s", bx, e)       # suele fallar si ya estaba aislado
        d = await self.req("GET", "/openApi/swap/v2/trade/marginType", {"symbol": bx})
        mt = str((d or {}).get("marginType", "")).upper()
        if mt != "ISOLATED":                           # en cruzado, una mala operación arriesga TODA la cuenta
            raise BingxError("margen", f"{bx} no está en margen aislado ({mt or 'desconocido'})")
        try:
            await self.req("POST", "/openApi/swap/v2/trade/leverage",
                           {"symbol": bx, "side": side, "leverage": LEVERAGE})
        except BingxError as e:
            d = await self.req("GET", "/openApi/swap/v2/trade/leverage", {"symbol": bx})
            cur = int(float((d or {}).get("longLeverage", 0)))
            if cur != LEVERAGE:
                raise BingxError(e.code, f"no pude fijar {LEVERAGE}x en {bx} (actual {cur}x)")
        self.prepared.add(bx)

    async def long_positions(self):
        """Símbolo -> cantidad en LONG, según BingX."""
        pos = await self.req("GET", POSITIONS_PATH)
        amt = {}
        for p in pos or []:
            if str(p.get("positionSide", "")).upper() == "SHORT":
                continue
            try:
                a = abs(float(p.get("positionAmt", 0) or 0))
            except (TypeError, ValueError):
                continue
            if a > 0:
                s = p.get("symbol")
                amt[s] = amt.get(s, 0.0) + a
        return amt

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
        if lag_ms > MAX_SIGNAL_LAG_MS:
            log.info("TRADE omitido %s: la señal llegó con %d ms de retraso (máx. %d)", bx, lag_ms, MAX_SIGNAL_LAG_MS)
            return
        self._roll_day()
        if self.halted:
            log.info("TRADE omitido %s: pausado por pérdida diaria", bx)
            return
        if MAX_TRADES_DAY and self.trades_today >= MAX_TRADES_DAY:
            log.info("TRADE omitido %s: ya hay %d operaciones hoy (máx. %d)", bx, self.trades_today, MAX_TRADES_DAY)
            return
        if bx in self.open or bx in self.pending:
            return
        if bx in self.foreign:
            log.info("TRADE omitido %s: tienes una posición manual en ese par", bx)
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
        except Exception as e:
            log.exception("TRADE error inesperado %s", bx)
            self.notify(f"⚠️ Error inesperado con {bx} ({type(e).__name__}). Revisa los logs y BingX.")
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
        if not (float(sl) < p < float(tp)) or abs(float(sl) - p * (1 - SL_PCT)) > p * SL_PCT * 0.25:
            # el redondeo del contrato deja el SL pegado a la entrada (o encima): no es la operación prevista
            log.info("TRADE omitido %s: precisión de precio insuficiente (precio %.8g, SL %s, TP %s)", bx, p, sl, tp)
            return
        params = {
            "symbol": bx, "side": "BUY", "type": "MARKET",
            "positionSide": "LONG" if self.hedge else "BOTH",
            "quantity": _fmt(qty, qp),
            "stopLoss": '{"type":"STOP_MARKET","stopPrice":%s,"workingType":"MARK_PRICE"}' % sl,
            "takeProfit": '{"type":"TAKE_PROFIT_MARKET","stopPrice":%s,"workingType":"MARK_PRICE"}' % tp,
        }
        path = ORDER_PATH + ("/test" if TRADE_MODE == "test" else "")
        try:
            resp = await self.req("POST", path, params)
        except BingxUnknown as e:
            if TRADE_MODE != "live":
                raise
            self._order_unknown(bx, qty, p, e)
            return
        except BingxError:
            raise                                  # BingX la rechazó: no se abrió nada
        except (httpx.TransportError, asyncio.TimeoutError) as e:
            if TRADE_MODE != "live":
                raise
            self._order_unknown(bx, qty, p, e)     # sin respuesta: la orden PUDO ejecutarse
            return
        ms = (time.perf_counter() - t0) * 1000

        order = (resp or {}).get("order", resp) if isinstance(resp, dict) else {}
        try:
            entry = float(order.get("avgPrice") or 0) or p
        except (TypeError, ValueError, AttributeError):
            entry = p
        log.info("ENTRADA %s %s modo=%s qty=%s entrada=%.8g SL=%s TP=%s | señal→orden %.0f ms "
                 "(retraso Binance→bot %d ms)", tier.upper(), bx, TRADE_MODE, params["quantity"], entry,
                 sl, tp, ms, lag_ms)
        if TRADE_MODE == "live":
            self.trades_today += 1
            self.open[bx] = self._new_trade(time.time(), qty, entry)
            self._save()
        tag = "PRUEBA (no ejecutada)" if TRADE_MODE == "test" else "ABIERTA"
        self.notify(f"🤖 {tag}: LONG {bx}\nCantidad {params['quantity']} · entrada ~{entry:.8g}\n"
                    f"SL {sl} · TP {tp} · {LEVERAGE}x aislado\nOrden enviada {ms:.0f} ms tras la señal.")

    def _order_unknown(self, bx, qty, p, e):
        """La orden salió pero no sabemos si se ejecutó: se trata como abierta y el monitor lo aclara."""
        log.error("ORDEN sin respuesta clara %s: %s: %s", bx, type(e).__name__, e)
        self.trades_today += 1
        self.open[bx] = self._new_trade(time.time(), qty, p, unknown=True)
        self._save()
        self.notify(f"⚠️ {bx}: envié la orden pero no llegó respuesta clara ({type(e).__name__}). "
                    f"Compruebo en BingX si se abrió; si existe, la gestiono como siempre.")

    # ------------------------------------------------------------------ salida

    async def monitor(self):
        """Vigila las posiciones: verifica el SL, detecta cierres por SL/TP y aplica el cierre por tiempo."""
        last_poll = 0.0
        while True:
            await asyncio.sleep(2)
            if not self.open and time.time() - last_poll < 30:
                continue                           # sin operaciones: basta con refrescar cada 30 s
            last_poll = time.time()
            try:
                amt = await self.long_positions()
            except Exception as e:
                log.warning("positions: %s", e)
                continue
            self.foreign = {s for s in amt if s not in self.open and s not in self.pending}
            now = time.time()
            for bx, tr in list(self.open.items()):
                if tr["closing"]:
                    continue
                a = amt.get(bx)
                if a:
                    tr["qty"] = a
                    if not tr["seen"]:
                        tr["seen"] = True
                        if tr["unknown"]:
                            self.notify(f"🤖 {bx}: la orden SÍ se ejecutó. La vigilo como una operación normal.")
                        if VERIFY_SL:
                            spawn(self.verify_stop(bx))
                    due = tr["force"] or (f"cierre por tiempo ({TIME_STOP_SECS} s)"
                                          if now - tr["t"] >= TIME_STOP_SECS else None)
                    if due and now >= tr["next_try"]:
                        tr["closing"] = True
                        spawn(self.close_position(bx, a, due))
                elif tr["seen"]:
                    await self.finish(bx, "cerrada en BingX (SL/TP)")
                elif now - tr["t"] > 15:
                    # Nunca la vimos abierta: NO se cancelan órdenes (si la lectura de posiciones
                    # fallase, cancelar dejaría una posición real sin su stop-loss).
                    self.open.pop(bx, None)
                    self._save()
                    if tr["unknown"]:
                        self.notify(f"↩️ {bx}: no hay posición en BingX, la orden no llegó a ejecutarse.")
                    else:
                        self.notify(f"❓ {bx}: no veo la posición en BingX 15 s después de abrirla. "
                                    f"Compruébala en la app.")

    async def verify_stop(self, bx):
        """Comprueba que el stop-loss adjunto existe en BingX. Si no está, cierra la posición."""
        queried = False
        for _ in range(3):
            await asyncio.sleep(1.5)
            tr = self.open.get(bx)
            if not tr or tr["closing"]:
                return
            try:
                d = await self.req("GET", "/openApi/swap/v2/trade/openOrders", {"symbol": bx})
            except Exception as e:
                log.warning("openOrders %s: %s", bx, e)
                continue
            queried = True
            orders = d.get("orders", []) if isinstance(d, dict) else (d or [])
            if any(str(o.get("type", "")).upper() in ("STOP_MARKET", "STOP") for o in orders):
                log.info("SL confirmado en BingX para %s", bx)
                return
        tr = self.open.get(bx)
        if not tr or tr["closing"]:
            return
        if not queried:
            self.notify(f"⚠️ No pude comprobar el stop-loss de {bx}. Míralo en la app de BingX.")
            return
        log.error("SIN STOP-LOSS %s: cierro a mercado", bx)
        self.notify(f"🚨 {bx}: no encuentro su stop-loss en BingX. La cierro a mercado por seguridad.")
        tr["force"] = "cerrada: no tenía stop-loss en BingX"

    async def close_position(self, bx, amt, why):
        tr = self.open.get(bx)
        qp = (self.contracts.get(bx) or {}).get("qp")
        qty = _fmt(amt, qp) if qp is not None else f"{amt:.10g}"
        params = {"symbol": bx, "side": "SELL", "type": "MARKET", "quantity": qty}
        if self.hedge:
            params["positionSide"] = "LONG"
        else:
            params["positionSide"] = "BOTH"
            params["reduceOnly"] = "true"
        try:
            await self.req("POST", ORDER_PATH, params)
        except Exception as e:
            # Si en realidad se cerró (o saltó el SL a la vez), el monitor lo verá en 2 s.
            log.error("CIERRE fallo %s: %s: %s", bx, type(e).__name__, e)
            if tr:
                tr["closing"] = False
                tr["fails"] += 1
                tr["next_try"] = time.time() + min(60, 3 * 2 ** tr["fails"])
                if time.time() - tr["last_alert"] > 300:     # como mucho un aviso cada 5 min
                    tr["last_alert"] = time.time()
                    self.notify(f"🚨 NO pude cerrar {bx}: {e}\nLo reintento solo; si sigue, ciérrala a mano en BingX.")
            return
        await self.finish(bx, why)

    async def finish(self, bx, why):
        try:
            await self.req("DELETE", "/openApi/swap/v2/trade/allOpenOrders", {"symbol": bx})
        except Exception as e:
            log.debug("cancel órdenes %s: %s", bx, e)
        tr = self.open.pop(bx, None)
        if tr:
            self._save()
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
                self._roll_day()
                if self.day_start is None:
                    self.day_start = eq
                    self._save()
                loss = self.day_start - eq
                if not self.halted and loss >= MAX_DAILY_LOSS:
                    self.halted = True
                    self._save()
                    self.notify(f"⛔ Pérdida del día {loss:.2f} USDT ≥ límite {MAX_DAILY_LOSS:.2f}. "
                                f"No abriré más operaciones hoy. Las abiertas siguen con su SL/TP.")
            except Exception as e:
                log.warning("balance: %s", e)
            await asyncio.sleep(20)
