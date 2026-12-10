"""Ejecución y gestión de posiciones en BingX (dinero real solo con LIVE_TRADING=YES)."""
import asyncio
import collections
import logging
import time
from typing import Dict, Optional

import httpx

import config
from bingx_client import BingXClient, BingXError
from notifier import Notifier
from risk_manager import Position, RiskManager, book_cost, floor_to

log = logging.getLogger("trader")


def parse_pos(p: dict):
    amt = float(p.get("positionAmt") or 0)
    if abs(amt) <= 0:
        return None
    side = p.get("positionSide")
    direction = side if side in ("LONG", "SHORT") else ("LONG" if amt > 0 else "SHORT")
    return p["symbol"], direction, abs(amt), float(p.get("avgPrice") or 0)


class Trader:
    def __init__(self, client: BingXClient, notifier: Notifier):
        self.c, self.n = client, notifier
        self.risk = RiskManager()
        self.contracts: Dict[str, dict] = {}
        self.hedge = True
        self.positions: Dict[str, Position] = {}
        self.lock = asyncio.Lock()
        self.prepared = set()
        self.stats = collections.Counter()

    # ------------------------------------------------------------ utilidades
    def ps(self, direction: str) -> str:
        return direction if self.hedge else "BOTH"

    def _pp(self, sym: str) -> int:
        return int(self.contracts[sym].get("pricePrecision", 4) or 4)

    def rp(self, sym: str, price: float) -> float:
        return round(price, self._pp(sym))

    async def equity(self) -> float:
        b = await self.c.balance()
        return float(b.get("equity") or b.get("balance"))

    async def startup(self):
        self.contracts = await self.c.contracts()
        if config.BINGX_API_KEY:
            self.hedge = await self.c.hedge_mode()
            eq = await self.equity()
            self.risk.update_equity(eq)
            await self.sync_positions()
        log.info("Modo posición: %s | equity=%.2f", "HEDGE" if self.hedge else "ONE-WAY", self.risk.equity)

    # ------------------------------------------------------------ entrada
    async def on_signal(self, sig):
        self.stats["signals"] += 1
        async with self.lock:
            try:
                await self._handle(sig)
            except Exception as e:
                log.exception("Error procesando señal %s", sig.symbol)
                await self.n.send(f"⚠️ Error en señal {sig.symbol}: {e}")

    def _reject(self, sig, why: str):
        self.stats["rej_" + why.split(" ")[0]] += 1
        log.info("%s %s descartada: %s", sig.symbol, sig.direction, why)

    async def _handle(self, sig):
        sym, d = sig.symbol, sig.direction
        if time.time() - sig.ts > config.MAX_QUEUE_AGE_S:
            return self._reject(sig, "señal obsoleta (esperó turno demasiado)")
        info = self.contracts.get(sym)
        if not info or str(info.get("status")) != "1" or str(info.get("apiStateOpen")).lower() == "false":
            return self._reject(sig, "contrato no operable")
        ok, why = self.risk.can_open(sym, len(self.positions))
        if not ok:
            return self._reject(sig, why)
        if sym in self.positions:
            return self._reject(sig, "ya abierta")

        t0 = time.time()
        async def _eq():
            return await self.equity() if config.BINGX_API_KEY else 100.0
        px, book, kl, eq = await asyncio.gather(
            self.c.price(sym), self.c.depth(sym, 20), self.c.klines(sym, "5m", config.ATR_PERIOD + 2), _eq())
        div = abs(px - sig.price) / sig.price
        if div > config.MAX_PRICE_DIVERGENCE:
            return self._reject(sig, f"divergencia precio {div * 100:.2f}% (¿contrato x1000?)")

        self.risk.update_equity(eq)
        ok, why = self.risk.can_open(sym, len(self.positions))
        if not ok:
            return self._reject(sig, why)

        atr = self.risk.atr(kl)
        sl_pct = self.risk.sl_pct(atr, px)
        sized = self.risk.size(eq, px, sl_pct, info)
        if not sized:
            return self._reject(sig, "tamaño inviable (mínimo del contrato / margen)")
        qty, notional, risk_usdt = sized

        cost = book_cost(book, d, notional * 2)
        if not cost:
            return self._reject(sig, "libro sin profundidad")
        spread, slip, _ = cost
        if spread > config.MAX_SPREAD:
            return self._reject(sig, f"spread {spread * 100:.3f}%")
        if slip > config.MAX_SLIPPAGE:
            return self._reject(sig, f"slippage {slip * 100:.3f}%")

        side = "BUY" if d == "LONG" else "SELL"
        plan = (f"{d} {sym} qty={qty} ~{notional:.1f} USDT | riesgo≈{risk_usdt:.2f} | SL {sl_pct * 100:.2f}% | "
                f"vol {sig.ratio:.1f}x taker {sig.taker * 100:.0f}% mov {sig.move * 100:+.2f}% | "
                f"lag Binance {sig.lag * 1000:.0f}ms")

        if not config.LIVE_TRADING:
            if config.BINGX_API_KEY:
                try:
                    await self.c.test_order(sym, side, self.ps(d), "MARKET", qty)
                    plan += " | ✅ orden de prueba válida"
                except BingXError as e:
                    plan += f" | ❌ orden de prueba: {e.msg}"
            await self.n.send(f"📝 [SIMULACIÓN] {plan}")
            self.risk.last_trade[sym] = time.time()
            return

        if not await self._prepare(sym, d):
            return self._reject(sig, "no pude fijar margen aislado/apalancamiento")

        try:
            await self.c.order(sym, side, self.ps(d), "MARKET", qty)
        except BingXError as e:
            await self.n.send(f"❌ Entrada rechazada {sym}: {e.msg}")
            return
        except httpx.HTTPError:
            log.warning("Timeout en entrada %s: verifico posición", sym)

        got = await self._await_position(sym, d)
        if not got:
            await self.n.send(f"⚠️ {sym}: orden enviada pero no veo posición. Revisa BingX; el sincronizador la adoptará si existe.")
            return
        entry, real_qty = got
        r = entry * sl_pct
        pos = Position(sym, d, entry, real_qty, self.risk.sl_price(entry, d, sl_pct), r)
        self.positions[sym] = pos
        self.stats["entries"] += 1
        if not await self._protect(pos):
            return
        tp = self.risk.tp_price(entry, d, r)
        await self.n.send(
            f"🚀 {d} {sym} @ {entry}\nqty {real_qty} | SL {self.rp(sym, pos.sl)}"
            + (f" | TP {self.rp(sym, tp)}" if tp else "") + f"\n{plan}\nlatencia señal→orden {time.time() - t0:.2f}s")

    async def _prepare(self, sym: str, d: str) -> bool:
        key = (sym, d)
        if key in self.prepared:
            return True
        maxlev = int(self.contracts[sym].get("maxLongLeverage" if d == "LONG" else "maxShortLeverage", 0) or 0)
        lev = min(config.LEVERAGE, maxlev) if maxlev else config.LEVERAGE
        try:
            await self.c.set_margin_type(sym, "ISOLATED")
        except BingXError as e:
            log.info("marginType %s: %s (puede estar ya en ISOLATED)", sym, e.msg)
        for side in ([d, "BOTH"] if not self.hedge else [d]):
            try:
                await self.c.set_leverage(sym, side, lev)
                self.prepared.add(key)
                return True
            except BingXError as e:
                log.warning("leverage %s %s: %s", sym, side, e.msg)
        return False

    async def _await_position(self, sym: str, d: str):
        for _ in range(10):
            await asyncio.sleep(0.3)
            try:
                for p in await self.c.positions(sym):
                    parsed = parse_pos(p)
                    if parsed and parsed[0] == sym and parsed[1] == d and parsed[3] > 0:
                        return parsed[3], parsed[2]
            except Exception as e:
                log.warning("positions: %s", e)
        return None

    # ------------------------------------------------------------ protección
    async def _stop_order(self, pos: Position, otype: str, price: float) -> str:
        side = "SELL" if pos.direction == "LONG" else "BUY"
        resp = await self.c.order(
            pos.symbol, side, self.ps(pos.direction), otype, pos.qty,
            stop_price=self.rp(pos.symbol, price), working_type="MARK_PRICE",
            reduce_only=None if self.hedge else True)
        return str((resp.get("order") or resp).get("orderId"))

    async def _protect(self, pos: Position) -> bool:
        """SL obligatorio (si falla, cierra la posición). TP opcional."""
        for attempt in range(3):
            try:
                pos.sl_order_id = await self._stop_order(pos, "STOP_MARKET", pos.sl)
                break
            except Exception as e:
                log.error("SL fallo %s intento %d: %s", pos.symbol, attempt + 1, e)
                await asyncio.sleep(0.4)
        else:
            await self.n.send(f"🛑 No pude colocar SL en {pos.symbol}: CIERRO la posición por seguridad")
            await self._close_market(pos, "sin SL")
            return False
        tp = self.risk.tp_price(pos.entry, pos.direction, pos.r_dist)
        if tp:
            try:
                pos.tp_order_id = await self._stop_order(pos, "TAKE_PROFIT_MARKET", tp)
            except Exception as e:
                log.warning("TP no colocado %s: %s (sigue con trailing)", pos.symbol, e)
        return True

    async def _close_market(self, pos: Position, reason: str):
        side = "SELL" if pos.direction == "LONG" else "BUY"
        closed = False
        for _ in range(3):
            try:
                await self.c.order(pos.symbol, side, self.ps(pos.direction), "MARKET", pos.qty,
                                   reduce_only=None if self.hedge else True)
                closed = True
                break
            except Exception as e:
                log.error("Cierre %s: %s", pos.symbol, e)
                await asyncio.sleep(0.5)
        if not closed:
            # ¿sigue abierta de verdad? (puede haberla cerrado ya el SL/TP del exchange)
            try:
                still = any((p := parse_pos(x)) and p[0] == pos.symbol and p[1] == pos.direction
                            for x in await self.c.positions(pos.symbol))
            except Exception:
                still = True
            if still:
                if not pos.close_alerted:
                    pos.close_alerted = True
                    await self.n.send(f"🚨 NO pude cerrar {pos.symbol} ({reason}). Sigo reintentando; "
                                      f"revisa BingX por si acaso.")
                return                                   # se mantiene en self.positions y se reintenta
        try:
            await self.c.cancel_all(pos.symbol)
        except Exception:
            pass
        await self._finish(pos, reason)

    async def _finish(self, pos: Position, reason: str):
        try:
            px = await self.c.price(pos.symbol)
        except Exception:
            px = pos.last_price or pos.entry
        sign = 1 if pos.direction == "LONG" else -1
        pnl = (px - pos.entry) * pos.qty * sign
        self.positions.pop(pos.symbol, None)
        self.risk.on_close(pos.symbol, pnl)
        self.stats["closed"] += 1
        try:
            self.risk.update_equity(await self.equity())
        except Exception:
            pass
        await self.n.send(f"{'✅' if pnl >= 0 else '🔻'} Cerrada {pos.direction} {pos.symbol} ({reason})\n"
                          f"entrada {pos.entry} → ~{px} | PnL≈{pnl:+.2f} USDT | equity {self.risk.equity:.2f}")

    # ------------------------------------------------------------ gestión
    async def sync_positions(self):
        exch = {}
        for p in await self.c.positions():
            parsed = parse_pos(p)
            if parsed:
                exch[parsed[0]] = parsed
        for sym, pos in list(self.positions.items()):
            if sym not in exch:                       # cerrada por SL/TP en el exchange
                try:
                    await self.c.cancel_all(sym)
                except Exception:
                    pass
                await self._finish(pos, "SL/TP ejecutado")
        for sym, (s, d, qty, avg) in exch.items():
            if sym in self.positions or avg <= 0 or sym not in self.contracts:
                continue
            if not config.ADOPT_EXISTING:
                continue
            await self._adopt(sym, d, qty, avg)

    async def _adopt(self, sym: str, d: str, qty: float, avg: float):
        sl_id = tp_id = None
        sl = None
        try:
            for o in await self.c.open_orders(sym):
                if o.get("positionSide") not in (d, "BOTH"):
                    continue
                if o.get("type") == "STOP_MARKET":
                    sl, sl_id = float(o.get("stopPrice")), str(o.get("orderId"))
                elif o.get("type") == "TAKE_PROFIT_MARKET":
                    tp_id = str(o.get("orderId"))
        except Exception as e:
            log.warning("open_orders %s: %s", sym, e)
        pct = config.SL_FALLBACK_PCT / 100
        # 1R solo si el SL existente está en el lado de pérdida; si ya estaba en breakeven/trailing, usa el % de reserva
        loss_side = sl is not None and ((d == "LONG" and sl < avg) or (d == "SHORT" and sl > avg))
        r = abs(avg - sl) if loss_side else avg * pct
        pos = Position(sym, d, avg, qty, sl or self.risk.sl_price(avg, d, pct), r, sl_id, tp_id)
        self.positions[sym] = pos
        await self.n.send(f"🔁 Posición existente adoptada: {d} {sym} qty {qty} @ {avg}")
        if not sl_id:
            await self._protect(pos)

    async def _move_sl(self, pos: Position, new_sl: float):
        if time.time() - pos.last_sl_try < config.SL_RETRY_S:
            return
        pos.last_sl_try = time.time()
        old, saved = pos.sl_order_id, pos.sl
        try:
            new_id = await self._stop_order(pos, "STOP_MARKET", new_sl)        # primero el nuevo...
        except Exception as e:
            log.warning("SL nuevo %s rechazado (%s). Pruebo cancelar el viejo primero", pos.symbol, e)
            if not old:
                return
            try:
                await self.c.cancel_order(pos.symbol, old)
            except Exception as e2:
                log.warning("cancel SL viejo %s: %s", pos.symbol, e2)
                return
            try:
                pos.sl_order_id = await self._stop_order(pos, "STOP_MARKET", new_sl)
                pos.sl = new_sl
            except Exception as e3:
                log.error("SL %s: no pude colocar el nuevo; restauro el anterior (%s)", pos.symbol, e3)
                try:
                    pos.sl_order_id = await self._stop_order(pos, "STOP_MARKET", saved)
                except Exception:
                    pos.sl_order_id = None                   # _ensure_sl lo reintenta
            return
        pos.sl, pos.sl_order_id = new_sl, new_id
        if old:                                                                  # ...luego cancelo el viejo
            try:
                await self.c.cancel_order(pos.symbol, old)
            except Exception as e:
                log.warning("cancel SL viejo %s: %s", pos.symbol, e)
        log.info("SL %s -> %s", pos.symbol, self.rp(pos.symbol, new_sl))

    async def _ensure_sl(self, pos: Position):
        """Si la posición se quedó sin orden SL en el exchange, la recoloca."""
        if pos.sl_order_id or time.time() - pos.last_sl_try < config.SL_RETRY_S:
            return
        pos.last_sl_try = time.time()
        try:
            pos.sl_order_id = await self._stop_order(pos, "STOP_MARKET", pos.sl)
            log.info("SL recolocado %s @ %s", pos.symbol, self.rp(pos.symbol, pos.sl))
        except Exception as e:
            log.error("No pude recolocar SL %s: %s (el SL por software sigue activo)", pos.symbol, e)

    async def manage_loop(self):
        last_sync = 0.0
        while True:
            await asyncio.sleep(config.MANAGE_INTERVAL)
            try:
                async with self.lock:
                    now = time.time()
                    if now - last_sync >= (5 if self.positions else 30):
                        last_sync = now
                        await self.sync_positions()
                        if not self.positions:
                            self.risk.update_equity(await self.equity())
                    for pos in list(self.positions.values()):
                        px = await self.c.price(pos.symbol)
                        pos.last_price = px
                        long = pos.direction == "LONG"
                        # SL por software si el exchange no lo ejecutó (red de seguridad)
                        if (long and px <= pos.sl * 0.997) or (not long and px >= pos.sl * 1.003):
                            await self._close_market(pos, "SL por software")
                            continue
                        if config.TIME_STOP_MIN and now - pos.opened > config.TIME_STOP_MIN * 60:
                            await self._close_market(pos, "time stop")
                            continue
                        await self._ensure_sl(pos)
                        new_sl = self.risk.next_stop(pos, px)
                        if new_sl:
                            await self._move_sl(pos, new_sl)
            except Exception as e:
                log.error("manage_loop: %s", e)
