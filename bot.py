"""
Bot: señal desde Binance FUTURES (WebSocket) -> ejecución en BingX perpetuos.
Solo futuros. Dinero real únicamente con LIVE_TRADING=YES.
"""
import asyncio
import logging
import signal

import httpx

import config
from bingx_client import BingXClient
from notifier import Notifier
from scanner import Scanner
from trader import Trader

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
# httpx/websockets a nivel INFO imprimen URLs completas (token de Telegram, firmas de BingX) y tapan los logs útiles
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logging.getLogger("websockets").setLevel(logging.WARNING)
log = logging.getLogger("bot")


async def binance_perps():
    async with httpx.AsyncClient(timeout=20, base_url=config.BINANCE_FAPI) as c:
        r = await c.get("/fapi/v1/exchangeInfo")
        if r.status_code in (403, 451):
            raise RuntimeError(f"Binance Futures bloqueado desde esta región (HTTP {r.status_code}). Cambia la región en Railway.")
        r.raise_for_status()
        return [s["symbol"] for s in r.json()["symbols"]
                if s["status"] == "TRADING" and s["contractType"] == "PERPETUAL" and s["quoteAsset"] == "USDT"]


async def heartbeat(trader: Trader, scanner: Scanner, notifier: Notifier):
    while True:
        await asyncio.sleep(3600)
        s = trader.stats
        rej = ", ".join(f"{k[4:]}={v}" for k, v in s.items() if k.startswith("rej_")) or "-"
        await notifier.send(
            f"💓 equity {trader.risk.equity:.2f} | abiertas {len(trader.positions)} | señales {s['signals']} "
            f"| entradas {s['entries']} | cerradas {s['closed']} | msgs WS {scanner.msgs}\n"
            f"descartes: {rej}" + (" | ⛔ límite diario alcanzado" if trader.risk.halted_day else ""))


async def main(notifier: Notifier):
    if config.LIVE_TRADING and not (config.BINGX_API_KEY and config.BINGX_API_SECRET):
        raise SystemExit("LIVE_TRADING=YES requiere BINGX_API_KEY y BINGX_API_SECRET")
    client = BingXClient(config.BINGX_API_KEY, config.BINGX_API_SECRET)
    await client.sync_time()
    trader = Trader(client, notifier)
    await trader.startup()

    perps = await binance_perps()
    mapping = {}
    for s in perps:
        bx = f"{s[:-4]}-USDT"
        info = trader.contracts.get(bx)
        if info and str(info.get("status")) == "1":
            mapping[s] = bx
    log.info("Pares en ambos exchanges: %d", len(mapping))

    scanner = Scanner(mapping, trader.on_signal)
    await scanner.sync_clock()
    await scanner.seed()
    mode = "💰 REAL" if config.LIVE_TRADING else "📝 SIMULACIÓN (sin órdenes reales)"
    await notifier.send(
        f"Bot iniciado — {mode}\n{len(mapping)} pares | vol≥{config.VOL_RATIO}x | taker≥{config.MIN_TAKER * 100:.0f}% "
        f"| riesgo {config.RISK_PCT}%/trade | lev {config.LEVERAGE}x | máx {config.MAX_OPEN} posiciones "
        f"| {'HEDGE' if trader.hedge else 'ONE-WAY'} | equity {trader.risk.equity:.2f}"
        f"| posiciones adoptadas {len(trader.positions)}"
        + ("\n⛔ límite de pérdida diaria ya alcanzado hoy" if trader.risk.halted_day else ""))

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sg in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sg, stop.set)
        except NotImplementedError:
            pass
    tasks = [asyncio.create_task(c) for c in
             (scanner.run(), trader.manage_loop(), heartbeat(trader, scanner, notifier))]
    waiter = asyncio.create_task(stop.wait())
    done, _ = await asyncio.wait([*tasks, waiter], return_when=asyncio.FIRST_COMPLETED)
    for t in tasks:
        t.cancel()
    if waiter in done:
        await notifier.send(f"⏹ Bot detenido (apagado/redeploy). Posiciones abiertas: {len(trader.positions)} "
                            f"— conservan su SL/TP en BingX.")
        return
    for t in done:
        if t is not waiter and t.exception():
            raise t.exception()


async def run():
    notifier = Notifier()
    try:
        await main(notifier)
    except SystemExit:
        raise
    except Exception as e:
        log.exception("Fallo fatal")
        await notifier.send(f"💥 Bot caído: {e!r}. Railway lo reiniciará; revisa los logs.")
        raise


if __name__ == "__main__":
    asyncio.run(run())
