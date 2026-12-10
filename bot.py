"""
Bot: señal desde Binance FUTURES (WebSocket) -> ejecución en BingX perpetuos.
Solo futuros. Dinero real únicamente con LIVE_TRADING=YES.
"""
import asyncio
import logging

import httpx

import config
from bingx_client import BingXClient
from notifier import Notifier
from scanner import Scanner
from trader import Trader

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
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
        await notifier.send(
            f"💓 equity {trader.risk.equity:.2f} | abiertas {len(trader.positions)} | señales {s['signals']} "
            f"| entradas {s['entries']} | cerradas {s['closed']} | msgs WS {scanner.msgs}")


async def main():
    notifier = Notifier()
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
    await scanner.seed()
    mode = "💰 REAL" if config.LIVE_TRADING else "📝 SIMULACIÓN (sin órdenes reales)"
    await notifier.send(
        f"Bot iniciado — {mode}\n{len(mapping)} pares | vol≥{config.VOL_RATIO}x | taker≥{config.MIN_TAKER * 100:.0f}% "
        f"| riesgo {config.RISK_PCT}%/trade | lev {config.LEVERAGE}x | máx {config.MAX_OPEN} posiciones "
        f"| {'HEDGE' if trader.hedge else 'ONE-WAY'} | equity {trader.risk.equity:.2f}")
    await asyncio.gather(scanner.run(), trader.manage_loop(), heartbeat(trader, scanner, notifier))


if __name__ == "__main__":
    asyncio.run(main())
