"""
Escáner personal de volumen en Binance (spot) con alertas a tu Telegram.
NO ejecuta órdenes. Solo te avisa para que decidas tú manualmente.

Mejoras v2:
- Distingue CALENTAMIENTO (volumen fuerte + movimiento pequeño) vs PUMP EN CURSO.
- Cuando detecta un candidato, consulta libro (20 niveles) y trades recientes.
- Calcula % de compras agresivas e imbalance del libro.
- Solo alerta si también pasan esos filtros.
"""
import asyncio
import collections
import json
import logging
import os
import time

import httpx
import websockets

TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
QUOTE = os.environ.get("QUOTE_ASSET", "USDT")
INTERVAL = os.environ.get("INTERVAL", "1m")
WINDOW = int(os.environ.get("WINDOW", "20"))                    # velas de referencia
VOL_RATIO = float(os.environ.get("VOL_RATIO", "5"))             # volumen vs. promedio (más estricto)
MIN_MOVE_WARM = float(os.environ.get("MIN_MOVE_WARM", "0.003")) # 0.3% para CALENTAMIENTO
MIN_MOVE_PUMP = float(os.environ.get("MIN_MOVE_PUMP", "0.015")) # 1.5% para PUMP
MIN_QUOTE_VOL = float(os.environ.get("MIN_QUOTE_VOL", "80000")) # volumen mínimo en USDT (más estricto)
MIN_AGG_BUY = float(os.environ.get("MIN_AGG_BUY", "0.60"))      # 60% compras agresivas mínimo
MIN_BOOK_BUY = float(os.environ.get("MIN_BOOK_BUY", "0.55"))    # 55% imbalance libro mínimo
MAX_SPREAD = float(os.environ.get("MAX_SPREAD", "0.004"))       # 0.40% spread máximo
COOLDOWN = int(os.environ.get("COOLDOWN", "900"))               # segundos entre alertas por par
STREAMS_PER_CONN = int(os.environ.get("STREAMS_PER_CONN", "100"))

BINANCE_REST = "https://api.binance.com"
BINANCE_WS = "wss://stream.binance.com:9443/stream?streams="

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")


async def fetch_symbols(client: httpx.AsyncClient):
    for attempt in range(5):
        try:
            r = await client.get(f"{BINANCE_REST}/api/v3/exchangeInfo", timeout=20)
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


async def notify(client: httpx.AsyncClient, text: str):
    try:
        r = await client.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": True},
            timeout=10,
        )
        r.raise_for_status()
    except Exception as e:
        log.error("Error enviando a Telegram: %s", e)


async def get_extra_metrics(client: httpx.AsyncClient, symbol: str):
    """
    Consulta REST: libro 20 niveles + últimos trades.
    Devuelve (agg_buy_pct, book_buy_pct, spread_pct) o None si falla.
    """
    try:
        depth_task = client.get(
            f"{BINANCE_REST}/api/v3/depth",
            params={"symbol": symbol, "limit": 20},
            timeout=8,
        )
        trades_task = client.get(
            f"{BINANCE_REST}/api/v3/trades",
            params={"symbol": symbol, "limit": 100},
            timeout=8,
        )
        depth_r, trades_r = await asyncio.gather(depth_task, trades_task)
        depth_r.raise_for_status()
        trades_r.raise_for_status()

        depth = depth_r.json()
        trades = trades_r.json()

        bids = depth.get("bids") or []
        asks = depth.get("asks") or []
        if not bids or not asks:
            return None

        best_bid = float(bids[0][0])
        best_ask = float(asks[0][0])
        if best_bid <= 0:
            return None
        spread_pct = (best_ask - best_bid) / best_bid

        bid_vol = sum(float(q) for _, q in bids)
        ask_vol = sum(float(q) for _, q in asks)
        total_book = bid_vol + ask_vol
        book_buy_pct = (bid_vol / total_book) if total_book > 0 else 0.5

        # isBuyerMaker=False → comprador fue taker (agresivo)
        buy_qty = 0.0
        sell_qty = 0.0
        for t in trades:
            qty = float(t["qty"])
            if t.get("isBuyerMaker"):
                sell_qty += qty
            else:
                buy_qty += qty
        total_trades = buy_qty + sell_qty
        agg_buy_pct = (buy_qty / total_trades) if total_trades > 0 else 0.5

        return agg_buy_pct, book_buy_pct, spread_pct
    except Exception as e:
        log.warning("No pude obtener métricas extra de %s: %s", symbol, e)
        return None


def check(sym, k, vols, last, now):
    """
    Devuelve (ratio, move, quote_volume, tipo) si la vela cerrada cumple
    las condiciones básicas de volumen.
    tipo = "WARM" o "PUMP"
    """
    o, c, qv = float(k["o"]), float(k["c"]), float(k["q"])
    hist = vols.setdefault(sym, collections.deque(maxlen=WINDOW))
    result = None
    if len(hist) == WINDOW and o > 0:
        avg = sum(hist) / WINDOW
        move = (c - o) / o
        ratio = qv / avg if avg > 0 else 0.0
        if (
            ratio >= VOL_RATIO
            and qv >= MIN_QUOTE_VOL
            and now - last.get(sym, 0) > COOLDOWN
        ):
            if move >= MIN_MOVE_PUMP:
                result = (ratio, move, qv, "PUMP")
            elif move >= MIN_MOVE_WARM:
                result = (ratio, move, qv, "WARM")
    hist.append(qv)
    return result


async def process_alert(client, sym, ratio, move, qv, tipo):
    """Consulta métricas extra y decide si enviar la alerta."""
    metrics = await get_extra_metrics(client, sym)
    if metrics is None:
        return

    agg_buy, book_buy, spread = metrics

    if agg_buy < MIN_AGG_BUY:
        log.info("%s descartado: agg_buy %.0f%% < %.0f%%", sym, agg_buy * 100, MIN_AGG_BUY * 100)
        return
    if book_buy < MIN_BOOK_BUY:
        log.info("%s descartado: book_buy %.0f%% < %.0f%%", sym, book_buy * 100, MIN_BOOK_BUY * 100)
        return
    if spread > MAX_SPREAD:
        log.info("%s descartado: spread %.2f%% > %.2f%%", sym, spread * 100, MAX_SPREAD * 100)
        return

    base = sym[: -len(QUOTE)]
    link = f"https://www.binance.com/en/trade/{base}_{QUOTE}"

    if tipo == "PUMP":
        header = f"🚀 PUMP EN CURSO: {base}/{QUOTE}"
        footer = "Solo es una alerta. Revisa el gráfico tú mismo."
    else:
        header = f"⚡ CALENTAMIENTO: {base}/{QUOTE}"
        footer = "Es una señal de probabilidad, no una predicción. Muchas se quedan en nada."

    text = (
        f"{header}\n"
        f"Volumen {INTERVAL}: {ratio:.1f}x el promedio ({qv:,.0f} {QUOTE})\n"
        f"Precio {INTERVAL}: {move * 100:+.2f}%\n"
        f"Compras agresivas: {agg_buy * 100:.0f}%\n"
        f"Libro (20 niveles): {book_buy * 100:.0f}% compras, spread {spread * 100:.2f}%\n"
        f"{link}\n\n"
        f"{footer}"
    )
    await notify(client, text)
    log.info(
        "Alerta enviada %s %s (ratio=%.1f move=%.2f%% agg=%.0f%% book=%.0f%%)",
        tipo, sym, ratio, move * 100, agg_buy * 100, book_buy * 100,
    )


async def watch_group(group, client, vols, last):
    streams = "/".join(f"{s.lower()}@kline_{INTERVAL}" for s in group)
    url = BINANCE_WS + streams
    backoff = 5
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, max_size=2**22) as ws:
                log.info("Conectado a %d pares", len(group))
                backoff = 5
                async for raw in ws:
                    data = json.loads(raw).get("data", {})
                    k = data.get("k")
                    if not k or not k.get("x"):
                        continue
                    sym = k["s"]
                    res = check(sym, k, vols, last, time.time())
                    if res:
                        ratio, move, qv, tipo = res
                        last[sym] = time.time()
                        asyncio.create_task(process_alert(client, sym, ratio, move, qv, tipo))
        except Exception as e:
            log.warning("Conexión caída (%s). Reintento en %ds", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 120)


async def main():
    async with httpx.AsyncClient() as client:
        symbols = await fetch_symbols(client)
        log.info("Escaneando %d pares %s", len(symbols), QUOTE)
        await notify(
            client,
            f"Bot iniciado (v2): escaneando {len(symbols)} pares {QUOTE} en {INTERVAL}.\n"
            f"Filtros: vol≥{VOL_RATIO}x, min {MIN_QUOTE_VOL:,.0f} {QUOTE}, "
            f"agg≥{MIN_AGG_BUY*100:.0f}%, book≥{MIN_BOOK_BUY*100:.0f}%",
        )
        groups = [symbols[i : i + STREAMS_PER_CONN] for i in range(0, len(symbols), STREAMS_PER_CONN)]
        vols, last = {}, {}
        await asyncio.gather(*(watch_group(g, client, vols, last) for g in groups))


if __name__ == "__main__":
    asyncio.run(main())
