"""Cliente asíncrono BingX Perpetual Futures (USDT-M, swap v2)."""
import asyncio
import hashlib
import hmac
import logging
import time
from typing import Any, Dict, List, Optional

import httpx

import config

log = logging.getLogger("bingx")


class BingXError(Exception):
    def __init__(self, code, msg, path=""):
        super().__init__(f"BingX {path} code={code} msg={msg}")
        self.code = code
        self.msg = msg


def fmt(x) -> str:
    if isinstance(x, bool):
        return "true" if x else "false"
    if isinstance(x, float):
        return f"{x:.12f}".rstrip("0").rstrip(".") or "0"
    return str(x)


class BingXClient:
    def __init__(self, key: str, secret: str):
        self.key, self.secret = key, secret
        self.http = httpx.AsyncClient(
            base_url=config.BINGX_BASE_URL, timeout=10,
            headers={"X-BX-APIKEY": key} if key else {},
        )
        self.offset = 0
        self.sem = asyncio.Semaphore(8)

    async def _req(self, method: str, path: str, params: Optional[Dict] = None,
                   signed: bool = False, retries: int = 0):
        last = None
        for attempt in range(retries + 1):
            p = {k: v for k, v in (params or {}).items() if v is not None}
            if signed:
                p["timestamp"] = int(time.time() * 1000) + self.offset
                p["recvWindow"] = 5000
            qs = "&".join(f"{k}={fmt(v)}" for k, v in p.items())
            if signed:
                sig = hmac.new(self.secret.encode(), qs.encode(), hashlib.sha256).hexdigest()
                qs += f"&signature={sig}"
            try:
                async with self.sem:
                    r = await self.http.request(method, f"{path}?{qs}" if qs else path)
                if r.status_code in (429, 418):
                    raise BingXError(r.status_code, "rate limit", path)
                try:
                    j = r.json()
                except Exception:
                    r.raise_for_status()
                    raise
                code = j.get("code", 0)
                if str(code) != "0":
                    raise BingXError(code, j.get("msg"), path)
                return j.get("data")
            except (httpx.TimeoutException, httpx.TransportError) as e:
                last = e
                if attempt >= retries:
                    raise
                await asyncio.sleep(0.4 * (attempt + 1))
        raise last  # pragma: no cover

    # ---------- público ----------
    async def sync_time(self):
        d = await self._req("GET", "/openApi/swap/v2/server/time")
        self.offset = int(d["serverTime"]) - int(time.time() * 1000)

    async def contracts(self) -> Dict[str, Dict]:
        d = await self._req("GET", "/openApi/swap/v2/quote/contracts", retries=2)
        return {c["symbol"]: c for c in d}

    async def price(self, symbol: str) -> float:
        d = await self._req("GET", "/openApi/swap/v2/quote/price", {"symbol": symbol}, retries=1)
        if isinstance(d, list):
            d = d[0]
        return float(d["price"])

    async def depth(self, symbol: str, limit: int = 20) -> Dict:
        return await self._req("GET", "/openApi/swap/v2/quote/depth",
                               {"symbol": symbol, "limit": limit}, retries=1)

    async def klines(self, symbol: str, interval: str, limit: int) -> List[Dict]:
        d = await self._req("GET", "/openApi/swap/v3/quote/klines",
                            {"symbol": symbol, "interval": interval, "limit": limit}, retries=1)
        return sorted(d, key=lambda k: int(k["time"]))

    # ---------- cuenta ----------
    async def balance(self) -> Dict:
        d = await self._req("GET", "/openApi/swap/v2/user/balance", signed=True, retries=1)
        return d["balance"] if isinstance(d, dict) and "balance" in d else d

    async def positions(self, symbol: Optional[str] = None) -> List[Dict]:
        d = await self._req("GET", "/openApi/swap/v2/user/positions",
                            {"symbol": symbol}, signed=True, retries=1)
        return d if isinstance(d, list) else []

    async def open_orders(self, symbol: str) -> List[Dict]:
        d = await self._req("GET", "/openApi/swap/v2/trade/openOrders",
                            {"symbol": symbol}, signed=True, retries=1)
        return (d or {}).get("orders", []) if isinstance(d, dict) else []

    async def hedge_mode(self) -> bool:
        d = await self._req("GET", "/openApi/swap/v1/positionSide/dual", signed=True, retries=1)
        return str(d.get("dualSidePosition")).lower() == "true"

    async def set_margin_type(self, symbol: str, mtype: str = "ISOLATED"):
        return await self._req("POST", "/openApi/swap/v2/trade/marginType",
                               {"symbol": symbol, "marginType": mtype}, signed=True)

    async def set_leverage(self, symbol: str, side: str, leverage: int):
        return await self._req("POST", "/openApi/swap/v2/trade/leverage",
                               {"symbol": symbol, "side": side, "leverage": leverage}, signed=True)

    # ---------- órdenes (sin reintento automático: evita duplicados) ----------
    def _order_params(self, symbol, side, position_side, otype, quantity,
                      stop_price=None, price=None, reduce_only=None, working_type=None):
        return {
            "symbol": symbol, "side": side, "positionSide": position_side, "type": otype,
            "quantity": quantity, "stopPrice": stop_price, "price": price,
            "reduceOnly": reduce_only, "workingType": working_type,
        }

    async def order(self, *a, **kw) -> Dict:
        return await self._req("POST", "/openApi/swap/v2/trade/order",
                               self._order_params(*a, **kw), signed=True)

    async def test_order(self, *a, **kw) -> Dict:
        return await self._req("POST", "/openApi/swap/v2/trade/order/test",
                               self._order_params(*a, **kw), signed=True)

    async def cancel_order(self, symbol: str, order_id) -> Dict:
        return await self._req("DELETE", "/openApi/swap/v2/trade/order",
                               {"symbol": symbol, "orderId": order_id}, signed=True)

    async def cancel_all(self, symbol: str) -> Dict:
        return await self._req("DELETE", "/openApi/swap/v2/trade/allOpenOrders",
                               {"symbol": symbol}, signed=True)
