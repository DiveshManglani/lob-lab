"""Kraken Spot WebSocket v2 adapter. Yields normalized events (see recorder.py)."""
import json
from decimal import Decimal
import websockets

URL = "wss://ws.kraken.com/v2"


async def stream(symbol, depth=100):
    async with websockets.connect(URL, ping_interval=20) as ws:
        await ws.send(json.dumps({"method": "subscribe", "params": {"channel": "book", "symbol": [symbol], "depth": depth}}))
        await ws.send(json.dumps({"method": "subscribe", "params": {"channel": "trade", "symbol": [symbol], "snapshot": False}}))
        yield {"kind": "reset"}
        while True:
            msg = json.loads(await ws.recv(), parse_float=Decimal)
            ch = msg.get("channel")
            if ch == "book" and msg.get("type") in ("snapshot", "update"):
                d = msg["data"][0]
                yield {"kind": "book", "type": msg["type"],
                       "bids": [(str(l["price"]), str(l["qty"])) for l in d.get("bids", [])],
                       "asks": [(str(l["price"]), str(l["qty"])) for l in d.get("asks", [])],
                       "checksum": int(d.get("checksum", 0))}
            elif ch == "trade" and msg.get("type") == "update":
                for t in msg["data"]:   # side = resting side that was hit
                    yield {"kind": "trade", "side": "A" if t["side"] == "buy" else "B", "price": str(t["price"]), "qty": str(t["qty"])}
