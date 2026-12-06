"""Maintain a Kraken v2 L2 book, validate CRC32 checksums, emit stationary tokens."""
import math, zlib
from decimal import Decimal


class Book:
    def __init__(self, depth=100, price_prec=1, qty_prec=8):
        self.depth, self.pp, self.qp = depth, price_prec, qty_prec
        self.bids, self.asks = {}, {}  # Decimal price -> Decimal qty
        self.checksum_ok = self.checksum_bad = 0

    def _apply(self, side, levels):
        for lv in levels:
            p, q = Decimal(str(lv["price"])), Decimal(str(lv["qty"]))
            if q == 0:
                side.pop(p, None)
            else:
                side[p] = q

    def _trim(self):
        if len(self.bids) > self.depth:
            for p in sorted(self.bids)[: len(self.bids) - self.depth]:
                del self.bids[p]
        if len(self.asks) > self.depth:
            for p in sorted(self.asks, reverse=True)[: len(self.asks) - self.depth]:
                del self.asks[p]

    def _fmt(self, x, prec):
        s = f"{x:.{prec}f}".replace(".", "").lstrip("0")
        return s or "0"

    def checksum(self, n=10):
        asks = sorted(self.asks)[:n]
        bids = sorted(self.bids, reverse=True)[:n]
        s = "".join(self._fmt(p, self.pp) + self._fmt(self.asks[p], self.qp) for p in asks)
        s += "".join(self._fmt(p, self.pp) + self._fmt(self.bids[p], self.qp) for p in bids)
        return zlib.crc32(s.encode()) & 0xFFFFFFFF

    def update(self, msg_type, d):
        if msg_type == "snapshot":
            self.bids.clear(); self.asks.clear()
        self._apply(self.bids, d.get("bids", []))
        self._apply(self.asks, d.get("asks", []))
        self._trim()
        ok = None
        if "checksum" in d:
            ok = self.checksum() == d["checksum"]
            if ok: self.checksum_ok += 1
            else: self.checksum_bad += 1
        return ok

    def best(self):
        if not self.bids or not self.asks:
            return None
        return max(self.bids), min(self.asks)

    def features(self):
        b = self.best()
        if not b:
            return None
        bb, ba = b
        mid = (bb + ba) / 2
        bq = sum(self.bids[p] for p in sorted(self.bids, reverse=True)[:10])
        aq = sum(self.asks[p] for p in sorted(self.asks)[:10])
        return {"mid": float(mid), "spread_bps": float((ba - bb) / mid * 10000),
                "imbalance10": float((bq - aq) / (bq + aq))}


def token(side, price, qty, mid, tick, dt_us):
    """Stationary 5-tuple: (side, event, bps-from-mid, log2 qty bucket, log2 dt bucket).
    Prices are relative to mid so the stream does not drift with price level."""
    rel = int(round(float((price - mid) / mid) * 1e4))  # basis points from mid
    rel = max(-100, min(100, rel))
    event = "DEL" if qty == 0 else "SET"
    qb = 0 if qty == 0 else int(math.floor(math.log2(float(qty) * 1e4 + 1)))
    db = int(math.floor(math.log2(max(dt_us, 1))))
    return (side, event, rel, qb, db)
