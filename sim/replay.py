"""Replay recorded events through the Book. Yields ('book'|'trade', ts, book, trade_or_None)."""
import glob, os
from decimal import Decimal
import pyarrow.parquet as pq
from data_engine.orderbook_reconstructor import Book


def load(dirs):
    rows = []
    for d in dirs:
        for f in sorted(glob.glob(os.path.join(d, "*.parquet"))):
            rows += pq.read_table(f).to_pylist()
    return rows


def replay(rows, depth=100, verify=True, stats=None):
    book = Book(depth, 1, 8)
    stats = stats if stats is not None else {}
    stats.update(ok=0, bad=0)
    pending, ptype, have_snap = {"bids": [], "asks": []}, None, False
    for r in rows:
        k = r["kind"]
        if k == "reset":
            book.bids.clear(); book.asks.clear(); pending = {"bids": [], "asks": []}; have_snap = False
        elif k == "book":
            ptype = r["type"]
            pending["bids" if r["side"] == "B" else "asks"].append({"price": r["price"], "qty": r["qty"]})
        elif k == "cksum":
            d = dict(pending)
            if ptype == "snapshot": have_snap = True
            if not have_snap:            # recording started mid-stream: ignore updates until the first snapshot
                pending = {"bids": [], "asks": []}; continue
            if verify and r["checksum"]:
                d["checksum"] = r["checksum"]
            ok = book.update(ptype, d)
            pending = {"bids": [], "asks": []}
            if ok is True: stats["ok"] += 1
            elif ok is False: stats["bad"] += 1
            if book.best():
                yield "book", r["ts"], book, None
        elif k == "trade" and book.best():
            yield "trade", r["ts"], book, {"side": r["side"], "price": Decimal(r["price"]), "qty": Decimal(r["qty"])}
