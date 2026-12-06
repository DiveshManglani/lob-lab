"""Live Kraken WS v2 L2 collector: book + checksum validation + tokens + Parquet.
Run: python -m data_engine.lob_collector --seconds 60
"""
import argparse, asyncio, json, os, time
from decimal import Decimal
import websockets, yaml
from data_engine.orderbook_reconstructor import Book, token


async def run(cfg, seconds, quiet):
    sym = cfg["symbols"][0]
    book = Book(cfg["depth"])
    rows, files, n_upd, tok_shown, lat = [], 0, 0, 0, []
    t_end = time.time() + seconds if seconds else float("inf")
    backoff = cfg["reconnect_backoff"]["min_s"]
    last_ts = time.perf_counter()
    tick = Decimal(1)
    os.makedirs(cfg["parquet_dir"], exist_ok=True)

    def flush():
        nonlocal rows, files
        if not rows: return
        import pyarrow as pa, pyarrow.parquet as pq
        path = os.path.join(cfg["parquet_dir"], f"{sym.replace('/','')}_{int(time.time())}_{files}.parquet")
        pq.write_table(pa.Table.from_pylist(rows), path)
        print(f"[parquet] wrote {len(rows)} rows -> {path}")
        rows, files = [], files + 1

    while time.time() < t_end:
        try:
            async with websockets.connect(cfg["ws_url"], ping_interval=20) as ws:
                await ws.send(json.dumps({"method": "subscribe", "params": {"channel": "instrument"}}))
                await ws.send(json.dumps({"method": "subscribe", "params": {"channel": "book", "symbol": [sym], "depth": cfg["depth"]}}))
                backoff = cfg["reconnect_backoff"]["min_s"]
                while time.time() < t_end:
                    raw = await asyncio.wait_for(ws.recv(), timeout=30)
                    t_recv = time.perf_counter()
                    msg = json.loads(raw, parse_float=Decimal)
                    ch = msg.get("channel")
                    if ch == "instrument":
                        for p in msg["data"].get("pairs", []):
                            if p["symbol"] == sym:
                                book.pp, book.qp = p["price_precision"], p["qty_precision"]
                                tick = Decimal(str(p["price_increment"]))
                                print(f"[instrument] {sym} price_precision={book.pp} qty_precision={book.qp} tick={tick}")
                    elif ch == "book" and msg.get("type") in ("snapshot", "update"):
                        d = msg["data"][0]
                        prev_mid = book.best()
                        dt_us = int((t_recv - last_ts) * 1e6); last_ts = t_recv
                        ok = book.update(msg["type"], d)
                        f = book.features()
                        if not f: continue
                        mid = Decimal(str(f["mid"]))
                        n_upd += 1
                        if msg["type"] == "update":
                            toks = [token("B", Decimal(str(l["price"])), Decimal(str(l["qty"])), mid, tick, dt_us) for l in d.get("bids", [])]
                            toks += [token("A", Decimal(str(l["price"])), Decimal(str(l["qty"])), mid, tick, dt_us) for l in d.get("asks", [])]
                            for t in toks:
                                rows.append({"ts": time.time(), "sym": sym, "side": t[0], "event": t[1], "rel_ticks": t[2], "qty_bucket": t[3], "dt_bucket": t[4], **f})
                            if not quiet and tok_shown < 15 and toks:
                                print(f"[tick] mid={f['mid']:.2f} spr={f['spread_bps']:.2f}bps imb={f['imbalance10']:+.2f} crc={'OK' if ok else ('BAD' if ok is False else '-')} tokens={toks[:3]}")
                                tok_shown += 1
                        else:
                            print(f"[snapshot] {sym} bids={len(book.bids)} asks={len(book.asks)} mid={f['mid']:.2f} crc={'OK' if ok else 'BAD'}")
                        lat.append((time.perf_counter() - t_recv) * 1e6)
                        if len(rows) >= cfg["flush_every"]: flush()
        except (websockets.ConnectionClosed, asyncio.TimeoutError, OSError) as e:
            print(f"[reconnect] {type(e).__name__}; sleeping {backoff}s")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, cfg["reconnect_backoff"]["max_s"])
            book.bids.clear(); book.asks.clear()
    flush()
    lat.sort()
    p = lambda q: lat[int(len(lat) * q)] if lat else 0
    print(f"[summary] updates={n_upd} checksum_ok={book.checksum_ok} checksum_bad={book.checksum_bad} "
          f"local_processing_us p50={p(.5):.0f} p99={p(.99):.0f}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="configs/default.yaml")
    ap.add_argument("--seconds", type=int, default=60)
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()
    import os
    cfg = yaml.safe_load(open(a.config)) if os.path.exists(a.config) else dict(
        ws_url="wss://ws.kraken.com/v2", symbols=["BTC/USD"], depth=100, parquet_dir="data/raw", flush_every=2000,
        reconnect_backoff={"min_s": 1, "max_s": 30})
    asyncio.run(run(cfg, a.seconds, a.quiet))


if __name__ == "__main__":
    main()
