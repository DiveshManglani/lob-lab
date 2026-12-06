"""Unattended order-book + trade recorder (Kraken, Bybit) to Parquet for exact replay.

  python -m data_engine.recorder --exchange kraken --symbols BTC/USD --seconds 600 --out data/events
  python -m data_engine.recorder --exchange kraken --symbols BTC/USD,ETH/USD --seconds 0   # run until Ctrl-C

--seconds 0 means run forever. Files are flushed every 60 s or 20,000 rows, named by start time (safe to restart),
and Ctrl-C / SIGTERM flushes cleanly. Reconnects with exponential backoff. Each symbol gets its own folder."""
import argparse, asyncio, importlib, os, re, signal, time
import pyarrow as pa, pyarrow.parquet as pq

from data_engine.edition import EDITION

FLUSH_ROWS, FLUSH_SECS = 20000, 60
FREE_MAX_SECONDS = 3600


class Sink:
    def __init__(self, out, tag):
        self.dir, self.tag, self.rows, self.part, self.t_flush = out, tag, [], 0, time.time()
        self.stamp = time.strftime("%Y%m%d_%H%M%S"); self.n_book = self.n_trade = 0
        os.makedirs(out, exist_ok=True)

    def add(self, **r):
        r.setdefault("type", ""); r.setdefault("side", ""); r.setdefault("price", "0"); r.setdefault("qty", "0"); r.setdefault("checksum", 0)
        self.rows.append({"ts": time.time(), **r})

    def maybe_flush(self, force=False):
        if self.rows and (force or len(self.rows) >= FLUSH_ROWS or time.time() - self.t_flush >= FLUSH_SECS):
            pq.write_table(pa.Table.from_pylist(self.rows), os.path.join(self.dir, f"ev_{self.stamp}_{self.part:05d}.parquet"))
            self.part += 1; self.rows = []; self.t_flush = time.time()
            print(f"[{self.tag}] {time.strftime('%H:%M:%S')} files={self.part} book_msgs={self.n_book} trades={self.n_trade}", flush=True)


async def record_symbol(exchange, symbol, depth, out, t_end, stop):
    mod = importlib.import_module(f"data_engine.exchanges.{exchange}")
    sink = Sink(os.path.join(out, f"{exchange}_{re.sub(r'[^A-Za-z0-9]', '', symbol)}"), f"{exchange}:{symbol}")
    backoff = 1
    while not stop.is_set() and (t_end is None or time.time() < t_end):
        try:
            agen = mod.stream(symbol, depth)
            async for ev in agen:
                backoff = 1
                if ev["kind"] == "reset":
                    sink.add(kind="reset")
                elif ev["kind"] == "book":
                    for p, q in ev["bids"]: sink.add(kind="book", type=ev["type"], side="B", price=p, qty=q)
                    for p, q in ev["asks"]: sink.add(kind="book", type=ev["type"], side="A", price=p, qty=q)
                    sink.add(kind="cksum", type=ev["type"], checksum=ev["checksum"]); sink.n_book += 1
                elif ev["kind"] == "trade":
                    sink.add(kind="trade", side=ev["side"], price=ev["price"], qty=ev["qty"]); sink.n_trade += 1
                sink.maybe_flush()
                if stop.is_set() or (t_end is not None and time.time() >= t_end): break
            await agen.aclose()
        except Exception as e:  # network errors, disconnects, parse errors: back off and reconnect
            print(f"[{sink.tag}] reconnect after {type(e).__name__}: {str(e)[:80]}; sleeping {backoff}s", flush=True)
            sink.maybe_flush(force=True)
            await asyncio.sleep(backoff); backoff = min(backoff * 2, 30)
    sink.maybe_flush(force=True)
    print(f"[{sink.tag}] done: book_msgs={sink.n_book} trades={sink.n_trade} files={sink.part} -> {sink.dir}", flush=True)


async def amain(a):
    stop = asyncio.Event(); loop = asyncio.get_running_loop()
    for s in (signal.SIGINT, signal.SIGTERM):
        try: loop.add_signal_handler(s, stop.set)
        except NotImplementedError: pass   # Windows
    t_end = time.time() + a.seconds if a.seconds else None
    await asyncio.gather(*[record_symbol(a.exchange, s.strip(), a.depth, a.out, t_end, stop) for s in a.symbols.split(",")])


def main():
    ap = argparse.ArgumentParser(description="LOB Lab recorder")
    ap.add_argument("--exchange", default="kraken", choices=["kraken", "bybit"])
    ap.add_argument("--symbols", default="BTC/USD", help="comma list. Kraken: BTC/USD. Bybit: BTCUSDT")
    ap.add_argument("--depth", type=int, default=100)
    ap.add_argument("--seconds", type=int, default=300, help="0 = run until stopped")
    ap.add_argument("--out", default="data/events")
    a = ap.parse_args()
    if EDITION == "free" and (a.exchange != "kraken" or "," in a.symbols or a.seconds == 0 or a.seconds > FREE_MAX_SECONDS):
        raise SystemExit("Free edition: Kraken, one symbol, up to 3600 seconds. Bybit, multi-symbol and unattended mode are in LOB Lab Pro.")
    asyncio.run(amain(a))


if __name__ == "__main__":
    main()
