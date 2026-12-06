# LOB Lab

Local-first toolkit for crypto limit-order-book research: record live data, replay it exactly, measure what passive
orders get filled at, and train a small state-space model. Runs on a laptop CPU with free public exchange feeds.
No API keys, no cloud.

> **Research and education only. Not investment advice.** LOB Lab gives no signals or predictions and does not
> place trades. The bundled model is a pipeline demo with no demonstrated edge. Do not trade on it.

## Demo

See the executed demo notebook with real outputs and charts: https://diveshmanglani.github.io/lob-lab/demo.html

## Editions
| | Free (MIT) | Pro |
|---|---|---|
| Kraken live collector with CRC32-checked book | yes | yes |
| Recorder to Parquet (Kraken, one symbol, up to 1 hour) | yes | yes |
| Exact replay | yes | yes |
| Unattended recorder (`--seconds 0`), multi-symbol, Bybit | | yes |
| Queue-position fill simulator, markout | | yes |
| 100 ms features, small SSM model, training, self-test | | yes |
| Executed demo notebook and sample data | | yes |

## Install
    pip install .                 # core: websockets, pyarrow, pyyaml, numpy
    pip install ".[model]"        # Pro only: adds PyTorch (CPU build is fine)

## Use
    lob-collect --seconds 60                                   # live book with checksum check
    lob-record --exchange kraken --symbols BTC/USD --seconds 600 --out data/events
    lob-record --exchange kraken --symbols BTC/USD,ETH/USD --seconds 0     # Pro: run until Ctrl-C
    lob-record --exchange bybit  --symbols BTCUSDT                         # Pro (not available in every country)
    lob-fillsim data/events/kraken_BTCUSD                      # Pro
    lob-features feat.npz data/events/kraken_BTCUSD            # Pro
    lob-train feat.npz --epochs 6                              # Pro
Without installing, use `python -m data_engine.recorder`, `python -m sim.fill_sim`, and so on.
For long unattended runs, use `nohup`, `tmux`, or a systemd service. A flush happens every 60 seconds, so a crash loses
at most a minute. Stop with Ctrl-C or SIGTERM to flush cleanly.

## How it works
- `data_engine/exchanges/`: one adapter per exchange, normalized events.
- `data_engine/recorder.py`: Parquet writer with reconnect and backoff. One folder per symbol.
- `sim/replay.py`: rebuilds the book from events. Kraken checksums are re-verified on every update. Bybit's book has no checksum, so replay cannot verify it.
- `sim/fill_sim.py`: posts a 0.001 BTC buy at the best bid, tracks queue position (trades at your price shrink the queue; cancels only count when the level drops below your queue), and reports fill rate and the mid move 5 s after each fill.
- `model/`: 100 ms features, a 17k-parameter selective SSM, `forward()` for training and O(1) `step()` for live use (tested equal to 2e-7), time-ordered train/test split with an embargo.

## Measured results (live BTC/USD, Kraken, 6 Dec 2026)
- Replay of a 4-minute sample: 78,787 of 78,787 checksums matched.
- Fill sim on that sample: 79 quotes, 64 filled, 5 s markout averaged -11 bps, 82% negative. It was a falling market in a four-minute window, so read this as a demonstration, not a statistic.
- On a longer 16-minute capture: 237 quotes, 168 filled, mean markout -1.0 bps, 65% negative.
- Model: no usable edge (AUC for up vs down about 0.5 to 0.6 on tiny test sets, and the SSM overfits small data). More data may not change that.
- Python `step()` latency: about 160 us p50 on CPU. Not sub-100 us.

## Limits
- Kraken data is L2 (aggregated), not order by order.
- Public feeds are millisecond level. This is not a low-latency trading engine.
- The fill simulator ignores fees and your own market impact.
- Hours or days of data are needed before drawing any conclusion about a market.
- Exchange feeds are governed by each exchange's terms. LOB Lab is not affiliated with Kraken or Bybit.
