# Real-Time Market Data Pipeline

A local, Docker-based streaming pipeline that ingests live trades from the public Coinbase
Exchange feed, publishes them to Kafka, and processes them with independent consumers
(candles, spike alerts, gap detection, raw Parquet history, dashboard).

The focus is **correctness under real-world messiness**: reconnects, duplicates, late data,
gaps and malformed messages. It is not a trading system.

> Status: **M1** (infrastructure and producer), **M2** (validation and dead-letter topic) and
> **M3** (candle builder) are built. M4 adds spike and gap detection and the raw sink.

## Layout

```
src/market_stream/
├── config.py, models.py
├── common/        Kafka factories, shutdown handling, logging
├── producers/     feed/: Coinbase WebSocket -> Kafka `trades`
├── consumers/     candles/ (M3); spikes, gaps, raw_sink (M4)
└── storage/       SQLite serving store (candles, alerts)
scripts/           create_topics.py
tests/             producers/, consumers/, integration/, fixtures/
```

## How to run

Requires Docker Desktop and Python 3.11+.

```bash
# 1. Python environment
uv sync                                    # creates .venv with dev tools
cp .env.example .env                       # optional: every setting has a default

# 2. Kafka (single KRaft broker) and topics
docker compose up -d
python scripts/create_topics.py

# 3. Producer: live feed -> `trades`
python -m market_stream.producers.feed.main

# 4. Candle builder (separate terminal): trades -> candles-1m + data/market.db
python -m market_stream.consumers.candles.main

# 5. Watch trades, keyed by product
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic trades --property print.key=true
```

**Kafka UI:** http://localhost:8088 (topics, messages, consumer groups). Change the port with
`KAFKA_UI_PORT` in `.env`. It is bound to localhost only because it has no login.

Useful variations:

```bash
# Exercise reconnects: force a disconnect every 60 s
FEED_DEBUG_DISCONNECT_S=60 python -m market_stream.producers.feed.main

# Record 10 minutes of raw messages to the test fixture
python -m market_stream.producers.feed.main \
  --record tests/fixtures/trades_sample.jsonl.gz --duration-s 600

# Replay a recording (10x speed; --speed 0 = as fast as possible)
python -m market_stream.producers.feed.main --replay tests/fixtures/trades_sample.jsonl.gz --speed 10

# Look at candles
sqlite3 data/market.db "SELECT product_id, window_start, open, high, low, close, trade_count FROM candles ORDER BY window_start DESC LIMIT 10"

# Tests and lint (integration tests run when Kafka is up, and skip otherwise)
pytest && ruff check . && ruff format --check .
```

## Dead-letter topic

Every message the adapter cannot turn into a valid `Trade` (bad JSON, missing fields,
non-numeric or float price, unknown side, timestamp without a timezone, and so on) is
published to `trades.dlq` **byte for byte as received**, never to `trades`. Each record has
three headers:

| Header | Example |
|---|---|
| `error` | `match: price: Input should be a valid decimal` (cut to 1,000 characters) |
| `stage` | `feed.adapter` |
| `received_at` | `2026-12-16T17:01:44.600000+00:00` |

The key is the message's product ID when it can still be read, otherwise empty. In the
Kafka UI, open **Topics → trades.dlq → Messages** and expand a message to see its headers.

`tests/fixtures/malformed_messages.jsonl` holds 17 broken messages (each a real trade
with one field damaged) mixed with valid ones. `tests/integration/test_dlq.py` replays it
through Kafka into throwaway topics and checks every message lands where it should.

## Candle builder

1-minute OHLCV + VWAP candles per product, built by event time:

- **Watermark** per product = latest event time seen − 5 s (`ALLOWED_LATENESS_S`). A window
  closes when the watermark passes its end; the candle goes to SQLite (`candles` table) and
  the `candles-1m` topic.
- **Late trades** (their window already closed) are dropped, counted on the candle that was
  current when they arrived (`late_trades_dropped`), and raise at most one `late_trade`
  alert per window. Closed candles are never reopened.
- **Duplicates** are ignored by `trade_id`, including re-sends of just-closed windows.
- **open/close** are the earliest/latest trades by `(event_time, trade_id)`, not by arrival.
- **Each batch:** upsert to SQLite, produce to Kafka, wait for delivery, *then* commit offsets.

### Restart and recovery

State lives only in memory and is rebuilt by replaying Kafka. With each offset commit the
builder saves a small **resume hint** in the commit metadata: the start of the earliest
window it still has open. On restart it replays from 30 s before that point, rebuilds every
product's windows, and emits only windows it is sure are complete. So:

- a restart after any amount of downtime loses nothing (it never seeks past the committed
  offset), and
- it never overwrites a good candle with a partial one.

`tests/integration/test_candles_restart.py` proves it: the builder is hard-killed twice
mid-stream (`CANDLES_DEBUG_CRASH_AFTER`), restarted, and its candles must equal an
uninterrupted run's, row for row.

## Design decisions

- **Gap detection uses `trade_id`, not `sequence`.** On the Coinbase feed, `sequence` is shared
  by every message type, so consecutive trades never differ by exactly 1 (a live capture showed
  jumps of 2 to 3,944). The docs do not promise `trade_id` is contiguous, but they say messages
  can be dropped and advise tracking `last_trade_id` from the heartbeat channel. A live capture
  showed `trade_id` contiguous per product and heartbeat `last_trade_id` always in agreement.
  The gap detector (M4) therefore tracks `trade_id` per product and cross-checks heartbeats.
- **Reconnects lose trades, and that is made visible.** The feed does not resend trades missed
  while disconnected. In a smoke run with two forced reconnects, every reconnect left a gap of
  2 to 14 trades. The gap detector will tag these `during_reconnect=true`.
- **`side` is stored as `maker_side`.** Coinbase reports the resting (maker) order's side, so
  `sell` means the aggressor bought. The field name says so, which prevents misreading it.
- **`last_match` is treated as a trade.** It is sent once per product on every (re)subscribe.
  Replaying the last pre-connect trade is harmless: consumers deduplicate by `trade_id`.
- **Money is `Decimal` end to end.** Floats are rejected at the model boundary; Decimals are
  serialized as plain strings (`"0.00000003"`, never `"3E-8"`).
- **The adapter isolates the exchange.** Only `producers/feed/adapter.py` knows the Coinbase
  message format; everything else depends on the `Trade` model.
- **Producer never loses data silently.** Idempotence, `acks=all`, a delivery callback that
  logs every failure, `BufferError` handled by polling and retrying, and a flush on shutdown
  that reports any records left undelivered.
- **Replay is deterministic.** Recordings keep the exact raw text and the original
  `received_at`, so replaying a file always produces identical trades.
- **Invalid messages are dead-lettered, never dropped or passed on.** They keep their exact
  original bytes so they can be inspected or replayed after a fix; the `error`, `stage` and
  `received_at` headers say what failed, where and when. Exchange `error` messages and
  message types we don't use are not bad data, so they are only logged.
- **Recovery uses a resume hint, amending the original rule.** The first design ("seek to
  now − (window + lateness + margin)") had two holes: after a long downtime it skipped
  unprocessed data, and the window the seek landed in was emitted with trades missing,
  overwriting a correct candle. A pure test that cuts a stream at random points first
  exposed a third: one partition holds several products, so restarting from the last
  record's time suppressed a quieter product's still-open window. Committing "earliest
  open window" as metadata fixes all three; state is still rebuilt by replay, never loaded.
- **Kafka record time = `received_at`.** Time-based seeks (`offsets_for_times`) then behave
  identically for live data and for replayed recordings.
- **`late_trades_dropped` is attributed by watermark.** A closed candle can't be updated
  without reopening it, so late trades are counted on the candle whose minute the watermark
  was in when they arrived. Defining it by watermark keeps it identical across restarts.
- **Quiet products close their last window on their next trade.** Windows close only on
  event time, never on the wall clock.
- **VWAP is exact `Decimal`.** Sums are kept at 60 significant digits (exact for realistic
  volumes) and the division is rounded once to 28 digits, so candles are reproducible.
- **The DLQ helper is shared.** It lives in `common/dlq.py` so consumers (M3+) can use it for
  records they cannot deserialize, with their own `stage` value.
