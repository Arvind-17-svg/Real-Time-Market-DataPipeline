# Real-Time Market Data Pipeline

A local, Docker-based streaming pipeline that ingests live trades from the public Coinbase
Exchange feed, publishes them to Kafka, and processes them with independent consumers
(candles, spike alerts, gap detection, raw Parquet history, dashboard).

The focus is **correctness under real-world messiness**: reconnects, duplicates, late data,
gaps and malformed messages. It is not a trading system.

> Status: **M1 (infrastructure and producer)** and **M2 (validation and dead-letter topic)**
> are built. Consumers come in M3 to M5.

## Layout

```
src/market_stream/
├── config.py, models.py
├── common/        Kafka factories, shutdown handling, logging
├── producers/     feed/: Coinbase WebSocket -> Kafka `trades`
└── consumers/     (M3+) candles, spikes, gaps, raw_sink
scripts/           create_topics.py
tests/             producers/, consumers/, integration/, fixtures/
```

## How to run (M1)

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

# 4. Watch trades, keyed by product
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
- **The DLQ helper is shared.** It lives in `common/dlq.py` so consumers (M3+) can use it for
  records they cannot deserialize, with their own `stage` value.
