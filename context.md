# Project: Real-Time Market Data Pipeline on Kafka

## What this is

A local, Docker-based streaming pipeline that ingests **live trades from a public crypto
exchange feed**, publishes them to Kafka, and runs several independent consumers:

- **Candle builder:** 1-minute OHLCV candles and VWAP per product, using event time.
- **Spike detector:** alerts when a product's price moves more than a threshold in 60 seconds.
- **Gap detector:** flags missing trades, so data loss is visible instead of silent.
- **Raw sink:** writes every trade to Parquet as replayable history.
- **Dashboard:** Streamlit app showing candles, alerts, gaps, DLQ count and consumer lag.

It is a portfolio project for data engineering roles at banks and fintech companies. The goal
is to demonstrate **correctness under real-world messiness** (reconnects, duplicates, late
data, gaps, malformed messages), not trading logic.

## Non-goals

- No trading, no order placement, no authenticated or paid endpoints, no real money.
- No cloud resources. Everything runs locally in Docker at zero cost.
- No price prediction or ML.

## Verify before building

Check each item against current documentation before writing code that depends on it. Do not
invent API fields. If something differs from this file, stop and tell me.

1. **Which public Coinbase WebSocket feed is current** for unauthenticated market data (the
   Exchange feed at `wss://ws-feed.exchange.coinbase.com`, or the Advanced Trade feed), its
   subscribe message format, and the channel that delivers individual trades (the Exchange
   feed calls it `matches`).
2. **The trade message fields:** expected to include a trade ID, product ID, price, size,
   side and an ISO 8601 timestamp, with price and size sent as strings.
3. **Gap detection field (important):** confirm which field is **guaranteed contiguous** for
   trades. Sequence numbers may be shared with other message types and therefore jump on a
   trades-only channel. Check whether `trade_id` is contiguous per product, and whether a
   heartbeat channel reports the last trade ID. Build the gap detector only on a field the
   docs guarantee, and document the choice in the README.
4. **Rate and connection limits**, and whether the feed sends a snapshot or `last_match`
   message on subscribe.
5. **Pinned versions:** `apache/kafka` image, `confluent-kafka`, Python (3.11+), Streamlit.
   Use versions at least two weeks old.

## Verified facts (2026-12-16)

Checked against the Coinbase Exchange docs and a live 90-second capture (3,709 trades,
270 heartbeats; BTC-USD, ETH-USD, SOL-USD).

1. **Feed:** `wss://ws-feed.exchange.coinbase.com`, no authentication needed for `matches`
   or `heartbeat`. Subscribe:
   `{"type":"subscribe","product_ids":[...],"channels":["matches","heartbeat"]}`.
   The exchange replies with a `subscriptions` message. A client that does not subscribe
   within 5 seconds of connecting is disconnected.
2. **Trade fields** (`match`): `trade_id` (int), `product_id`, `price` and `size` (strings),
   `side`, `time` (ISO 8601, microseconds, `Z`), plus `sequence`, `maker_order_id`,
   `taker_order_id`. **`side` is the maker's side**: `sell` means the taker bought (up-tick).
   Stored as `Trade.maker_side`, unchanged.
3. **Gap detection field:** `sequence` is shared across all message types and is never
   contiguous on `matches` (consecutive trades jumped by 2 to 3,944). The docs do not
   guarantee `trade_id` is contiguous, but they say: "Messages can be dropped from this
   channel. Use the heartbeat channel to track the last trade ID." In the capture,
   `trade_id` was contiguous per product (0 gaps), and the heartbeat's `last_trade_id`
   matched the last trade received in all 270 checks. **Decision: the gap detector uses
   `trade_id` jumps per product.** *(Amended in M4: heartbeats stay out of Kafka; the
   producer compares each heartbeat's `last_trade_id` with the last trade it received and
   counts mismatches as `heartbeat_ahead` in its stats.)* Trades missed
   during a reconnect are *not* resent: a smoke run with 2 forced reconnects showed 5 gaps
   (2 to 14 trades) right at the post-reconnect `last_match`.
4. **On subscribe**, the first message per product is `last_match` (same fields as `match`):
   the last trade before we connected. The adapter treats it as a normal trade.
   **Limits:** 100 client messages/s per IP; 10 subscriptions per product per channel;
   no published limit on connections per IP. Heartbeats arrive once per second per product.
5. **Pinned versions** (all released 2026-12-02 or earlier): `apache/kafka:4.4.0`,
   Python 3.12, `confluent-kafka==2.16.2`, `websockets==17.4`, `pydantic==2.14.4`,
   `pydantic-settings==2.16.3`, `pytest==9.2.0`, `ruff==0.17.6`; later milestones:
   `pyarrow==26.0.1`, `duckdb==2.0.1`, `streamlit==1.68.0`, `plotly==7.2.0`;
   `pandas==3.1.2` (released 2026-11-30; pulled in by Streamlit, pinned because the
   dashboard uses it directly; approved in M5).

## Tech stack

| Purpose | Choice |
|---|---|
| Broker | Apache Kafka in KRaft mode, single broker, Docker Compose |
| Kafka client | `confluent-kafka` |
| WebSocket client | `websockets` (asyncio) |
| Validation | `pydantic` v2 models |
| Settings | `pydantic-settings` (environment variables, `.env`) |
| Money math | `decimal.Decimal` for price and size; serialize as strings |
| Serving store | SQLite in WAL mode (candles, alerts, gaps), so the dashboard can read while writers write |
| Raw storage | Parquet via `pyarrow`, queried with DuckDB for ad-hoc analysis |
| Dashboard | Streamlit + Plotly candlestick chart |
| Tests | `pytest` |
| Lint and format | `ruff` |

## Architecture

```
Exchange WebSocket
      │
      ▼
feed adapter ──► producer ──────────────► trades  (key = product_id)
(raw msg -> Trade)   │                       │
                     └─ invalid ──► trades.dlq
                                             │
     ┌──────────────────┬────────────────────┼───────────────────┐
     ▼                  ▼                    ▼                   ▼
candle-builder     spike-detector       gap-detector        raw-sink
     │                  │                    │                   │
     ▼                  ▼                    ▼                   ▼
candles-1m topic   alerts topic         alerts topic        data/raw/*.parquet
+ SQLite candles   + SQLite alerts      + SQLite gaps
     │
     └──────────────► Streamlit dashboard ◄── lag monitor (reads group offsets)
```

Each consumer is a **separate process with its own consumer group**, so each reads every
trade independently and can be restarted or replayed on its own.

### Topics

| Topic | Partitions | Key | Retention | Notes |
|---|---|---|---|---|
| `trades` | 3 | `product_id` | 7 days | Validated trades only |
| `trades.dlq` | 1 | original key | 14 days | Raw payload plus error headers |
| `candles-1m` | 3 | `product_id` | 7 days | One message per closed window |
| `alerts` | 1 | `product_id` | 7 days | Spike, gap and late-data alerts |

Topics are created by `scripts/create_topics.py` (idempotent: "already exists" is not an error).

## Design rules

These are the decisions interviewers will ask about. Do not weaken them for convenience.

1. **The producer never loses data silently.** `enable.idempotence=True`, `acks=all`, a
   delivery callback that logs every failure, `poll()` in the loop, and `flush()` on shutdown.
   Handle `BufferError` by polling and retrying.
2. **Validate at the edge.** The feed adapter maps raw exchange messages to a `Trade` model.
   Anything that fails validation goes to `trades.dlq` with headers: `error`, `stage`,
   `received_at`. Nothing invalid ever reaches `trades`.
3. **The feed adapter isolates the exchange.** Only `producers/feed/adapter.py` knows the exchange's
   message format. Everything downstream depends only on the `Trade` model, so switching
   feeds means changing one module.
4. **Event time everywhere.** Windows, spikes and lateness use the trade's own timestamp,
   never wall-clock time. Wall-clock time is used only for latency metrics.
5. **At-least-once delivery, idempotent outputs.** Consumers disable auto-commit. Every sink
   is idempotent:
   - SQLite candles are upserted on `(product_id, window_start)`.
   - Alerts are upserted on a deterministic `alert_id` (for example a hash of type, product
     and window).
   - Parquet files are named by partition and offset range, so rewriting the same offsets
     overwrites the same file.
6. **Duplicates are expected.** WebSocket reconnects can resend trades. Deduplicate by
   `trade_id` within each open window in the candle builder, and per product in the gap
   detector.
7. **Stateful consumers recover by replay, not by checkpointed state.** *(Amended in M3;
   the original "seek to now - (window + lateness + margin)" skipped data after a long
   downtime and emitted partial candles for the window the seek landed in.)* With every
   offset commit, the consumer stores a **resume hint** in the commit metadata: the start
   R of the earliest window it still has open, across all products in the partition. On
   partition assignment it seeks to record time `R - margin` (never past the committed
   offset), rebuilds state, and emits only windows starting at or after R; earlier
   windows are tracked but suppressed as possibly partial. R is capped at
   `RECOVERY_MAX_LOOKBACK_S` (default 1 h). A brand-new group starts at
   `now - (window + lateness + margin)`. Kafka record timestamps are set to the trade's
   `received_at`, so time-based seeks work the same for live data and replays.
   Idempotent upserts make re-emitted results harmless. Logic: `common/recovery.py`.
8. **Pure logic is separate from Kafka I/O.** `CandleAggregator`, `SpikeDetector` and
   `GapDetector` are plain classes with no Kafka imports, fully unit-tested. Thin runner
   modules wire them to consumers and producers.
9. **Graceful shutdown.** Every process handles SIGINT and SIGTERM: finish the current
   batch, commit, close the consumer, flush the producer.
10. **No hard-coded configuration.** All settings come from environment variables via one
    `config.py` (pydantic settings), with a `.env.example`.

## Data models

```python
class Trade(BaseModel):
    trade_id: int
    product_id: str  # e.g. "BTC-USD"
    price: Decimal
    size: Decimal
    maker_side: Literal["buy", "sell"]  # resting order's side, as the exchange reports it
    event_time: datetime  # from the exchange, timezone-aware UTC
    received_at: datetime  # when our adapter received it, UTC
    feed_session: int = 0  # epoch ms when its WebSocket connection opened; 0 = unknown (M4)


class Candle(BaseModel):
    product_id: str
    window_start: datetime  # inclusive, aligned to the minute
    window_end: datetime  # exclusive
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal  # sum of size
    vwap: Decimal  # sum(price * size) / sum(size)
    trade_count: int
    late_trades_dropped: int


class Alert(BaseModel):
    alert_id: str  # deterministic, for idempotent upserts
    type: Literal["price_spike", "trade_gap", "late_trade"]
    product_id: str
    event_time: datetime
    details: dict  # e.g. {"pct_change": "0.82", "window_s": 60}


class Gap(BaseModel):  # M4: one row of the SQLite gaps table
    product_id: str
    first_missing_trade_id: int  # inclusive
    last_missing_trade_id: int  # inclusive
    missing: int
    during_reconnect: bool
    before_time: datetime  # event time of the trade before the gap
    after_time: datetime  # event time of the trade after the gap
```

Serialize `Decimal` as strings in JSON. Never convert prices to float in pipeline logic.

## Component specs

### Feed adapter and producer (`producers/feed/`)

- Connect, subscribe to `matches` and `heartbeat` for `PRODUCTS` (default
  `BTC-USD,ETH-USD,SOL-USD`). Heartbeats are checked in the producer, never produced.
- Stamp every trade with `feed_session` (epoch ms when its WebSocket connection opened;
  0 = unknown) so consumers can tell connections apart. Recordings store it as `session`.
- Reconnect with exponential backoff and jitter (cap at 30 s); resubscribe after reconnect;
  log every disconnect and reconnect with a counter.
- Produce validated trades to `trades` with key `product_id`.
- **Record mode:** `--record trades.jsonl` writes raw messages to a file as well.
- **Replay mode:** `--replay trades.jsonl [--speed 10]` produces from a recorded file instead
  of the live feed. Used for deterministic tests and demos when the market is quiet.

### Candle builder (`consumers/candles/`)

- Tumbling 1-minute windows by `event_time`, per product.
- Watermark per product = max event time seen minus `ALLOWED_LATENESS_S` (default 5).
- A window closes when the watermark passes `window_end`; then emit the candle to
  `candles-1m` and upsert it into SQLite.
- Trades for an already-closed window: drop and count them, emit at most one `late_trade`
  alert per (product, window), and do not reopen the window. A candle's
  `late_trades_dropped` = late trades that arrived while the product's watermark was inside
  that candle's minute (with no empty minutes, the same as "since the previous candle").
- Deduplicate by `trade_id` within open windows and recently closed ones (so a trade re-sent
  after a reconnect is a duplicate, not a late trade).
- open/close are the trades with the smallest/largest `(event_time, trade_id)`, so
  out-of-order arrival within the lateness allowance does not change a candle.
- A product's last window closes when that product's next trade arrives (event time only).

### Spike detector (`consumers/spikes/`)

- Per product, keep a 60-second event-time buffer of prices. `price_60s_ago` is the
  last trade at or before `event_time - 60 s`.
- Alert when `abs(price_now - price_60s_ago) / price_60s_ago >= SPIKE_THRESHOLD_PCT`
  (default 0.5%).
- Cooldown *(amended in M4)*: fixed event-time blocks of `SPIKE_COOLDOWN_S` (default 120 s),
  at most one alert per product per block, `alert_id = hash(type, product, block)`. Unlike
  a cooldown that starts at each alert, this depends only on the data, so replays after a
  restart reproduce the same alerts. Late and duplicate trades are ignored.

### Gap detector (`consumers/gaps/`)

- Uses `trade_id` per product (see "Verified facts").
- Per product, track the last seen value; a jump greater than 1 records a gap (from, to,
  missing count) as a `trade_gap` alert and a row in the SQLite `gaps` table.
- Values less than or equal to the last seen are duplicates: count them, don't alert.
- A gap whose neighbouring trades have different, known `feed_session` values spans a
  reconnect and is tagged `during_reconnect=true`.

### Raw sink (`consumers/raw_sink/`)

- Batch by count or time (default 5,000 trades, a 60 s record-time boundary, or 60 s idle).
- Path: `data/raw/date=YYYY-MM-DD/product=<id>/p<partition>-<first_offset>-<last_offset>.parquet`.
- Commit offsets only after the file is fully written (write to a temp name, then rename).
- On start, delete the partition's files at or after the resume offset (rewinding to the
  start of a straddling file), so every offset is archived exactly once.
- `price`/`size` as `decimal128(38,18)`; a new group starts at the earliest offset.

### Lag monitor (`monitoring/lag.py`)

- For each consumer group, compute per-partition lag from committed offsets and watermark
  offsets without joining the group. Expose as a function the dashboard calls.
- *(M5)* Uses the admin API only (`list_consumer_group_offsets`, `list_offsets`).
  `lag = end - max(committed, log start)`; a partition with no commit has no lag value.

### Dashboard (`dashboard/app.py`)

- Product selector; candlestick chart of the last N hours from SQLite.
- Live panels: trades per minute, latest alerts, gaps in the last 24 hours, DLQ message
  count, consumer lag per group, end-to-end latency (`received_at` minus `event_time`, p50 and
  p95 over the last 5 minutes).
- Auto-refresh every few seconds. Read-only access to SQLite.
- *(M5)* Queries live in `dashboard/queries.py` (unit-tested); the per-trade latency panel
  reads recently written Parquet files with DuckDB. Time windows count back from the
  newest data, so replays display too.

### Measurements (`monitoring/report.py`, `monitoring/recovery.py`) *(M5)*

- `report` computes every figure in "Measurements to capture" from durable data (Parquet
  archive and SQLite), for a `--since`/`--until` window. Candle emission latency comes
  from two SQLite columns written once per candle: `closed_by_received_at` and
  `first_emitted_at`. Exchange time to `received_at` spans two clocks, so it is reported
  as measured together with p95 - p50.
- `recovery` kills the candle builder (SIGKILL) on live data, keeps it down, restarts it,
  and times partition assignment and catch-up (committed past every offset that existed
  at restart).

## Repository layout

Code is split by role: **producers** write into Kafka, **consumers** read from it. Each
producer or consumer is its own folder with a `main.py` entry point (Kafka wiring) and a
pure-logic module with no Kafka imports (design rule 8).

```
Real-Time-Market-DataPipeline/
├── CLAUDE.md                      # contains: @context.md
├── context.md
├── README.md
├── docker-compose.yml
├── pyproject.toml
├── .env.example
├── src/market_stream/
│   ├── config.py
│   ├── models.py                  # Trade, Candle, Alert, Gap
│   ├── common/
│   │   ├── kafka.py               # producer/consumer factories, delivery reporting
│   │   ├── dlq.py                 # dead-letter helper: raw bytes + error/stage/received_at
│   │   ├── recovery.py            # restart planning: resume hint, seek, emit_from
│   │   ├── consumer_runner.py     # shared Kafka loop for candles, spikes, gaps
│   │   ├── time_utils.py          # floor_to / ceil_to (pure)
│   │   ├── shutdown.py            # SIGINT/SIGTERM handling
│   │   └── log_setup.py
│   ├── producers/
│   │   └── feed/
│   │       ├── adapter.py         # the only module that knows Coinbase's format
│   │       ├── frames.py          # Frame: raw message + received_at + session
│   │       ├── websocket.py       # connect, subscribe, reconnect with backoff
│   │       ├── replay.py          # --record / --replay
│   │       ├── handler.py         # routes trades -> trades, invalid -> trades.dlq
│   │       └── main.py
│   ├── consumers/
│   │   ├── outputs.py             # Outputs: candles, alerts, gaps (pure)
│   │   ├── candles/               # aggregator.py (pure) + main.py
│   │   ├── spikes/                # detector.py (pure) + main.py
│   │   ├── gaps/                  # detector.py (pure) + main.py
│   │   └── raw_sink/              # writer.py + main.py
│   ├── storage/sqlite_store.py    # written by consumers, read by the dashboard
│   ├── monitoring/                # lag.py, report.py, recovery.py
│   └── dashboard/                 # app.py (Streamlit), queries.py
├── scripts/
│   ├── create_topics.py
│   └── fixtures/make_injected_fixture.py  # injected gaps + spike, with expected results
├── tests/
│   ├── fixtures/                  # coinbase_messages.jsonl, malformed_messages.jsonl, trades_sample.jsonl.gz,
│   │                              # injected_gaps_spike.jsonl.gz + .expected.json
│   ├── common/                    # test_dlq.py, test_recovery.py
│   ├── storage/                   # test_sqlite_store.py
│   ├── monitoring/                # test_lag.py, test_report.py, test_recovery_bench.py
│   ├── dashboard/                 # test_queries.py, test_app.py (Streamlit AppTest)
│   ├── producers/                 # test_adapter.py, test_handler.py, test_replay.py, test_websocket.py
│   ├── consumers/                 # test_candles.py, test_spikes.py, test_gaps.py, test_raw_sink.py,
│   │                              # test_injected_fixture.py
│   └── integration/               # test_dlq.py, test_candles_restart.py, test_detectors.py,
│                                  # test_raw_sink.py (real Kafka)
└── data/                          # gitignored
```

## Milestones

Work on **one milestone at a time**. Propose a plan, wait for my approval, then build.

### M1: Infrastructure and producer
- Docker Compose with one KRaft broker; `create_topics.py`; config; models; feed adapter;
  producer with reconnects, record mode and replay mode.
- **Done when:** the console consumer shows live trades keyed by product, a forced disconnect
  reconnects automatically and is logged, and 10 minutes of trades are recorded to a fixture.

### M2: Validation and dead-letter topic
- Adapter validation, DLQ helper with headers, unit tests with malformed messages
  (missing fields, non-numeric price, unknown side, bad timestamp).
- **Done when:** malformed test messages land in `trades.dlq` with correct headers, and none
  reach `trades`.

### M3: Candle builder
- Pure `CandleAggregator` with unit tests; Kafka runner; SQLite upserts; replay-on-assign
  recovery.
- **Required tests:** window boundary trades, late trades dropped and counted, duplicates
  ignored, VWAP and OHLC exact with `Decimal`, multiple products interleaved.
- **Done when:** killing and restarting the candle builder mid-stream produces candles
  identical to an uninterrupted run over the same replay fixture.

### M4: Spike detector, gap detector, raw sink
- Pure classes with unit tests; runners; Parquet sink with offset-range file names.
- **Required tests:** spike threshold and cooldown; gaps, duplicates and reconnect tagging;
  re-running the sink over the same offsets produces the same files, not duplicates.
- **Done when:** a replay fixture with injected gaps and a synthetic price spike produces
  exactly the expected alerts.

### M5: Dashboard, monitoring and README
- Lag monitor, Streamlit dashboard, README with architecture diagram, design decisions,
  how to run, measured results and a short demo video or GIF.
- **Done when:** `docker compose up` plus one command per process gives a working dashboard
  on live data, and the README's numbers come from real runs.

## Measurements to capture (for the README and resume)

Record these from real runs only. Never estimate or invent them.

- Trades per minute processed, per product and total.
- End-to-end latency p50 and p95 (`received_at` to candle emission, and exchange time to
  `received_at`).
- Reconnects, duplicates removed and gaps detected over a 24-hour run.
- Late trades dropped as a percentage of total.
- Time to recover after killing the candle builder.

## Conventions for Claude Code

- Type hints everywhere; `ruff` clean; small modules; `logging` instead of `print`.
- Ask before adding a dependency not listed in the tech stack.
- Never hard-code credentials or URLs outside `config.py`.
- If a documented API detail is unclear, stop and ask rather than guessing.
- Keep the README's "Design decisions" section updated as decisions are made.
