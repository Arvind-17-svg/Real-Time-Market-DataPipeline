# Real-Time Market Data Pipeline

A local, Docker-based streaming pipeline that ingests live trades from the public Coinbase
Exchange feed, publishes them to Kafka, and processes them with independent consumers
(candles, spike alerts, gap detection, raw Parquet history, dashboard).

The focus is **correctness under real-world messiness**: reconnects, duplicates, late data,
gaps and malformed messages. It is not a trading system.

> Status: all five milestones are built: producer (M1), validation and dead-letter topic
> (M2), candle builder (M3), spike detector, gap detector and raw Parquet sink (M4), and
> the dashboard, lag monitor and measured results (M5).

## Architecture

```mermaid
flowchart LR
    WS["Coinbase Exchange<br/>WebSocket (matches, heartbeat)"] --> FEED["feed producer<br/>adapter: raw msg → Trade"]
    FEED -->|valid, key = product_id| T[("trades<br/>3 partitions")]
    FEED -->|invalid, raw bytes + headers| DLQ[("trades.dlq")]
    T --> CB["candle builder"]
    T --> SD["spike detector"]
    T --> GD["gap detector"]
    T --> RS["raw sink"]
    CB --> C1[("candles-1m")]
    CB --> DB[("SQLite (WAL)<br/>candles · alerts · gaps")]
    SD --> AL[("alerts")]
    SD --> DB
    GD --> AL
    GD --> DB
    RS --> PQ[("Parquet<br/>data/raw/date=/product=/")]
    DB --> UI["Streamlit dashboard"]
    PQ -->|DuckDB| UI
    T -.->|offsets via admin API| LAG["lag monitor"]
    DLQ -.-> LAG
    LAG --> UI
```

Each consumer is its own process and consumer group: it reads every trade, and can be
stopped, restarted or replayed without affecting the others.

## Layout

```
src/market_stream/
├── config.py, models.py
├── common/        Kafka factories, shared consumer loop, recovery, shutdown, logging
├── producers/     feed/: Coinbase WebSocket -> Kafka `trades`
├── consumers/     candles/, spikes/, gaps/, raw_sink/
├── storage/       SQLite serving store (candles, alerts, gaps)
├── monitoring/    lag.py (consumer lag), report.py and recovery.py (measurements)
└── dashboard/     app.py (Streamlit), queries.py
scripts/           create_topics.py; fixtures/make_injected_fixture.py
tests/             common/, producers/, consumers/, storage/, monitoring/, dashboard/,
                   integration/, fixtures/
```

## How to run

Requires Docker Desktop and Python 3.11+.

```bash
# 1. Python environment
uv sync                                    # creates .venv with dev tools
source .venv/bin/activate
cp .env.example .env                       # optional: every setting has a default

# 2. Kafka (single KRaft broker) and topics
docker compose up -d
python scripts/create_topics.py

# 3. Producer: live feed -> `trades`
python -m market_stream.producers.feed.main

# 4. Consumers, one terminal each (each is its own consumer group)
python -m market_stream.consumers.candles.main    # -> candles-1m + SQLite candles
python -m market_stream.consumers.spikes.main     # -> alerts + SQLite alerts
python -m market_stream.consumers.gaps.main       # -> alerts + SQLite alerts and gaps
python -m market_stream.consumers.raw_sink.main   # -> data/raw/**/*.parquet

# 5. Dashboard: http://localhost:8501
streamlit run src/market_stream/dashboard/app.py

# Optional: watch raw trades, keyed by product
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic trades --property print.key=true
```

On a laptop, keep the machine awake during long runs (macOS: `caffeinate -i` in another
terminal). A sleeping Mac freezes every process, which shows up as a stall, gaps and a
consumer-group rebalance (this happened during the first measurement run).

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

# Replay the test recording with injected gaps and a price spike (see below)
python -m market_stream.producers.feed.main --replay tests/fixtures/injected_gaps_spike.jsonl.gz --speed 0

# Process what is in the topic and exit (any consumer)
python -m market_stream.consumers.gaps.main --until-caught-up

# Look at candles, alerts and gaps
sqlite3 data/market.db "SELECT product_id, window_start, open, high, low, close, trade_count FROM candles ORDER BY window_start DESC LIMIT 10"
sqlite3 data/market.db "SELECT type, product_id, event_time, details FROM alerts ORDER BY event_time DESC LIMIT 10"
sqlite3 data/market.db "SELECT * FROM gaps ORDER BY after_time DESC LIMIT 10"

# Measured results for a run (see "Measured results")
python -m market_stream.monitoring.report --since 2026-12-16T23:34:00Z --until 2026-12-16T23:54:00Z
python -m market_stream.monitoring.recovery --runs 3      # stop your own candle builder first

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
mid-stream (`DEBUG_CRASH_AFTER=<n>` hard-exits a consumer after n records, with no commit
and no flush), restarted, and its candles must equal an
uninterrupted run's, row for row.

The candle builder, spike detector and gap detector share one Kafka loop
(`common/consumer_runner.py`): assignment and replay planning, batch processing, and the
order *upsert to SQLite → produce → wait for delivery → commit with resume hint*. Each
detector is a pure class with no Kafka imports.

## Spike detector

For each trade, the detector compares its price with the price **60 s earlier by event
time** (the last trade at or before `event_time − 60 s`) and alerts when the move is at
least `SPIKE_THRESHOLD_PCT` (default 0.5 %). Alert details: `pct_change`, `direction`,
`price`, `ref_price`, `ref_time`, `trade_id`.

**Cooldown:** event time is split into fixed 2-minute blocks (`SPIKE_COOLDOWN_S`), and each
product raises at most one alert per block. The alert ID is a hash of (type, product,
block), so a replay produces the same alerts with the same IDs. Late (more than 5 s behind)
and duplicate trades are ignored, as in the candle builder.

## Gap detector

Coinbase trade IDs are consecutive per product, so a missing trade shows up as a jump when
the next one arrives:

- `trade_id == last + 1`: normal.
- `trade_id > last + 1`: a gap. One row goes to the SQLite `gaps` table (first and last
  missing ID, count, the times on both sides) and one `trade_gap` alert is raised.
- `trade_id <= last`: a duplicate (for example a `last_match` re-sent after a reconnect),
  counted, no alert.

**Reconnect tagging:** every trade carries `feed_session`, the time its WebSocket connection
was opened. A gap whose two neighbouring trades came from different connections is tagged
`during_reconnect=true`. Gap and alert IDs are deterministic, so replays only re-upsert.

## Raw sink

Every trade is written to Parquet as replayable history:

```
data/raw/date=YYYY-MM-DD/product=<id>/p<partition>-<first_offset>-<last_offset>.parquet
```

- A batch closes at 5,000 records (`RAW_SINK_BATCH_SIZE`), when record time crosses a
  60 s boundary (`RAW_SINK_FLUSH_S`), or after 60 s with no new records.
- Each file is written to a temporary name, synced, then renamed; offsets are committed
  only after all of a batch's files are in place.
- On start, the sink deletes every file of the partition at or after the offset it resumes
  from (rewinding to the start of a file that straddles it), so each offset ends up in
  exactly one file. A rerun over the same offsets (new group, or offsets reset) replaces
  those files instead of adding duplicates. Count and record-time boundaries depend only on
  the data, so an uninterrupted rerun produces the same file names too.
- `price` and `size` are stored as `decimal128(38,18)` (exact). Each row also keeps
  `kafka_partition` and `kafka_offset`.

## Test recording with injected faults

`scripts/fixtures/make_injected_fixture.py` turns the real 10-minute capture
(`trades_sample.jsonl.gz`) into `injected_gaps_spike.jsonl.gz`, plus
`injected_gaps_spike.expected.json` with the answers:

| Injected | Expected result |
|---|---|
| 3 BTC-USD trades removed at ~2 min | one gap of 3 |
| 1 ETH-USD trade removed at ~4 min | one gap of 1 |
| 5 SOL-USD trades removed at ~6 min, with a new connection (`session`) from there on | one gap of 5, `during_reconnect=true` |
| ETH-USD prices raised 1 % from 10 s into a cooldown block at ~8 min | exactly one spike, +1.05 % |

The expected alerts come from what was injected, not from running the detectors. The
generator is deterministic (same bytes every run).

- `tests/integration/test_detectors.py` replays both recordings through Kafka. The real
  capture must produce **no** alerts; the injected one must produce **exactly** the four
  expected alerts and three gap rows, in SQLite and on the alerts topic.
- `tests/integration/test_raw_sink.py` hard-kills the raw sink mid-batch and restarts it.
  Every trade offset must be archived exactly once, the files must match an uninterrupted
  run's, and a second run over the same offsets must leave the same files.

## Dashboard

`streamlit run src/market_stream/dashboard/app.py`, then open http://localhost:8501. The
live panels refresh every 5 s (`DASHBOARD_REFRESH_S`).

| Panel | Source |
|---|---|
| Candlestick chart with VWAP and volume, per product, last N hours | SQLite `candles` |
| Trades per minute, per product and total | `candles.trade_count` |
| Latest alerts (spike, gap, late trade) | SQLite `alerts` |
| Gaps in the last 24 h, with `during_reconnect` | SQLite `gaps` |
| Dead-letter count | `trades.dlq` offsets (admin API) |
| Consumer lag per group and partition | lag monitor |
| Exchange → received latency, p50 / p95, last 5 min | Parquet archive via DuckDB |
| Candle emission latency, p50 / p95, last hour | `candles` latency columns |

Everything is read-only: SQLite opens with `mode=ro`, and Kafka is read through the admin
API without joining a consumer group. Time windows count back from the newest data, so a
replayed recording displays too; "Newest candle closed … ago" shows how fresh it is.

**Recording the demo GIF.** Start the stack (the "How to run" steps), let it run 10+
minutes so the chart has candles, then record the browser window (macOS: Cmd+Shift+5,
"Record Selected Portion"), and convert, e.g. `ffmpeg -i demo.mov -vf "fps=10,scale=1200:-1"
docs/demo.gif`. To show alerts and gaps on demand, replay the injected recording into the
running pipeline (see "Test recording with injected faults").

## Monitoring

`monitoring/lag.py` computes lag per group and partition as
`end offset − max(committed, log start)`: records deleted by retention can no longer be
processed, so they don't count. A partition the group has never committed shows no lag
value instead of a misleading one. Offsets come from `list_consumer_group_offsets` and
`list_offsets`, so watching lag never triggers a rebalance.

## Measured results

All figures below come from real runs on a MacBook (Kafka in Docker, all processes
local), BTC-USD, ETH-USD and SOL-USD, on 2026-12-16. They were produced by
`monitoring.report` and `monitoring.recovery`; nothing is estimated.

### Steady state: 20-minute live window (23:34–23:54 UTC)

| Measure | Value |
|---|---|
| Trades processed | 22,571 (1,128.6 per minute) |
| · BTC-USD | 18,417 (920.9 per minute) |
| · ETH-USD | 2,331 (116.6 per minute) |
| · SOL-USD | 1,823 (91.2 per minute) |
| `received_at` → candle written, p50 / p95 | 602 ms / 1,000 ms |
| Exchange time → `received_at`, p50 / p95 | −89 ms / −24 ms |
| · jitter (p95 − p50), offset-free | 65 ms |
| Candles | 60 (3 products × 20 minutes, none missing) |
| Late trades dropped | 0 (0.000 %) |
| Duplicate trade records | 0 |
| Reconnects / gaps | 0 / 0 |
| Dead-lettered messages | 0 |

- Candle counts cross-check against the Parquet archive exactly for BTC and ETH; SOL
  differs by one trade at the window edge (candles cut by event time, the archive by
  `received_at`).
- Exchange → `received_at` is negative for 96.8 % of trades: this machine's clock is about
  0.1 s behind Coinbase's, so only the 65 ms jitter is a true latency figure.
- Candle latency is dominated by the consumer loop's 1 s poll timeout
  (`consume(500, timeout=1.0)` rarely fills at ~19 trades/s); lowering
  `CONSUMER_POLL_TIMEOUT_S` trades more commits for lower latency.

### Recovery after killing the candle builder (SIGKILL, 60 s down, live data)

| Run | Backlog at restart | Partitions assigned | Recovered (committed past backlog) |
|---|---|---|---|
| 1 | 1,269 records | 1.0 s | 1.5 s |
| 2 | 1,190 records | 1.0 s | 2.4 s |
| 3 | 1,538 records | 0.5 s | 1.8 s |

Median **1.8 s**, worst 2.4 s, including process start, group join and the replay from
the resume hint. Downtime was longer than the 45 s session timeout, so the broker had
already dropped the dead member (a shorter downtime adds that wait).

### Incident: a 10-minute laptop sleep (23:22–23:32 UTC)

The Mac went to sleep during the first run and froze every process. What the pipeline
recorded when it woke:

- The WebSocket had died (keepalive ping timeout); the producer reconnected in 0.7 s
  (disconnect #1 → reconnect #1).
- 36 trades queued in the producer had passed Kafka's 300 s message timeout; each delivery
  failure was logged individually.
- The gap detector flagged the loss as 3 gaps, **14,742 missing trades** (BTC 12,349,
  ETH 1,555, SOL 838), all tagged `during_reconnect=true`, as alerts and `gaps` rows.
- Consumers rejoined their groups and continued; no candle was reopened or corrupted.

Nothing was lost silently: every missing trade is accounted for by a gap alert.

### Not yet measured

A 24-hour run (reconnects, duplicates and gaps per day). Run the stack with
`caffeinate -i`, then `python -m market_stream.monitoring.report --since <start> --until <end>`.

## Design decisions

- **Gap detection uses `trade_id`, not `sequence`.** On the Coinbase feed, `sequence` is shared
  by every message type, so consecutive trades never differ by exactly 1 (a live capture showed
  jumps of 2 to 3,944). The docs do not promise `trade_id` is contiguous, but they say messages
  can be dropped and advise tracking `last_trade_id` from the heartbeat channel. A live capture
  showed `trade_id` contiguous per product and heartbeat `last_trade_id` always in agreement.
  The gap detector therefore tracks `trade_id` jumps per product.
- **Heartbeats stay out of Kafka (M4).** The producer compares each heartbeat's
  `last_trade_id` with the last trade it received and counts mismatches (`heartbeat_ahead` in
  its stats log). A trade ID jump already shows every missing trade once the next trade
  arrives, and putting heartbeats on `trades` would break the rule that it holds only
  validated trades.
- **Reconnects lose trades, and that is made visible.** The feed does not resend trades missed
  while disconnected. In a smoke run with two forced reconnects, every reconnect left a gap of
  2 to 14 trades. The producer stamps each trade with `feed_session` (when its connection
  opened), and the gap detector tags gaps that span two connections `during_reconnect=true`.
  This works the same in replays, because recordings store the session too (older
  recordings without it replay as session 0, "unknown", and are never tagged).
- **Spike cooldown uses fixed event-time blocks.** A cooldown that starts at each alert
  depends on which alert came first, so after a restart (replaying from part-way through) it
  could pick a different alert. Fixed 2-minute blocks give at most one alert per product per
  block, and depend only on the data, so replays are exact.
- **One shared consumer loop.** Candles, spikes and gaps differ only in their pure logic and
  how far back a restart must replay; `common/consumer_runner.py` holds the Kafka loop,
  recovery planning and commit order once.
- **The raw sink is exactly-once at the file level.** At-least-once delivery plus
  offset-range file names and a cleanup on start of every file at or after the resume
  offset mean a crash, restart or rerun never duplicates or loses a trade in the archive.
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
- **Latency is measured on clocks that can be compared.** Exchange time → `received_at`
  is one-way across two clocks (Coinbase's and ours), so it includes their offset and can
  be negative; the report shows it as measured, with p95 − p50 (offset-free jitter) next to
  it. Candle emission latency uses two local timestamps, the `received_at` of the trade
  whose arrival closed the window and the time the candle was first written, kept in two
  extra SQLite columns that a re-emission after a restart never overwrites.
- **Measurements come from durable data, not logs.** Reconnects are distinct
  `feed_session` values; duplicates are archived records minus distinct trade ids; gaps
  and late trades come from SQLite. Any run can be re-measured later from its data.
- **Schema changes migrate in place.** New columns are added on open, inside one write
  transaction, because several consumers open the database at the same moment (the first
  live run hit exactly that race).
- **The DLQ helper is shared.** It lives in `common/dlq.py` so consumers (M3+) can use it for
  records they cannot deserialize, with their own `stage` value.
