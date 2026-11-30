# Time Series DB for Trade Data (Java)

A small time series database for simulated stock trades, built for CS 5321
(Practicum in Database Systems, Cornell). It does two things:

- **Stream processing:** a generator produces trades continuously. Queries
  over a sliding window of recent trades update as each trade arrives.
- **Storage:** every trade is appended to a log on disk, which survives
  restarts and can be queried by time range.

Both are driven from one interactive shell with a SQL-like language.

Team: Casper Liao, Daniel Zlotnick, Saanvi Ibrahimpatnam, Jasmine Li.

## Quick start

You need JDK 16 or newer. There are no other dependencies and no build tool.

```bash
rm -rf out && javac -d out $(find src/main/java src/test/java -name "*.java")
java -cp out com.tsdb.Shell                 # stores trades in ./data
java -cp out com.tsdb.Shell --data-dir tmp  # or somewhere else
```

PowerShell build:
```powershell
Remove-Item -Recurse -Force out -ErrorAction SilentlyContinue
javac -d out (Get-ChildItem -Recurse -Filter *.java src/main/java,src/test/java).FullName
```

A first session:
```sql
GENERATION START window=count size=20;
SELECT AVG(price), COUNT(*) FROM LOCAL GROUP BY ticker;
VIEW;
-- press Enter to stop watching
SELECT COUNT(*), AVG(price) FROM DISK LAST 10m WHERE ticker = AAPL;
GENERATION STOP;
EXIT
```

## How it works

```
                        ┌──> DiskStore.append()   disk: every trade, in time order
generator thread ───────┤
(one trade every        ├──> engine "all"         memory: the sliding window, unfiltered
 ~interval ms)          └──> engine "query"       memory: window + the live query's filter and aggregates

SELECT ... FROM LOCAL  ->  rebuilds "query" from "all"; VIEW; prints it as it changes
SELECT ... FROM DISK   ->  scans the log once (time range found by binary search), prints the result
```

There are two query paths, and you choose one with `FROM`:

- **`FROM LOCAL`** is the live window in memory. The query stands: its
  aggregates are updated incrementally as trades enter and leave the window,
  without rescanning it. This path never reads the disk.
- **`FROM DISK`** is the stored log. The query runs once through the same
  filter and aggregates, over one sequential scan.

The disk is read only by `FROM DISK`, by `STORAGE`, and once per
`GENERATION START`. That last read fills the new window with the newest stored
trades and continues each ticker's price from its last stored value, so a
restart picks up where it left off.

### Engine (`com.tsdb`)

Each trade goes through **filter → window → aggregates**:

- **`DataPoint`**: an immutable trade with a timestamp, ticker, price, qty
  and side (BUY/SELL).
- **`FinancialDataGenerator`**: trades for AAPL, MSFT, GOOG, NVDA, AMZN and
  TSLA. Each price does a ±$1 random walk, and the generator keeps its own
  simulated clock.
- **`StreamEngine`**: runs one trade through the filter, the window and the
  aggregators.
- **Windows:**
  - `CountWindow` keeps the last N trades.
  - `TimeWindow` keeps the last T seconds, measured by trade timestamps, not
    the wall clock.
  - `add()` returns what it evicted, so the aggregates can subtract it.
- **Filters:** `FieldFilter` (one comparison) and `AndFilter` / `OrFilter`,
  built by `FilterParser`.
- **Aggregates:** each gets `onInsert` and `onEvict` calls.
  - `CountAgg`, `SumAgg` and `AvgAgg` cost O(1) per trade.
  - `MinAgg` and `MaxAgg` use a monotonic deque (amortised O(1)).
  - `OpenAgg` and `CloseAgg` give the first and last trade's value.
  - `GroupByAggregator` runs one copy per group. `GroupKey` defines the group:
    ticker, side and/or a time bucket.
- **Queries:**
  - `QueryParser` parses the statements.
  - `DiskQuery` runs `FROM DISK`.
  - `TimeLiterals` parses durations and times.
  - `Shell` is the REPL.

### Storage (`com.tsdb.storage`)

The log is append-only and uses only the JDK. It depends on `DataPoint`
alone, so it has no ties to the query code.

- **Records:** each trade is a fixed 32-byte binary record, ending in a
  CRC32C checksum.
- **Segments:**
  - The log is split into segment files `seg-<baseSeq>.tsd` of up to 1,048,576
    records (32 MiB). Only the newest segment is written to.
  - A record's sequence number is `baseSeq + index`. Its position in the file
    follows from that, so no index is needed.
- **Time order:** timestamps never decrease across the log, and `append`
  rejects an older trade. A time range is therefore found by binary search,
  first over the segments and then within one.
- **Reads:** `scanAll()`, `scanFromSeq(seq)` and `scan(fromTs, toTs)` return a
  cursor. A cursor reads 64 KB at a time and sees a snapshot of the log, so a
  scan can run while trades are still being appended.
- **Durability:**
  - Writes are buffered (64 KB) and fsynced about once a second while
    appending, as well as on `GENERATION STOP` and `EXIT`.
  - A process crash loses at most the unflushed buffer.
- **Recovery:**
  - On open, a half-written record at the end of the newest segment is moved
    to a `.torn-*` file and the segment is truncated.
  - Any other damage throws `CorruptStoreException` rather than guessing.
  - A lock file stops two processes from opening the same directory.
- **Interrupts:** the generator is stopped with a flag, never
  `Thread.interrupt()`, because an interrupt closes the store's files.

## Query language

Statements end with `;` and can span several lines. Keywords are
case-insensitive.

| Statement | What it does |
|---|---|
| `GENERATION START window=<count\|time> size=<n> [interval=<ms>] [events=<n>] [preload=on\|off];` | Start generating trades in the background. `count` keeps the last `n` trades and `time` the last `n` seconds. `interval` is the time between trades (default 400 ms). `events` is how many to make (default: until `GENERATION STOP`). `preload` fills the window from disk first (default `on`). |
| `SELECT ... FROM LOCAL ...;` | Define a live query over the window. Prints how many trades match. |
| `SELECT ... FROM DISK ...;` | Run a query over the stored trades and print the result. Works without the generator running. |
| `ALSO ...;` | Add to the last query: `WHERE` narrows it (AND), `SELECT` adds aggregates, `GROUP BY` and `LIMIT` replace theirs. A disk query is run again. |
| `VIEW;` | Watch the live query's full current result, refreshed up to once a second. Enter stops watching. |
| `CHANGELOG;` | Watch the live query as a log: one row per new trade or changed value. Enter stops watching. |
| `GENERATION STOP;` | Stop the generator. The window can still be queried. |
| `STORAGE;` | Show what's on disk: records, segments, bytes, how many are fsynced. |
| `HELP;` / `EXIT` | |

Grammar:
```
select     := SELECT ( * | aggregates ) FROM source [WHERE condition] [GROUP BY group] [LIMIT n]
also       := ALSO [SELECT aggregates] [WHERE condition] [GROUP BY group] [LIMIT n]
source     := LOCAL | DISK [ LAST duration | SINCE time | BETWEEN time AND time ]
aggregates := aggregate ( , aggregate )*
aggregate  := ( AVG | SUM | MIN | MAX | OPEN | CLOSE ) ( price | qty )  |  COUNT(*)
condition  := field op value ( ( AND | OR ) field op value )*      -- AND binds tighter; no parentheses
field      := ticker | side | price | qty                          -- ticker and side allow only = and !=
op         := = | != | > | < | >= | <=
group      := ( ticker | side | BUCKET(duration) ) ( , ... )*
duration   := <n>ms | <n>s | <n>m | <n>h | <n>d
time       := 2026-11-20 | '2026-11-20 12:05[:30]' | 12:05[:30] (today) | now
```

Rules worth knowing:
- **Time ranges** only work with `FROM DISK`.
  - `LAST 10m` counts back from the newest stored trade, not from now, so it
    still finds data after a restart.
  - `BETWEEN` includes both ends.
  - Times are in the local time zone.
- **`LIMIT`** only works with `FROM DISK`. It caps the rows printed (default
  100). For `FROM LOCAL`, the window size is the limit.
- **`OPEN` / `CLOSE`** are the first and last trade's value in the window or
  bucket. Together with `MAX` and `MIN` they make candlesticks.
- **`BUCKET(1m)`** groups trades by the minute they fall in, lined up with
  the local clock. It works on both paths.
- **Filtered windows:** a filtered `LOCAL` query only admits matching trades,
  so a count window holds the last N *matching* trades.
- **Unknown tickers:** a ticker the generator doesn't trade (`ticker = APPL`)
  is an error, so a typo doesn't silently match nothing.
- **Failed statements** change nothing. If one fails while you are watching,
  the view keeps running.

Examples:
```sql
SELECT * FROM LOCAL WHERE ticker = NVDA AND price > 200;
SELECT AVG(price), MAX(qty), COUNT(*) FROM LOCAL GROUP BY side;
ALSO WHERE ticker = AAPL;

SELECT COUNT(*), AVG(price) FROM DISK GROUP BY ticker;
SELECT * FROM DISK BETWEEN '2026-11-20 12:00' AND '2026-11-20 12:05' LIMIT 20;
SELECT OPEN(price), MAX(price), MIN(price), CLOSE(price)
  FROM DISK LAST 1h WHERE ticker = TSLA GROUP BY BUCKET(5m);
SELECT COUNT(*) FROM DISK SINCE 09:30 GROUP BY BUCKET(1h), side;
```

Results print as ASCII tables. A disk query prints its table and a summary line:
```
tsdb> SELECT COUNT(*), AVG(price) FROM DISK GROUP BY ticker LIMIT 4;
+--------+----------+------------+
| ticker | COUNT(*) | AVG(price) |
+--------+----------+------------+
| AAPL   |      326 |     374.08 |
| AMZN   |      301 |     425.13 |
| GOOG   |      356 |      86.73 |
| MSFT   |      367 |     101.68 |
+--------+----------+------------+
4 rows (2 more, raise LIMIT) from 2000 trades, 16 ms
```

There are two ways to watch a live query:

- **`VIEW;`** shows its full current result as a table. It is reprinted
  whenever the result changes, at most once a second, under the time of the
  newest trade.
- **`CHANGELOG;`** shows a log instead: one table that gains a row per new
  trade, or with aggregates a row per value that changed (`-` means a group
  left the window).

With a count window, each new trade pushes the oldest one out, so a
`GROUP BY ticker` changes two groups per trade.

```
tsdb> SELECT COUNT(*), AVG(price) FROM LOCAL GROUP BY ticker;
10 of 10 trades match. VIEW; to watch.
tsdb> VIEW;
Current state of the last 10 trades (Enter to stop):

01:09:16.443
+--------+----------+------------+
| ticker | COUNT(*) | AVG(price) |
+--------+----------+------------+
| AAPL   |        1 |     354.92 |
| AMZN   |        2 |     244.46 |
| GOOG   |        4 |     208.70 |
| MSFT   |        1 |     117.34 |
| NVDA   |        2 |     221.25 |
+--------+----------+------------+
```

## Tests

The tests are plain `main()` harnesses with no framework. Each one exits
with status 1 on any failure.

```bash
for t in WindowTest EngineContractTest FilterTest AggregatorTest QueryTest; do java -cp out com.tsdb.$t | tail -1; done
for t in RecordCodecTest SegmentTest DiskStoreTest StorageRoundTripTest; do java -cp out com.tsdb.storage.$t | tail -1; done
```

| Test | Covers |
|---|---|
| `WindowTest` | count and time window eviction |
| `EngineContractTest` | the filter → window → aggregates order |
| `FilterTest` | operators, AND/OR, bad input |
| `AggregatorTest` | aggregates vs. brute force, GROUP BY, aggregate syntax |
| `QueryTest` | FROM / LIMIT / BUCKET parsing, times, OPEN/CLOSE, `FROM DISK` vs. brute force on a real store |
| `RecordCodecTest`, `SegmentTest` | record format, headers, binary search, torn-tail recovery |
| `DiskStoreTest` | scans, segment rolling, reopening, crashes, corruption, locking, concurrency, constant memory |
| `StorageRoundTripTest` | 10,000 generated trades written and read back |

The storage tests use temporary directories and delete them afterwards.

## Layout

```
src/main/java/com/tsdb/           shell, query parser, engine, windows, filters, aggregates, generator
src/main/java/com/tsdb/storage/   the append-only log
src/test/java/com/tsdb/...        test harnesses
data/                             default data directory (git-ignored)
out/                              compiled classes (git-ignored)
```

## Next steps

1. **Latest value:** the newest trade per ticker, e.g. `SELECT CLOSE(price)
   FROM DISK GROUP BY ticker` today, or a cheaper dedicated lookup that
   doesn't scan.
2. **Real data:** a `LOAD CSV 'file';` statement that bulk-appends historical
   trades. This gives real prices and much larger datasets to test on.
3. **Multi-ticker alignment:** one row per time bucket with one column per
   ticker, so series can be compared side by side.
4. **Faster disk aggregates:** keep a count, sum, min and max per segment, so
   `FROM DISK` can skip whole segments instead of reading them. This only
   matters once the log reaches millions of trades.

Design choices that differ from the original proposal: there is one log for
all tickers rather than one file per series, segments are split by record
count rather than by time, and there are no updates or deletes. Because the
whole log is in time order, time ranges are still found by binary search, and
a per-ticker query filters within the range.
