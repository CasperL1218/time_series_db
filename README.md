# Time Series DB for Trade Data (Java)

A small database for stock trades, built for CS 5321 (Practicum in Database
Systems, Cornell). It does two jobs:

- **Live queries:** a generator makes fake trades nonstop. You can ask
  questions about the most recent trades ("the average AAPL price over the
  last 20 trades"), and the answer updates as each new trade arrives.
- **Storage:** every trade is also saved to disk, in a named database. The
  data is still there after you restart, and you can ask questions about
  any time period ("how many trades between 9:30 and 10:00?").

You control everything from one interactive shell, using commands that look
like SQL.

**Joins** joining trades with a CSV table, e.g. adding each
ticker's sector so you can ask for "average price per sector", and loading
real trades from CSV files. The engine and the CSV loaders are built and
tested; the shell commands come next. See [Joins and CSV files](#joins-and-csv-files).

Team: Casper Liao, Daniel Zlotnick, Saanvi Ibrahimpatnam, Jasmine Li.

## Quick start

You need **Java (JDK) 16 or newer**. There is nothing else to install and no
build tool.

Build (Mac or Linux):
```bash
rm -rf out && javac -d out $(find src/main/java src/test/java -name "*.java")
```

Build (Windows PowerShell):
```powershell
Remove-Item -Recurse -Force out -ErrorAction SilentlyContinue
javac -d out (Get-ChildItem -Recurse -Filter *.java src/main/java,src/test/java).FullName
```

Start the shell:
```bash
java -cp out com.tsdb.shell.Shell                 # databases are saved in ./data
java -cp out com.tsdb.shell.Shell --data-dir tmp  # or somewhere else
```

Try a first session. Every command ends with `;`:
```sql
GENERATION START db=main window=count size=20;   -- start making trades, save them in "main"
SELECT AVG(price), COUNT(*) FROM LOCAL GROUP BY ticker;
VIEW;                                             -- watch it update; press Enter to stop
SELECT COUNT(*), AVG(price) FROM main LAST 10m WHERE ticker = AAPL;
GENERATION STOP;
SHOW DATABASES;
EXIT
```

## Key ideas in one minute

| Word | Meaning |
|---|---|
| **Trade** | One stock trade: a time, a ticker (like `AAPL`), a price, a quantity (`qty`), and a side (`BUY` or `SELL`). In the code it's called `DataPoint`. |
| **Window** | The most recent trades kept in memory: either the last N trades (`window=count`) or the last N seconds of trades (`window=time`). Older trades drop out. |
| **`LOCAL`** | Means "query the window". These queries stay running and update live. |
| **Database** | A named folder on disk (like `data/main/`) holding every trade ever saved to it. Querying it reads the file once and prints an answer. |
| **Aggregate** | A summary over many trades: `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `OPEN` (first value), `CLOSE` (last value). |
| **Join** | Combining trades with another table by matching a column, e.g. matching each trade's ticker to a row in `sectors.csv`. |

## How it works

```
                        ┌──> saved to disk        the database named by db=, in time order
generator thread ───────┤
(one trade every        ├──> window "all"         memory: the recent trades, unfiltered
 ~interval ms)          └──> window "query"       memory: recent trades that match your live query

SELECT ... FROM LOCAL  ->  a live query over the window; VIEW; shows it updating
SELECT ... FROM <db>   ->  reads that database once (finding the time range quickly), prints the result
```

Every generated trade goes **both** to disk and to the window:

- **`FROM LOCAL`** never touches the disk. As trades enter and leave the
  window, the answer is adjusted step by step instead of recalculated from
  scratch, so it stays fast.
- **`FROM <database>`** sees everything ever saved, including trades being
  generated right now.

Each trade passes through the same three steps on both paths:
**filter (`WHERE`) → window → aggregates**.

### The code, package by package

All code is under `src/main/java/com/tsdb/`.

| Package | What's in it |
|---|---|
| `data` | `DataPoint`, one trade, which never changes once created. `FinancialDataGenerator` makes fake trades for AAPL, MSFT, GOOG, NVDA, AMZN and TSLA. Each price moves up or down by up to $1 per trade, and the generator keeps its own clock. |
| `engine` | `StreamEngine` sends each trade through the filter, the window and the aggregates. `CountWindow` keeps the last N trades; `TimeWindow` keeps the last N seconds (by trade time, not the wall clock). When a window drops a trade, it reports it so the aggregates can subtract it. |
| `filter` | `WHERE` conditions: `FieldFilter` is one comparison (`price > 200`); `AndFilter` and `OrFilter` combine them. `FilterParser` reads the text. |
| `aggregate` | `COUNT`, `SUM` and `AVG` keep running totals. `MIN` and `MAX` use a clever queue so they stay fast. `OPEN`/`CLOSE` keep the first and last value. `GroupByAggregator` keeps one set of aggregates per group, and `GroupKey` says what a group is (ticker, side, and/or a time bucket). |
| `shell` | `Shell` is the command prompt. `QueryParser` reads `SELECT` statements. `DiskQuery` runs a query over a database. `Databases` creates, lists and deletes databases. `TimeLiterals` reads times like `10m` or `2026-11-20 12:05`. `Table` prints results as text tables. |
| `storage` | Saving trades to disk. See [Storage](#storage). |
| `join` | **New.** The join engine: `RefTable` and `Join`. See [Joins and CSV files](#joins-and-csv-files). |
| `csv` | **New.** Reading CSV files: `CsvReader`, `RefTableLoader` and `TradeCsvLoader`. |

### Storage

The storage code uses only standard Java, and it knows nothing about
queries; it only knows about trades.

- **Each trade is exactly 32 bytes** on disk: time, price, quantity, side,
  ticker, and a 4-byte checksum. Because every trade is the same size, the
  program can work out exactly where trade number *N* is in a file without
  any index. The byte-by-byte layout is in
  [docs/STORAGE_FORMAT.md](docs/STORAGE_FORMAT.md).
- **The checksum** is a number calculated from the other 28 bytes. If a
  crash damages a trade, the checksum no longer matches, so the damage is
  detected instead of read as a real trade.
- **Files ("segments"):** a database is split into files named
  `seg-<number>.tsd`, each holding up to 1,048,576 trades (32 MB). Only the
  newest file is written to.
- **Always in time order:** a database never accepts a trade older than its
  newest one. Because of this, the program finds a time range with a binary
  search (repeatedly halving the search space) instead of reading everything.
- **Reading while writing:** a query reads 64 KB at a time and sees the data
  as it was when the query started, so queries work while trades are still
  being added.
- **Durability:** new trades are collected in memory (64 KB) and forced onto
  the disk about once a second, and on `GENERATION STOP` and `EXIT`. If the
  program crashes, at most the last moment of unsaved trades is lost.
- **Recovery:** on startup, a half-written trade at the end of the newest
  file (from a crash) is moved to a `.torn-*` file and cut off. Any other
  damage stops the program with an error instead of guessing.
- **One program at a time:** a lock file stops two programs from opening the
  same database at once.

## Query language

Commands end with `;` and can span several lines. Upper or lower case
doesn't matter for keywords.

| Command | What it does |
|---|---|
| `GENERATION START db=<name> window=<count\|time> size=<n> [interval=<ms>] [events=<n>];` | Start making trades in the background and save them in database `<name>` (created if new). `count` keeps the last `n` trades in the window; `time` keeps the last `n` seconds. `interval` is the time between trades (default 400 ms). `events` is how many to make (default: until stopped). |
| `SELECT ... FROM LOCAL ...;` | Start a live query over the window. Prints how many trades match. |
| `SELECT ... FROM <database> ...;` | Run a query over a saved database and print the result. Works even when the generator is off. |
| `ALSO ...;` | Add to the last query: `WHERE` narrows it, `SELECT` adds aggregates, `GROUP BY` and `LIMIT` replace the old ones. |
| `VIEW;` | Watch the live query's full result, reprinted whenever it changes. Press Enter to stop. |
| `CHANGELOG;` | Watch the live query as a log: one new row per change. Press Enter to stop. |
| `GENERATION STOP;` | Stop making trades. The window can still be queried. |
| `SHOW DATABASES;` | List the databases: number of trades, size, newest trade, and which one is being written to. |
| `DROP DATABASE <name>;` | Delete a database and all its trades. Not allowed while the generator writes to it. |
| `LOAD TABLE <name> FROM '<file.csv>';` | Load a CSV as a table to join with. Its header needs a `ticker` or `side` column, which becomes the join key. Kept in memory until `EXIT`. |
| `SHOW TABLES;` | List the loaded tables: join key, other columns and number of rows. |
| `DROP TABLE <name>;` | Forget a loaded table. To change a table, drop it and load it again. |
| `LOAD CSV '<file.csv>' INTO <database>;` | Add a file of trades to a database (created if new). A bad row loads nothing. Not allowed into the database the generator writes to. |
| `HELP;` / `EXIT` | Show help / quit. |

Full grammar:
```
select     := SELECT ( * | aggregates ) FROM source [WHERE condition] [GROUP BY group] [LIMIT n]
also       := ALSO [SELECT aggregates] [WHERE condition] [GROUP BY group] [LIMIT n]
source     := LOCAL | database [ LAST duration | BETWEEN time AND time ] [ JOIN table ON key ]
database   := a letter, then letters, digits or _ (not LOCAL or a keyword)
table      := a table loaded with LOAD TABLE (named like a database)
key        := ticker | side                                        -- the table's key column
aggregates := aggregate ( , aggregate )*
aggregate  := ( AVG | SUM | MIN | MAX | OPEN | CLOSE ) ( price | qty )  |  COUNT(*)
condition  := field op value ( ( AND | OR ) field op value )*      -- AND binds tighter; no parentheses
field      := ticker | side | price | qty | column                 -- text fields allow only = and !=
column     := a column of the joined table (only with JOIN)
op         := = | != | > | < | >= | <=
group      := ( ticker | side | BUCKET(duration) | column ) ( , ... )*
load       := LOAD TABLE table FROM 'file' | LOAD CSV 'file' INTO database
duration   := <n>ms | <n>s | <n>m | <n>h | <n>d
time       := 2026-11-20 | '2026-11-20 12:05[:30]' | 12:05[:30] (today) | now
```

Rules worth knowing:
- **Time ranges** (`LAST`, `BETWEEN`) only work on a database.
  - `LAST 10m` counts back from the newest saved trade, not from the current
    time, so it still finds data after a restart.
  - `BETWEEN` includes both ends. Times are in your local time zone.
- **`LIMIT`** only works on a database and caps the rows printed (default
  100). For `LOCAL`, the window size is the limit.
- **`OPEN`, `MAX`, `MIN`, `CLOSE`** together give candlestick bars.
- **`BUCKET(1m)`** groups trades by the minute they happened in, lined up
  with the clock (so `BUCKET(1h)` starts on the hour).
- **Filtered windows:** a `LOCAL` query with `WHERE` only lets matching
  trades into its window, so a count window holds the last N *matching*
  trades.
- **`JOIN`** only works on a database, goes right after the database and
  its time range, and lets `WHERE` and `GROUP BY` use the table's columns.
  See [Joins and CSV files](#joins-and-csv-files).
- **Typos in tickers** (`ticker = APPL`) are an error, so they don't quietly
  match nothing. A ticker is known if the generator trades it or if the
  database being queried holds a trade with it (for example one loaded from
  a CSV).
- **A command that fails changes nothing.** If it fails while you're
  watching, the view keeps running.

Examples:
```sql
SELECT * FROM LOCAL WHERE ticker = NVDA AND price > 200;
SELECT AVG(price), MAX(qty), COUNT(*) FROM LOCAL GROUP BY side;
ALSO WHERE ticker = AAPL;

SELECT COUNT(*), AVG(price) FROM main GROUP BY ticker;
SELECT * FROM main BETWEEN '2026-11-20 12:00' AND '2026-11-20 12:05' LIMIT 20;
SELECT OPEN(price), MAX(price), MIN(price), CLOSE(price)
  FROM main LAST 1h WHERE ticker = TSLA GROUP BY BUCKET(5m);

GENERATION START db=test window=count size=20 events=1000;
SELECT COUNT(*) FROM test;
DROP DATABASE test;
```

Results print as text tables, with a summary line:
```
tsdb> SELECT COUNT(*), AVG(price) FROM main GROUP BY ticker LIMIT 4;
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

## Joins and CSV files

> **Scope of version 1: joins work only on saved databases** (`FROM main
> JOIN ...`), meaning the trades stored on disk. They don't work on the live
> window (`FROM LOCAL`). `LOAD CSV ... INTO` (below) is how you get real
> trades into a database to join against.

### What a join is here

A **join** combines two sources by matching a column. Our trades only have
a ticker, price, qty and side. A small CSV table can add more information
about each ticker:

```
samples/sectors.csv                       a trade
ticker,sector,company,exchange            2026-11-20 09:30:01  AAPL  187.42  250  BUY
AAPL,Tech,Apple Inc.,NASDAQ                    │
AMZN,Retail,"Amazon.com, Inc.",NASDAQ          └── matched on ticker → sector = Tech
...
```

After joining, you can filter and group a saved database by the new
columns:

```sql
LOAD TABLE sectors FROM 'samples/sectors.csv';
LOAD CSV 'samples/trades.csv' INTO history;      -- or use trades the generator saved
SELECT AVG(price), COUNT(*) FROM history JOIN sectors ON ticker GROUP BY sector;
SELECT * FROM history JOIN sectors ON ticker WHERE sector = Tech LIMIT 20;
SELECT COUNT(*) FROM main LAST 1h JOIN sectors ON ticker GROUP BY sector, BUCKET(10m);
SHOW TABLES;
DROP TABLE sectors;
```

Not in version 1: `SELECT ... FROM LOCAL JOIN ...` (a join over the live
window).

This kind of join, where each arriving trade looks up a stored table, is
Example 3 in the STREAM paper (Arasu et al., 2004).

### How it works

- **Hash join.** The CSV is read once into a hash map (`ticker → row`).
  Then each trade needs just one quick lookup. That stays fast no matter how
  big the database is, and the table is small enough to keep in memory.
- **A joined column is just a lookup.** The key (`ticker`) is already part of
  every trade, and each ticker has at most one row. So `sector` is simply
  "look up this trade's ticker in the table". Nothing about trades, windows,
  aggregates or storage had to change. The join adds three things:
  - `Join.matches(trade)`: does this trade have a row?
  - `Join.columnFilter(...)`: for `WHERE sector = Tech`
  - `Join.keyFunction(...)`: for `GROUP BY sector`
- **Runs inside the database read.** A database query already reads the
  saved trades once, in time order. The join adds one check to that loop:
  trades with no row are skipped (and counted), and the rest go on to
  `WHERE` and the aggregates as usual. Time ranges (`LAST`, `BETWEEN`) still
  use binary search, so only the trades in the range are joined.
- **Ready for the live window later.** `Join` only looks at one trade at a
  time and doesn't care where the trade came from. Supporting `FROM LOCAL`
  later means adding the same check to the live engine (`StreamEngine`);
  the engine itself won't change.

### The rules (agreed by the team)

| Rule | Why |
|---|---|
| **Inner join:** a trade with no row in the table is left out, and the result says how many were left out. | That's the SQL default, and reporting the count makes it obvious when the CSV is missing a ticker. |
| **Each key appears only once** in the CSV; a repeat is an error with its line number. | A ticker with two rows would count every one of its trades twice. |
| **Join only on `ticker` or `side`**, with a CSV column of the same name, and only with "equals". | That's what makes it a single hash lookup. |
| **Joined columns are text**, so `WHERE` on them allows only `=` and `!=`. | Keeps version 1 small. |
| **Column names** are letters, digits or `_`, and can't reuse `ticker` (except as the key), `side`, `price`, `qty`, `time` or `seq`. | So `WHERE price > 5` is never ambiguous. |
| **Tables can't be changed** once loaded: to change one, drop it and load it again. | A live query never sees half a table. |
| **Matching ignores upper/lower case**. | Matches how tickers already work. |

### Loading trades from a CSV

`TradeCsvLoader` adds real trades from a file to a database. The
shell command is `LOAD CSV 'file' INTO <database>;`. The file needs exactly
these columns, in any order:

```
time,ticker,price,qty,side
2026-11-20 09:30:01.338,NVDA,479.76,361,SELL
1795185002000,AMZN,145.04,245,buy
```

- `time` is epoch milliseconds (13 digits) or `yyyy-MM-dd HH:mm[:ss[.SSS]]`.
- `price` must be greater than 0, and `qty` a whole number greater than 0.
- `side` is BUY or SELL (any case). Tickers are 1–7 characters.
- **Rows must be in time order**, and the first row can't be older than the
  newest trade already in the database.
- **All or nothing:** the whole file is checked before anything is saved.
  If line 90,000 has a typo, nothing is saved, and the error says
  `Line 90000: ...`.

### CSV format accepted

Both loaders use `CsvReader`, which handles what real CSV files contain:
quoted values with commas (`"Alphabet, Inc."`), `""` for a quote inside
quotes, line breaks inside quotes, Windows line endings, blank lines, and
spaces around values. Every error names the line.

### Sample files

- [`samples/sectors.csv`](samples/sectors.csv): sector, company and
  exchange for the generator's tickers. TSLA is left out on purpose, to
  show trades with no match.
- [`samples/trades.csv`](samples/trades.csv): 60 trades from
  2026-11-20, in time order.

### Python prototype

[`prototypes/join/`](prototypes/join/) has the same join engine in about 300
lines of plain Python, with tests. It's the easiest way to read how the join
works, and it was written first as the reference for the Java code. Run it
with `cd prototypes/join && python3 join.py`.

## Tests

The tests are plain Java programs with a `main()` method; there's no test
framework. Each prints its checks and exits with an error code if any fail.

```bash
for t in WindowTest EngineContractTest FilterTest AggregatorTest QueryTest DatabasesTest \
         RecordCodecTest SegmentTest DiskStoreTest StorageRoundTripTest JoinTest CsvTest JoinQueryTest; do
  java -cp out com.tsdb.$t | tail -1
done
```

| Test | What it checks |
|---|---|
| `WindowTest` | windows drop the right trades |
| `EngineContractTest` | trades go filter → window → aggregates, in that order |
| `FilterTest` | comparisons, AND/OR, bad input |
| `AggregatorTest` | aggregates match a slow by-hand calculation; GROUP BY; aggregate syntax |
| `QueryTest` | FROM / LIMIT / BUCKET, times, OPEN/CLOSE, database queries vs. by-hand answers |
| `DatabasesTest` | database names, create, list, delete, reopen |
| `RecordCodecTest`, `SegmentTest` | the 32-byte format, file headers, binary search, crash recovery |
| `DiskStoreTest` | reading, file rolling, reopening, crashes, corruption, locking, memory stays constant |
| `StorageRoundTripTest` | 10,000 trades saved and read back exactly |
| `JoinTest` | **new:** table lookups, inner join, joined filters, group by sector vs. a by-hand answer, bad input |
| `CsvTest` | **new:** quotes, line endings and errors; loading tables; loading trades into a real database (all-or-nothing, time order, bad values); the sample files |

| `JoinQueryTest` | **new:** the `JOIN` clause, joined columns in `WHERE` / `GROUP BY`, joined database queries vs. by-hand counts on the sample files, and the four new shell commands run through the real shell |

`CsvTest` checks the sample files only when run from the repository's
top folder, and `JoinQueryTest` must be run from there. Storage tests use temporary folders and clean up after
themselves.

## Folder layout

```
src/main/java/com/tsdb/
  data/        DataPoint, FinancialDataGenerator
  engine/      StreamEngine, Window, CountWindow, TimeWindow
  filter/      Filter, FieldFilter, AndFilter, OrFilter, FilterParser
  aggregate/   Aggregator and the aggregates, GroupByAggregator, GroupKey
  shell/       Shell, QueryParser, DiskQuery, Databases, Tables, Catalog, TimeLiterals, Table
  storage/     saving trades to disk (DiskStore, Segment, RecordCodec, ...)
  join/        RefTable, Join                                   (new)
  csv/         CsvReader, RefTableLoader, TradeCsvLoader        (new)
src/test/java/com/tsdb/   every test, in one folder
samples/                  sample CSV files                      (new)
prototypes/join/          Python version of the join engine     (new)
docs/                     STORAGE_FORMAT.md: the 32-byte record, byte by byte
data/<database>/          one folder per database (not saved in git)
out/                      compiled classes (not saved in git)
```

## Next steps

1. **Joins on the live window:** `FROM LOCAL JOIN ... ON`, by adding the same
   join check to the live engine.
2. **Latest value:** the newest trade per ticker without reading the whole
   database.
3. **Side-by-side tickers:** one row per time bucket with one column per
   ticker, e.g. AAPL vs MSFT each minute. This would be a join of two trade
   series on time; because trades are stored in time order, the two sides
   can be merged in one pass.
4. **Faster database queries:** keep a count, sum, min and max per file, so
   queries can skip whole files. Only matters at millions of trades.

Differences from the original proposal: all tickers share one log instead
of one file per ticker; files are split by number of trades instead of by
time; and trades are never edited or deleted one at a time
(`DROP DATABASE` removes a whole database). Time ranges are still found by
binary search because the whole log is in time order.
