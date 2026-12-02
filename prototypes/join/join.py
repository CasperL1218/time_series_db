"""
Join engine prototype, version 1: lookup join of trades with a CSV table.

    SELECT AVG(price), COUNT(*) FROM main JOIN sectors ON ticker GROUP BY sector;

This is a Python reference for Saanvi's part of the join feature. The
classes mirror the Java API the team agreed on (com.tsdb.join.RefTable and
com.tsdb.join.Join), so the Java version is a direct translation.

The key idea: the join key (ticker) is a field of the trade, and each key
matches at most one table row. So a joined column is just a function of the
trade:

    sector(trade) = table.lookup(trade.ticker, "sector")

That means the join needs only:
  1. a check  "does this trade have a row?"        (inner join: drop it if not)
  2. a filter on a joined column                    (WHERE sector = Tech)
  3. a group key on a joined column                 (GROUP BY sector)

Trades, windows, aggregators and storage don't change at all.

Algorithm: hash join. Build a dict from the small table once (O(m)), then
probe it once per trade (O(1)). This works the same for a stored database
scan and for the live window.
"""

import re
from collections import deque
from dataclasses import dataclass

# Columns a trade already has. A table column can't reuse these names
# (except the join key itself), or "WHERE side = ..." would be ambiguous.
TRADE_FIELDS = {"ticker", "side", "price", "qty", "time", "seq"}
JOIN_KEYS = {"ticker", "side"}            # text fields a table can be joined on
COLUMN_NAME = re.compile(r"^[a-z][a-z0-9_]*$")


@dataclass(frozen=True)
class Trade:
    """Same fields as the Java DataPoint."""
    ts: int          # epoch milliseconds
    ticker: str
    price: float
    qty: int
    side: str        # "BUY" or "SELL"


# ---------------------------------------------------------------------------
# RefTable: one loaded CSV, held in memory as a hash map  key -> row
# ---------------------------------------------------------------------------

class RefTable:
    """
    A reference table, e.g. sectors.csv:

        ticker,sector,company
        AAPL,Tech,Apple
        JPM,Finance,JPMorgan

    Rows are stored in a dict keyed by the (upper-cased) key column, so a
    lookup is O(1). Memory is O(number of rows); these tables are small.

    The CSV loader (Teammate A) creates a RefTable and calls add_row() once
    per line. Java does the same through RefTable.Builder, which makes the
    finished table immutable; here, call freeze() when loading is done.
    """

    def __init__(self, name, key_column, columns):
        columns = [c.strip().lower() for c in columns]
        key_column = key_column.strip().lower()
        if key_column not in JOIN_KEYS:
            raise ValueError(f"a table can only be joined on ticker or side, not '{key_column}'")
        if key_column not in columns:
            raise ValueError(f"key column '{key_column}' is not one of the columns {columns}")
        if len(set(columns)) != len(columns):
            raise ValueError(f"duplicate column names in {columns}")
        for c in columns:
            if not COLUMN_NAME.match(c):
                raise ValueError(f"column '{c}' must be lower-case letters, digits or _, starting with a letter")
            if c != key_column and c in TRADE_FIELDS:
                raise ValueError(f"column '{c}' clashes with a trade field; rename it in the CSV")

        self.name = name
        self.key_column = key_column
        self.columns = columns
        self._key_index = columns.index(key_column)
        self._rows = {}          # "AAPL" -> {"ticker": "AAPL", "sector": "Tech", ...}
        self._frozen = False

    def add_row(self, cells, line_number):
        """Adds one CSV row. line_number is only used in error messages."""
        if self._frozen:
            raise ValueError(f"table '{self.name}' is already loaded; DROP it and LOAD it again to change it")
        if len(cells) != len(self.columns):
            raise ValueError(f"line {line_number}: expected {len(self.columns)} values, got {len(cells)}")
        cells = [c.strip() for c in cells]
        key = cells[self._key_index].upper()
        if not key:
            raise ValueError(f"line {line_number}: the {self.key_column} value is empty")
        if key in self._rows:
            # A key with two rows would turn one trade into two and double COUNT/SUM.
            raise ValueError(f"line {line_number}: {self.key_column} '{key}' appears twice; keys must be unique")
        row = dict(zip(self.columns, cells))
        row[self.key_column] = key
        self._rows[key] = row

    def freeze(self):
        self._frozen = True
        return self

    def lookup(self, key, column):
        """The value of `column` in the row whose key is `key`, or None if there is no such row."""
        row = self._rows.get(key.upper())
        return None if row is None else row[column]

    def size(self):
        return len(self._rows)


# ---------------------------------------------------------------------------
# Join: "JOIN <table> ON <field>"
# ---------------------------------------------------------------------------

class Join:
    """
    Joins trades to a RefTable where trade.<on> == row.<on>.

    Inner join: a trade with no matching row is dropped. The caller counts
    those, so the user can be told "12 trades had no row in sectors".
    """

    def __init__(self, table, on):
        on = on.strip().lower()
        if on != table.key_column:
            raise ValueError(f"table '{table.name}' is keyed on {table.key_column}, so join ON {table.key_column}")
        self.table = table
        self.on = on

    def _key(self, trade):
        return trade.ticker if self.on == "ticker" else trade.side

    def matches(self, trade):
        """Inner join test: does this trade have a row in the table?"""
        return self.table.lookup(self._key(trade), self.on) is not None

    def column(self, trade, column):
        """A joined column's value for this trade, e.g. column(t, 'sector') -> 'Tech'."""
        self._check_column(column)
        return self.table.lookup(self._key(trade), column)

    def column_filter(self, column, op, value):
        """
        WHERE <column> = <value>  or  WHERE <column> != <value>, case-insensitive.
        Returns a function trade -> bool, the Python stand-in for a Java Filter.
        """
        self._check_column(column)
        if op not in ("=", "!="):
            raise ValueError(f"joined text columns only support = and !=, not '{op}'")
        wanted = value.strip().upper()

        def test(trade):
            v = self.table.lookup(self._key(trade), column)
            equal = v is not None and v.upper() == wanted
            return equal if op == "=" else not equal

        test.describe = f"{column}{op}{value}"
        return test

    def group_key(self, column):
        """GROUP BY <column>: a function trade -> group name."""
        self._check_column(column)
        return lambda trade: self.table.lookup(self._key(trade), column)

    def _check_column(self, column):
        if column not in self.table.columns:
            raise ValueError(f"table '{self.table.name}' has no column '{column}'; it has {self.table.columns}")


# ---------------------------------------------------------------------------
# Aggregates: unchanged by the join. Same onInsert/onEvict idea as the Java ones.
# ---------------------------------------------------------------------------

class Count:
    label = "COUNT(*)"
    def __init__(self): self.n = 0
    def on_insert(self, t): self.n += 1
    def on_evict(self, t): self.n -= 1
    def result(self): return self.n

class Sum:
    def __init__(self, field):
        self.field, self.total, self.n = field, 0.0, 0
        self.label = f"SUM({field})"
    def on_insert(self, t): self.total += getattr(t, self.field); self.n += 1
    def on_evict(self, t): self.total -= getattr(t, self.field); self.n -= 1
    def result(self): return self.total if self.n else float("nan")

class Avg(Sum):
    def __init__(self, field):
        super().__init__(field)
        self.label = f"AVG({field})"
    def result(self): return self.total / self.n if self.n else float("nan")


class GroupBy:
    """One set of aggregates per group; a group disappears when its last trade is evicted."""

    def __init__(self, key_fn, make_aggs):
        self.key_fn, self.make_aggs = key_fn, make_aggs
        self.groups = {}       # group name -> [aggregators]
        self.counts = {}       # group name -> trades in that group

    def on_insert(self, t):
        g = self.key_fn(t)
        if g not in self.groups:
            self.groups[g], self.counts[g] = self.make_aggs(), 0
        for a in self.groups[g]: a.on_insert(t)
        self.counts[g] += 1

    def on_evict(self, t):
        g = self.key_fn(t)
        for a in self.groups[g]: a.on_evict(t)
        self.counts[g] -= 1
        if self.counts[g] == 0:
            del self.groups[g], self.counts[g]

    def results(self):
        return {g: [a.result() for a in aggs] for g, aggs in sorted(self.groups.items())}


# ---------------------------------------------------------------------------
# Where the join step goes in the two query paths
# ---------------------------------------------------------------------------

def run_disk_query(trades, join, make_aggs, where=None, group_by=None):
    """
    SELECT <aggs> FROM <db> JOIN <table> ON ... [WHERE ...] [GROUP BY ...]

    Mirrors DiskQuery.run in Java: one pass over the stored trades.
    The join check is the only new line in the loop.
    Returns (result, stats). Result is a list of values, or {group: [values]}.
    """
    stats = {"scanned": 0, "unmatched": 0, "matched": 0}
    sink = GroupBy(group_by, make_aggs) if group_by else None
    aggs = None if sink else make_aggs()

    for t in trades:
        stats["scanned"] += 1
        if not join.matches(t):          # <-- NEW: the join step (inner join)
            stats["unmatched"] += 1
            continue
        if where and not where(t):       # existing WHERE (may use joined columns)
            continue
        stats["matched"] += 1
        if sink: sink.on_insert(t)
        else:
            for a in aggs: a.on_insert(t)

    result = sink.results() if sink else [a.result() for a in aggs]
    return result, stats


class LiveQuery:
    """
    SELECT <aggs> FROM LOCAL JOIN <table> ON ... with a count window of `size`.

    Mirrors the Java StreamEngine: join -> filter -> window -> aggregates.
    The table never changes, so each trade is joined once, on arrival
    (the paper's [Now] lookup), and the aggregates stay incremental.
    Like today's filtered LOCAL queries, the window holds the last `size`
    trades that passed the join and the WHERE.
    """

    def __init__(self, size, join, make_aggs, where=None, group_by=None):
        self.size, self.join, self.where = size, join, where
        self.window = deque()
        self.sink = GroupBy(group_by, make_aggs) if group_by else None
        self.aggs = None if self.sink else make_aggs()
        self.unmatched = 0

    def on_trade(self, t):
        if not self.join.matches(t):     # <-- NEW: the join step
            self.unmatched += 1
            return
        if self.where and not self.where(t):
            return
        self.window.append(t)
        self._insert(t)
        if len(self.window) > self.size:
            self._evict(self.window.popleft())

    def _insert(self, t):
        if self.sink: self.sink.on_insert(t)
        else:
            for a in self.aggs: a.on_insert(t)

    def _evict(self, t):
        if self.sink: self.sink.on_evict(t)
        else:
            for a in self.aggs: a.on_evict(t)

    def result(self):
        return self.sink.results() if self.sink else [a.result() for a in self.aggs]


# ---------------------------------------------------------------------------
# Demo: python3 join.py
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import random

    sectors = RefTable("sectors", "ticker", ["ticker", "sector", "company"])
    for i, line in enumerate(["AAPL,Tech,Apple", "MSFT,Tech,Microsoft", "NVDA,Tech,Nvidia",
                              "AMZN,Retail,Amazon", "GOOG,Tech,Alphabet"], start=2):
        sectors.add_row(line.split(","), i)
    sectors.freeze()                                  # TSLA left out on purpose

    rng = random.Random(42)
    trades = [Trade(1_000 * i, rng.choice(["AAPL", "MSFT", "GOOG", "NVDA", "AMZN", "TSLA"]),
                    round(rng.uniform(50, 500), 2), rng.randint(1, 500), rng.choice(["BUY", "SELL"]))
              for i in range(1000)]

    j = Join(sectors, "ticker")
    make = lambda: [Count(), Avg("price")]

    print("SELECT COUNT(*), AVG(price) FROM main JOIN sectors ON ticker GROUP BY sector;")
    result, stats = run_disk_query(trades, j, make, group_by=j.group_key("sector"))
    print(f"{'sector':<8} {'COUNT(*)':>9} {'AVG(price)':>11}")
    for sector, (count, avg) in result.items():
        print(f"{sector:<8} {count:>9} {avg:>11.2f}")
    print(f"{stats['matched']} trades matched, {stats['unmatched']} had no row in sectors\n")

    print("SELECT COUNT(*), AVG(price) FROM LOCAL JOIN sectors ON ticker WHERE sector = Retail;  (window=10)")
    live = LiveQuery(10, j, make, where=j.column_filter("sector", "=", "Retail"))
    for t in trades:
        live.on_trade(t)
    count, avg = live.result()
    print(f"window: COUNT(*) = {count}, AVG(price) = {avg:.2f}, {live.unmatched} trades had no row")
