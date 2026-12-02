"""
Tests for the join prototype. Run from this folder:

    python3 -m unittest -v test_join.py

The main check, as in the Java AggregatorTest: every join result equals a
brute-force answer computed the obvious slow way.
"""

import math
import random
import unittest

from join import (Avg, Count, Join, LiveQuery, RefTable, Sum, Trade, run_disk_query)

TICKERS = ["AAPL", "MSFT", "GOOG", "NVDA", "AMZN", "TSLA"]
SECTOR = {"AAPL": "Tech", "MSFT": "Tech", "GOOG": "Tech", "NVDA": "Tech", "AMZN": "Retail"}  # no TSLA


def sectors_table():
    t = RefTable("sectors", "ticker", ["ticker", "sector"])
    for line_no, (ticker, sector) in enumerate(SECTOR.items(), start=2):
        t.add_row([ticker, sector], line_no)
    return t.freeze()


def random_trades(n, seed):
    rng = random.Random(seed)
    return [Trade(1_000 * i, rng.choice(TICKERS), round(rng.uniform(50, 500), 2),
                  rng.randint(1, 500), rng.choice(["BUY", "SELL"])) for i in range(n)]


def close(a, b):
    return (math.isnan(a) and math.isnan(b)) or math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-9)


class RefTableTest(unittest.TestCase):

    def test_lookup_is_case_insensitive(self):
        t = sectors_table()
        self.assertEqual(t.lookup("aapl", "sector"), "Tech")
        self.assertEqual(t.lookup("AMZN", "sector"), "Retail")
        self.assertIsNone(t.lookup("TSLA", "sector"))
        self.assertEqual(t.size(), 5)

    def test_duplicate_key_is_rejected_with_line_number(self):
        t = RefTable("s", "ticker", ["ticker", "sector"])
        t.add_row(["AAPL", "Tech"], 2)
        with self.assertRaisesRegex(ValueError, "line 3.*appears twice"):
            t.add_row(["aapl", "Other"], 3)          # same key, different case

    def test_wrong_number_of_values(self):
        t = RefTable("s", "ticker", ["ticker", "sector"])
        with self.assertRaisesRegex(ValueError, "line 4: expected 2 values, got 3"):
            t.add_row(["AAPL", "Tech", "extra"], 4)

    def test_empty_key(self):
        t = RefTable("s", "ticker", ["ticker", "sector"])
        with self.assertRaisesRegex(ValueError, "empty"):
            t.add_row(["  ", "Tech"], 2)

    def test_bad_columns(self):
        with self.assertRaisesRegex(ValueError, "only be joined on ticker or side"):
            RefTable("s", "sector", ["ticker", "sector"])
        with self.assertRaisesRegex(ValueError, "not one of the columns"):
            RefTable("s", "ticker", ["symbol", "sector"])
        with self.assertRaisesRegex(ValueError, "clashes with a trade field"):
            RefTable("s", "ticker", ["ticker", "price"])
        with self.assertRaisesRegex(ValueError, "lower-case letters"):
            RefTable("s", "ticker", ["ticker", "market cap"])
        with self.assertRaisesRegex(ValueError, "duplicate column"):
            RefTable("s", "ticker", ["ticker", "sector", "Sector"])

    def test_frozen_table_cannot_change(self):
        t = sectors_table()
        with self.assertRaisesRegex(ValueError, "already loaded"):
            t.add_row(["JPM", "Finance"], 9)


class JoinTest(unittest.TestCase):

    def setUp(self):
        self.join = Join(sectors_table(), "ticker")

    def test_inner_join_drops_trades_without_a_row(self):
        self.assertTrue(self.join.matches(Trade(0, "AAPL", 1, 1, "BUY")))
        self.assertFalse(self.join.matches(Trade(0, "TSLA", 1, 1, "BUY")))

    def test_joined_column_and_filter(self):
        aapl, amzn, tsla = (Trade(0, s, 1, 1, "BUY") for s in ("AAPL", "AMZN", "TSLA"))
        self.assertEqual(self.join.column(amzn, "sector"), "Retail")
        tech = self.join.column_filter("sector", "=", "tech")     # value is case-insensitive
        not_tech = self.join.column_filter("sector", "!=", "Tech")
        self.assertEqual((tech(aapl), tech(amzn), tech(tsla)), (True, False, False))
        self.assertEqual((not_tech(aapl), not_tech(amzn)), (False, True))

    def test_bad_join_input(self):
        with self.assertRaisesRegex(ValueError, "keyed on ticker"):
            Join(sectors_table(), "side")
        with self.assertRaisesRegex(ValueError, "no column 'region'"):
            self.join.column_filter("region", "=", "US")
        with self.assertRaisesRegex(ValueError, "only support = and !="):
            self.join.column_filter("sector", ">", "M")

    def test_join_on_side(self):
        t = RefTable("sides", "side", ["side", "direction"])
        t.add_row(["BUY", "long"], 2)
        t.add_row(["sell", "short"], 3)
        j = Join(t.freeze(), "side")
        self.assertEqual(j.column(Trade(0, "AAPL", 1, 1, "SELL"), "direction"), "short")


class DiskQueryTest(unittest.TestCase):
    """SELECT ... FROM main JOIN sectors ON ticker ..., compared with brute force."""

    def setUp(self):
        self.trades = random_trades(5000, seed=1)
        self.join = Join(sectors_table(), "ticker")

    def test_group_by_joined_column_matches_brute_force(self):
        result, stats = run_disk_query(self.trades, self.join, lambda: [Count(), Avg("price"), Sum("qty")],
                                       group_by=self.join.group_key("sector"))
        expected = {}
        for t in self.trades:
            if t.ticker in SECTOR:
                expected.setdefault(SECTOR[t.ticker], []).append(t)
        self.assertEqual(set(result), set(expected))
        for sector, ts in expected.items():
            count, avg, qty = result[sector]
            self.assertEqual(count, len(ts))
            self.assertTrue(close(avg, sum(t.price for t in ts) / len(ts)))
            self.assertTrue(close(qty, sum(t.qty for t in ts)))

        tsla = sum(1 for t in self.trades if t.ticker == "TSLA")
        self.assertEqual(stats["unmatched"], tsla)
        self.assertEqual(stats["matched"] + stats["unmatched"], stats["scanned"])

    def test_where_on_joined_column_and_trade_field(self):
        retail = self.join.column_filter("sector", "=", "Retail")
        where = lambda t: retail(t) and t.price > 200          # sector = Retail AND price > 200
        result, _ = run_disk_query(self.trades, self.join, lambda: [Count()], where=where)
        expected = sum(1 for t in self.trades if SECTOR.get(t.ticker) == "Retail" and t.price > 200)
        self.assertEqual(result, [expected])

    def test_no_matching_rows(self):
        empty = Join(RefTable("e", "ticker", ["ticker", "sector"]).freeze(), "ticker")
        result, stats = run_disk_query(self.trades, empty, lambda: [Count(), Avg("price")])
        self.assertEqual(result[0], 0)
        self.assertTrue(math.isnan(result[1]))
        self.assertEqual(stats["unmatched"], len(self.trades))


class LiveQueryTest(unittest.TestCase):
    """SELECT ... FROM LOCAL JOIN sectors ON ticker: after every trade, equal to brute force."""

    def test_window_stays_in_sync_after_every_trade(self):
        join = Join(sectors_table(), "ticker")
        size = 7
        live = LiveQuery(size, join, lambda: [Count(), Avg("price")], group_by=join.group_key("sector"))
        admitted = []                                   # what should be in the window: last `size` joined trades
        for t in random_trades(2000, seed=2):
            live.on_trade(t)
            if t.ticker in SECTOR:
                admitted.append(t)
            window = admitted[-size:]
            expected = {}
            for w in window:
                expected.setdefault(SECTOR[w.ticker], []).append(w)
            got = live.result()
            self.assertEqual(set(got), set(expected))   # groups appear and disappear correctly
            for sector, ws in expected.items():
                self.assertEqual(got[sector][0], len(ws))
                self.assertTrue(close(got[sector][1], sum(w.price for w in ws) / len(ws)))

    def test_where_on_joined_column_in_live_window(self):
        join = Join(sectors_table(), "ticker")
        live = LiveQuery(5, join, lambda: [Count()], where=join.column_filter("sector", "=", "Retail"))
        trades = random_trades(500, seed=3)
        for t in trades:
            live.on_trade(t)
        retail = [t for t in trades if SECTOR.get(t.ticker) == "Retail"]
        self.assertEqual(live.result(), [min(5, len(retail))])
        self.assertEqual(live.unmatched, sum(1 for t in trades if t.ticker == "TSLA"))


if __name__ == "__main__":
    unittest.main()
