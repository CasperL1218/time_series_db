package com.tsdb;

import com.tsdb.data.DataPoint;
import com.tsdb.data.FinancialDataGenerator;
import com.tsdb.filter.Filter;
import com.tsdb.join.Join;
import com.tsdb.join.RefTable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Function;

/**
 * Tests for the join engine: RefTable (the hash table built from a CSV) and
 * Join (the inner-join test, joined-column filters and group keys).
 *
 * The core property: grouping and filtering trades through a Join gives
 * the same answer as working it out by hand from a plain map.
 *
 * Run with:  java -cp out com.tsdb.JoinTest
 */
public class JoinTest {

    private static int failures = 0;
    private static int passed = 0;

    // TSLA is left out on purpose, so some trades have no row.
    private static final Map<String, String> SECTOR = Map.of(
            "AAPL", "Tech", "MSFT", "Tech", "GOOG", "Tech", "NVDA", "Tech", "AMZN", "Retail");

    public static void main(String[] args) {
        testLookup();
        testBuilderRejectsBadInput();
        testInnerJoin();
        testColumnFilter();
        testJoinOnSide();
        testBadJoinInput();
        testGroupByMatchesBruteForce();

        System.out.println();
        if (failures == 0) {
            System.out.println("ALL " + passed + " JOIN TESTS PASSED");
        } else {
            System.out.println(failures + " JOIN TEST(S) FAILED (" + passed + " passed)");
            System.exit(1);
        }
    }

    static RefTable sectors() {
        RefTable.Builder b = RefTable.builder("sectors", "ticker", List.of("ticker", "sector"));
        int line = 2;
        for (Map.Entry<String, String> e : new TreeMap<>(SECTOR).entrySet()) b.addRow(List.of(e.getKey(), e.getValue()), line++);
        return b.build();
    }

    private static DataPoint trade(String ticker, DataPoint.Side side) {
        return new DataPoint(0, ticker, 100.0, 10, side);
    }

    private static void testLookup() {
        RefTable t = sectors();
        check("lookup: AAPL is Tech", t.lookup("AAPL", "sector"), "Tech");
        check("lookup: case-insensitive key", t.lookup("amzn", "sector"), "Retail");
        check("lookup: case-insensitive column", t.lookup("AMZN", "SECTOR"), "Retail");
        check("lookup: no row is null", t.lookup("TSLA", "sector"), null);
        check("lookup: size", t.size(), 5);
        check("lookup: columns", t.columns(), List.of("ticker", "sector"));
        expectBad("lookup: unknown column", () -> t.lookup("AAPL", "region"), "no column 'region'");

        RefTable trimmed = RefTable.builder("t", "ticker", List.of(" Ticker ", "Sector")).addRow(List.of(" goog ", "  Tech "), 2).build();
        check("lookup: header and values are trimmed, key upper-cased", trimmed.lookup("GOOG", "sector"), "Tech");
    }

    private static void testBuilderRejectsBadInput() {
        List<String> cols = List.of("ticker", "sector");
        expectBad("builder: duplicate key (different case)", () -> RefTable.builder("t", "ticker", cols)
                .addRow(List.of("AAPL", "Tech"), 2).addRow(List.of("aapl", "Other"), 3), "Line 3: ticker AAPL appears twice");
        expectBad("builder: too many values", () -> RefTable.builder("t", "ticker", cols)
                .addRow(List.of("AAPL", "Tech", "x"), 4), "Line 4: expected 2 values");
        expectBad("builder: empty key", () -> RefTable.builder("t", "ticker", cols)
                .addRow(List.of(" ", "Tech"), 5), "Line 5: the ticker is empty");
        expectBad("builder: key must be ticker or side", () -> RefTable.builder("t", "sector", cols), "only be joined on ticker or side");
        expectBad("builder: key must be a column", () -> RefTable.builder("t", "ticker", List.of("symbol", "sector")), "isn't one of the columns");
        expectBad("builder: column clashes with a trade field", () -> RefTable.builder("t", "ticker", List.of("ticker", "price")), "same name as a trade field");
        expectBad("builder: bad column name", () -> RefTable.builder("t", "ticker", List.of("ticker", "market cap")), "isn't a valid name");
        expectBad("builder: repeated column", () -> RefTable.builder("t", "ticker", List.of("ticker", "sector", "SECTOR")), "appears twice");
        RefTable.Builder b = RefTable.builder("t", "ticker", cols);
        b.build();
        expectThrows("builder: can't add after build", IllegalStateException.class, () -> b.addRow(List.of("AAPL", "Tech"), 2));
    }

    private static void testInnerJoin() {
        Join j = new Join(sectors(), "ticker");
        check("inner join: AAPL has a row", j.matches(trade("AAPL", DataPoint.Side.BUY)), true);
        check("inner join: TSLA has no row", j.matches(trade("TSLA", DataPoint.Side.BUY)), false);
        check("column: AMZN's sector", j.column(trade("AMZN", DataPoint.Side.SELL), "sector"), "Retail");
        check("column: no row is null", j.column(trade("TSLA", DataPoint.Side.SELL), "sector"), null);
        check("describe", j.describe(), "JOIN sectors ON ticker");
    }

    private static void testColumnFilter() {
        Join j = new Join(sectors(), "ticker");
        Filter tech = j.columnFilter("sector", "=", "tech");
        Filter notTech = j.columnFilter("SECTOR", "!=", "Tech");
        DataPoint aapl = trade("AAPL", DataPoint.Side.BUY), amzn = trade("AMZN", DataPoint.Side.BUY), tsla = trade("TSLA", DataPoint.Side.BUY);
        check("filter: sector=tech matches AAPL (case-insensitive)", tech.test(aapl), true);
        check("filter: sector=tech rejects AMZN", tech.test(amzn), false);
        check("filter: a trade with no row never equals", tech.test(tsla), false);
        check("filter: sector!=Tech matches AMZN", notTech.test(amzn), true);
        check("filter: sector!=Tech rejects AAPL", notTech.test(aapl), false);
        check("filter: describe", tech.describe(), "sector=tech");
    }

    private static void testJoinOnSide() {
        RefTable sides = RefTable.builder("sides", "side", List.of("side", "direction"))
                .addRow(List.of("BUY", "long"), 2).addRow(List.of("sell", "short"), 3).build();
        Join j = new Join(sides, "side");
        check("on side: SELL is short", j.column(trade("AAPL", DataPoint.Side.SELL), "direction"), "short");
        check("on side: every trade matches", j.matches(trade("TSLA", DataPoint.Side.BUY)), true);
    }

    private static void testBadJoinInput() {
        Join j = new Join(sectors(), "ticker");
        expectBad("join: ON must be the key", () -> new Join(sectors(), "side"), "keyed on ticker");
        expectBad("join: unknown filter column", () -> j.columnFilter("region", "=", "US"), "no column 'region'");
        expectBad("join: only = and !=", () -> j.columnFilter("sector", ">", "M"), "only allows = and !=");
        expectBad("join: filter needs a value", () -> j.columnFilter("sector", "=", " "), "needs a value");
        expectBad("join: unknown group column", () -> j.keyFunction("region"), "no column 'region'");
    }

    /** SELECT COUNT(*), AVG(price) FROM ... JOIN sectors ON ticker [WHERE sector = Tech] GROUP BY sector. */
    private static void testGroupByMatchesBruteForce() {
        FinancialDataGenerator gen = new FinancialDataGenerator(0, 1, 10, new Random(1));
        List<DataPoint> trades = new ArrayList<>();
        for (int i = 0; i < 5000; i++) trades.add(gen.next());

        Join j = new Join(sectors(), "ticker");
        Function<DataPoint, String> bySector = j.keyFunction("sector");
        Filter techOnly = j.columnFilter("sector", "=", "Tech");

        Map<String, double[]> viaJoin = new TreeMap<>(), byHand = new TreeMap<>(); // sector -> {count, sum of prices}
        long unmatched = 0, techViaJoin = 0, techByHand = 0;
        for (DataPoint p : trades) {
            if (!j.matches(p)) {
                unmatched++;
                continue;
            }
            double[] g = viaJoin.computeIfAbsent(bySector.apply(p), k -> new double[2]);
            g[0]++;
            g[1] += p.getPrice();
            if (techOnly.test(p)) techViaJoin++;
        }
        long tsla = 0;
        for (DataPoint p : trades) {
            String sector = SECTOR.get(p.getSymbol());
            if (sector == null) {
                tsla++;
                continue;
            }
            double[] g = byHand.computeIfAbsent(sector, k -> new double[2]);
            g[0]++;
            g[1] += p.getPrice();
            if (sector.equals("Tech")) techByHand++;
        }

        check("brute force: same groups", viaJoin.keySet(), byHand.keySet());
        for (String s : byHand.keySet()) {
            check("brute force: COUNT for " + s, viaJoin.get(s)[0], byHand.get(s)[0]);
            check("brute force: AVG(price) for " + s, Math.abs(viaJoin.get(s)[1] / viaJoin.get(s)[0] - byHand.get(s)[1] / byHand.get(s)[0]) < 1e-9, true);
        }
        check("brute force: unmatched trades are exactly the TSLA ones", unmatched, tsla);
        check("brute force: WHERE sector = Tech count", techViaJoin, techByHand);
    }

    // ---- helpers ----

    private static void expectBad(String name, Runnable action, String messagePart) {
        try {
            action.run();
            failures++;
            System.out.println("  FAIL " + name + " -- nothing thrown");
        } catch (IllegalArgumentException e) {
            if (e.getMessage() != null && e.getMessage().contains(messagePart)) {
                passed++;
                System.out.println("  ok   " + name + ": " + e.getMessage());
            } else {
                failures++;
                System.out.println("  FAIL " + name + " -- message \"" + e.getMessage() + "\" lacks \"" + messagePart + "\"");
            }
        }
    }

    private static void expectThrows(String name, Class<? extends Throwable> type, Runnable action) {
        try {
            action.run();
            failures++;
            System.out.println("  FAIL " + name + " -- nothing thrown");
        } catch (Throwable t) {
            if (type.isInstance(t)) {
                passed++;
                System.out.println("  ok   " + name);
            } else {
                failures++;
                System.out.println("  FAIL " + name + " -- got " + t);
            }
        }
    }

    private static void check(String name, Object actual, Object expected) {
        if (Objects.equals(actual, expected)) {
            passed++;
            System.out.println("  ok   " + name);
        } else {
            failures++;
            System.out.println("  FAIL " + name + " -- expected " + expected + ", got " + actual);
        }
    }
}
