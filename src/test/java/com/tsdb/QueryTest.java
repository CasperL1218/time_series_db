package com.tsdb;

import com.tsdb.aggregate.Aggregator;
import com.tsdb.aggregate.CloseAgg;
import com.tsdb.aggregate.GroupByAggregator;
import com.tsdb.aggregate.GroupKey;
import com.tsdb.aggregate.OpenAgg;
import com.tsdb.data.DataPoint;
import com.tsdb.data.FinancialDataGenerator;
import com.tsdb.engine.CountWindow;
import com.tsdb.engine.StreamEngine;
import com.tsdb.engine.TimeWindow;
import com.tsdb.engine.Window;
import com.tsdb.filter.FieldFilter;
import com.tsdb.filter.Filter;
import com.tsdb.shell.DiskQuery;
import com.tsdb.shell.QueryParser;
import com.tsdb.shell.TimeLiterals;
import com.tsdb.storage.DiskStore;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Tests for the query language's FROM / LIMIT / BUCKET additions: the
 * parser, time literals, group keys, the OPEN and CLOSE aggregators, and
 * FROM main queries, which are checked against a brute-force pass over the
 * same trades stored in a temporary DiskStore.
 *
 * Run with:  java -cp out com.tsdb.QueryTest
 */
public class QueryTest {

    private static int failures = 0;
    private static int passed = 0;

    public static void main(String[] args) throws IOException {
        testParserSources();
        testParserClauses();
        testParserBadInput();
        testDurations();
        testTimes();
        testGroupKeys();
        testOpenCloseMatchBruteForce();
        testDiskQueries();
        testEmptyStore();

        System.out.println();
        if (failures == 0) {
            System.out.println("ALL " + passed + " QUERY TESTS PASSED");
        } else {
            System.out.println(failures + " FAILURE(S), " + passed + " passed");
            System.exit(1);
        }
    }

    // ---- parser ----

    private static void testParserSources() {
        check("FROM LOCAL", QueryParser.parseClauses("* FROM local", false).source, QueryParser.Source.LOCAL);

        QueryParser.Clauses c = QueryParser.parseClauses("COUNT(*) FROM main", false);
        check("FROM a database", c.source, QueryParser.Source.DATABASE);
        check("FROM a database: its name, lower case", QueryParser.parseClauses("* FROM Trades", false).database, "trades");
        check("FROM main without a range scans everything", c.range, null);

        c = QueryParser.parseClauses("COUNT(*) from main last 10m", false);
        check("LAST 10m", c.range.toString(), "LAST 10m");
        check("LAST counts back from the newest trade", c.range.resolve(1_000_000)[0], 1_000_000L - 600_000);
        check("LAST ends at the newest trade", c.range.resolve(1_000_000)[1], 1_000_000L);

        c = QueryParser.parseClauses("COUNT(*) FROM main BETWEEN 2026-11-20 AND now", false);
        check("BETWEEN a date starts at its midnight", c.range.resolve(0)[0], midnight(2026, 11, 20));
        check("BETWEEN ... AND now ends now", Math.abs(c.range.resolve(0)[1] - System.currentTimeMillis()) < 5_000, true);

        c = QueryParser.parseClauses("COUNT(*) FROM main BETWEEN '2026-11-20 12:00' AND '2026-11-20 12:05:30'", false);
        long noon = local(2026, 11, 20, 12, 0, 0);
        check("BETWEEN start", c.range.resolve(0)[0], noon);
        check("BETWEEN end", c.range.resolve(0)[1], noon + 330_000);
    }

    private static void testParserClauses() {
        QueryParser.Clauses c = QueryParser.parseClauses(
                "OPEN(price), MAX(price), MIN(price), CLOSE(qty) FROM main LAST 1h WHERE ticker = NVDA GROUP BY BUCKET(1m), ticker LIMIT 20", false);
        check("every clause: aggregates", names(c.select), List.of("OPEN(price)", "MAX(price)", "MIN(price)", "CLOSE(qty)"));
        check("every clause: where", c.where.describe(), "ticker=NVDA");
        check("every clause: group by", c.groupBy.label(), "BUCKET(1m), ticker");
        check("every clause: limit", c.limit, 20);
        check("every clause: range", c.range.toString(), "LAST 1h");

        c = QueryParser.parseClauses("* FROM main WHERE price > 100 LIMIT 5", false);
        check("SELECT * is no aggregates", c.select.isEmpty(), true);
        check("WHERE then LIMIT", c.where.describe() + " " + c.limit, "price>100 5");

        c = QueryParser.parseClauses("LIMIT 7", true);
        check("ALSO LIMIT on its own", c.limit, 7);
        check("ALSO leaves the source alone", c.source, null);
        c = QueryParser.parseClauses("SELECT OPEN(price) GROUP BY side", true);
        check("ALSO SELECT + GROUP BY", names(c.select) + " " + c.groupBy.label(), "[OPEN(price)] side");

        check("GROUP BY side, BUCKET keeps the order", QueryParser.parseClauses("COUNT(*) FROM LOCAL GROUP BY side, bucket( 30s )", false)
                .groupBy.label(), "side, BUCKET(30s)");
        check("parseAggregates with a bucket", names(QueryParser.parseAggregates("COUNT(*) GROUP BY BUCKET(2h)")),
                List.of("COUNT(*) GROUP BY BUCKET(2h)"));
    }

    private static void testParserBadInput() {
        bad("COUNT(*)", false, "no FROM");
        bad("COUNT(*) FROM", false, "FROM with nothing after it");
        bad("COUNT(*) FROM 9lives", false, "not a database name");
        bad("COUNT(*) FROM last", false, "keyword as a database name");
        bad("COUNT(*) FROM LOCAL LAST 5m", false, "range on the live window");
        bad("COUNT(*) FROM main LAST", false, "LAST without a duration");
        bad("COUNT(*) FROM main LAST 5", false, "duration without a unit");
        bad("COUNT(*) FROM main LAST 0s", false, "zero duration");
        bad("COUNT(*) FROM main BETWEEN yesterday AND now", false, "unreadable time");
        bad("COUNT(*) FROM main SINCE 12:00", false, "SINCE (use BETWEEN ... AND now)");
        bad("COUNT(*) FROM main BETWEEN 12:00", false, "BETWEEN with one end");
        bad("COUNT(*) FROM main BETWEEN 12:00 AND 11:00", false, "BETWEEN backwards");
        bad("COUNT(*) FROM main BETWEEN 25:00 AND 26:00", false, "impossible hour");
        bad("COUNT(*) FROM main UNTIL 12:00", false, "unknown range keyword");
        bad("COUNT(*) WHERE price > 1 FROM main", false, "FROM after WHERE");
        bad("COUNT(*) FROM main LIMIT 0", false, "LIMIT 0");
        bad("COUNT(*) FROM main LIMIT ten", false, "LIMIT not a number");
        bad("* LIMIT 5 FROM main", false, "LIMIT not last");
        bad("COUNT(*) FROM LOCAL GROUP BY BUCKET(1m), BUCKET(1h)", false, "two buckets");
        bad("COUNT(*) FROM LOCAL GROUP BY ticker, ticker", false, "the same field twice");
        bad("COUNT(*) FROM LOCAL GROUP BY BUCKET()", false, "bucket without a width");
        bad("COUNT(*) FROM LOCAL GROUP BY BUCKET(1m) ticker", false, "missing comma in GROUP BY");
        bad("COUNT(*) FROM LOCAL GROUP BY price", false, "numeric GROUP BY");
        bad("OPEN(ticker) FROM LOCAL", false, "OPEN on a text field");
        bad("OPEN FROM LOCAL", false, "aggregate without parentheses");
        bad("FROM main", true, "ALSO FROM");
        bad("", true, "ALSO with nothing");
    }

    // ---- time literals ----

    private static void testDurations() {
        check("500ms", TimeLiterals.parseDuration("500ms"), 500L);
        check("30s", TimeLiterals.parseDuration("30s"), 30_000L);
        check("10 m", TimeLiterals.parseDuration("10 m"), 600_000L);
        check("2H", TimeLiterals.parseDuration("2H"), 7_200_000L);
        check("1d", TimeLiterals.parseDuration("1d"), 86_400_000L);
        check("format 90s", TimeLiterals.formatDuration(90_000), "90s");
        check("format 1h", TimeLiterals.formatDuration(3_600_000), "1h");
        check("format 1500ms", TimeLiterals.formatDuration(1500), "1500ms");
    }

    private static void testTimes() {
        check("date", TimeLiterals.parseTime("2026-11-20"), midnight(2026, 11, 20));
        check("date and time, quoted", TimeLiterals.parseTime("'2026-11-20 09:05'"), local(2026, 11, 20, 9, 5, 0));
        check("date T time with seconds", TimeLiterals.parseTime("2026-11-20T09:05:07"), local(2026, 11, 20, 9, 5, 7));
        check("milliseconds", TimeLiterals.parseTime("\"2026-11-20 09:05:07.250\""), local(2026, 11, 20, 9, 5, 7) + 250);
        LocalDate today = LocalDate.now();
        check("time means today", TimeLiterals.parseTime("9:05"),
                local(today.getYear(), today.getMonthValue(), today.getDayOfMonth(), 9, 5, 0));
        long now = TimeLiterals.parseTime("NOW");
        check("now", Math.abs(now - System.currentTimeMillis()) < 5_000, true);
    }

    // ---- group keys ----

    private static void testGroupKeys() {
        long t = local(2026, 11, 20, 12, 34, 56) + 789;
        check("minute bucket starts on the minute", GroupKey.bucketStart(t, 60_000), local(2026, 11, 20, 12, 34, 0));
        check("hour bucket starts on the hour", GroupKey.bucketStart(t, 3_600_000), local(2026, 11, 20, 12, 0, 0));
        check("day bucket starts at local midnight", GroupKey.bucketStart(t, 86_400_000), midnight(2026, 11, 20));
        check("15s bucket", GroupKey.bucketStart(t, 15_000), local(2026, 11, 20, 12, 34, 45));
        check("a bucket's start is in its own bucket", GroupKey.bucketStart(local(2026, 11, 20, 12, 34, 0), 60_000),
                local(2026, 11, 20, 12, 34, 0));

        DataPoint p = new DataPoint(t, "AAPL", 10, 1, DataPoint.Side.SELL);
        GroupKey k = new GroupKey.Builder().bucket(60_000).field(FieldFilter.Field.SYMBOL).build();
        check("compound key", k.keyOf(p), "2026-11-20 12:34:00 AAPL");
        check("compound label", k.label(), "BUCKET(1m), ticker");
        check("side key", GroupKey.of(FieldFilter.Field.SIDE).keyOf(p), "SELL");
        check("keys sort in time order", GroupKey.formatBucket(local(2026, 11, 20, 9, 0, 0))
                .compareTo(GroupKey.formatBucket(local(2026, 11, 20, 10, 0, 0))) < 0, true);
    }

    // ---- OPEN / CLOSE ----

    /** Through sliding windows, OPEN is always the oldest point's value and CLOSE the newest's. */
    private static void testOpenCloseMatchBruteForce() {
        Random rnd = new Random(7);
        for (int round = 0; round < 2; round++) {
            Window w = round == 0 ? new CountWindow(7) : new TimeWindow(2_000);
            StreamEngine e = new StreamEngine(w, Filter.ACCEPT_ALL,
                    List.of(new OpenAgg(FieldFilter.Field.PRICE), new CloseAgg(FieldFilter.Field.QUANTITY),
                            new GroupByAggregator(FieldFilter.Field.SYMBOL, () -> new OpenAgg(FieldFilter.Field.PRICE))));
            FinancialDataGenerator g = new FinancialDataGenerator(0, 1, 800, rnd);
            boolean ok = true;
            for (int i = 0; i < 3000; i++) {
                e.processUpdate(g.next());
                List<DataPoint> c = w.contents();
                ok &= e.getAggregators().get(0).result() == c.get(0).getPrice();
                ok &= e.getAggregators().get(1).result() == c.get(c.size() - 1).getQuantity();
                SortedMap<String, Double> firstPrice = new TreeMap<>();
                for (DataPoint p : c) firstPrice.putIfAbsent(p.getSymbol(), p.getPrice());
                ok &= ((GroupByAggregator) e.getAggregators().get(2)).results().equals(firstPrice);
            }
            check("OPEN/CLOSE match brute force over a " + w.describe(), ok, true);
        }
        CloseAgg close = new CloseAgg(FieldFilter.Field.PRICE);
        DataPoint p = new DataPoint(1, "AAPL", 5, 1, DataPoint.Side.BUY);
        close.onInsert(p);
        close.onEvict(p);
        check("CLOSE of an empty window is NaN", Double.isNaN(close.result()), true);
        check("OPEN of an empty window is NaN", Double.isNaN(new OpenAgg(FieldFilter.Field.PRICE).result()), true);
    }

    // ---- FROM main ----

    private static void testDiskQueries() throws IOException {
        Path dir = Files.createTempDirectory("tsdb-querytest");
        try {
            List<DataPoint> all = new ArrayList<>();
            // Small segments so scans and time searches cross segment boundaries.
            try (DiskStore store = DiskStore.open(dir, DiskStore.Options.defaults().withSegmentCapacity(1000))) {
                FinancialDataGenerator g = new FinancialDataGenerator(local(2026, 11, 20, 9, 0, 0), 50, 1500, new Random(42));
                for (int i = 0; i < 5000; i++) {
                    DataPoint p = g.next();
                    store.append(p);
                    all.add(p);
                }
                long first = all.get(0).getTimestampMillis();
                long last = all.get(all.size() - 1).getTimestampMillis();

                // Aggregates over the whole log.
                DiskQuery.Result r = run(store, "COUNT(*), AVG(price), MIN(price), MAX(qty), SUM(qty) FROM main");
                check("disk: scans every record", r.scanned, 5000L);
                check("disk: COUNT", r.aggregators.get(0).result(), 5000.0);
                check("disk: AVERAGE", close(r.aggregators.get(1).result(),
                        all.stream().mapToDouble(DataPoint::getPrice).average().orElseThrow()), true);
                check("disk: MIN", r.aggregators.get(2).result(),
                        all.stream().mapToDouble(DataPoint::getPrice).min().orElseThrow());
                check("disk: MAX qty", r.aggregators.get(3).result(),
                        (double) all.stream().mapToInt(DataPoint::getQuantity).max().orElseThrow());
                check("disk: SUM qty", r.aggregators.get(4).result(),
                        (double) all.stream().mapToLong(DataPoint::getQuantity).sum());

                // WHERE.
                Predicate<DataPoint> aaplBuy = p -> p.getSymbol().equals("AAPL") && p.getSide() == DataPoint.Side.BUY;
                r = run(store, "COUNT(*) FROM main WHERE ticker = AAPL AND side = BUY");
                check("disk: WHERE", r.aggregators.get(0).result(), (double) all.stream().filter(aaplBuy).count());

                // Time ranges, against brute force over the same span.
                long from = first + (last - first) / 3;
                long to = first + 2 * (last - first) / 3;
                String between = "BETWEEN '" + text(from) + "' AND '" + text(to) + "'";
                long fromS = from / 1000 * 1000, toS = to / 1000 * 1000; // text() drops the milliseconds
                r = run(store, "COUNT(*) FROM main " + between);
                long expected = all.stream().filter(p -> p.getTimestampMillis() >= fromS && p.getTimestampMillis() <= toS).count();
                check("disk: BETWEEN counts the range, inclusive", r.aggregators.get(0).result(), (double) expected);
                check("disk: BETWEEN scans only the range", r.scanned, expected);

                r = run(store, "COUNT(*) FROM main LAST 10m");
                expected = all.stream().filter(p -> p.getTimestampMillis() >= last - 600_000).count();
                check("disk: LAST 10m from the newest trade", r.aggregators.get(0).result(), (double) expected);

                r = run(store, "COUNT(*) FROM main BETWEEN '" + text(to) + "' AND now");
                expected = all.stream().filter(p -> p.getTimestampMillis() >= toS).count();
                check("disk: BETWEEN ... AND now", r.aggregators.get(0).result(), (double) expected);

                // GROUP BY symbol.
                r = run(store, "COUNT(*), AVG(price) FROM main GROUP BY ticker");
                SortedMap<String, Double> counts = new TreeMap<>();
                for (DataPoint p : all) counts.merge(p.getSymbol(), 1.0, Double::sum);
                check("disk: GROUP BY ticker", ((GroupByAggregator) r.aggregators.get(0)).results(), counts);

                // OHLC per minute bucket for one ticker.
                r = run(store, "OPEN(price), MAX(price), MIN(price), CLOSE(price), COUNT(*) FROM main WHERE ticker = NVDA GROUP BY BUCKET(1m)");
                Map<String, double[]> bars = new TreeMap<>(); // open, high, low, close, count
                for (DataPoint p : all) {
                    if (!p.getSymbol().equals("NVDA")) continue;
                    String key = GroupKey.formatBucket(GroupKey.bucketStart(p.getTimestampMillis(), 60_000));
                    double v = p.getPrice();
                    double[] b = bars.computeIfAbsent(key, k -> new double[] {v, v, v, v, 0});
                    b[1] = Math.max(b[1], v);
                    b[2] = Math.min(b[2], v);
                    b[3] = v;
                    b[4]++;
                }
                boolean ohlc = true;
                for (int i = 0; i < 5; i++) {
                    SortedMap<String, Double> got = ((GroupByAggregator) r.aggregators.get(i)).results();
                    ohlc &= got.keySet().equals(bars.keySet());
                    for (Map.Entry<String, double[]> e : bars.entrySet()) ohlc &= got.get(e.getKey()) == e.getValue()[i];
                }
                check("disk: OHLC per minute matches brute force (" + bars.size() + " bars)", ohlc, true);

                // SELECT * and LIMIT.
                r = run(store, "* FROM main WHERE ticker = TSLA LIMIT 3");
                List<DataPoint> tsla = all.stream().filter(p -> p.getSymbol().equals("TSLA")).toList();
                check("disk: SELECT * returns the first matches", rows(r), strings(tsla.subList(0, 3)));
                check("disk: SELECT * says there are more", r.truncated, true);
                check("disk: SELECT * stops scanning at the limit", r.scanned < 5000, true);
                check("disk: rows carry their sequence numbers", r.rows.get(0).seq(), (long) all.indexOf(tsla.get(0)));

                r = run(store, "* FROM main LAST 3s");
                List<DataPoint> lastFew = all.stream().filter(p -> p.getTimestampMillis() >= last - 3000).toList();
                check("disk: SELECT * under the limit is complete", rows(r), strings(lastFew));
                check("disk: ... and not truncated", r.truncated, false);

                r = run(store, "* FROM main");
                check("disk: default LIMIT", r.rows.size(), DiskQuery.DEFAULT_LIMIT);

                // ALSO on a disk query.
                DiskQuery q = DiskQuery.of(QueryParser.parseClauses("COUNT(*) FROM main WHERE ticker = AAPL", false));
                q = q.also(QueryParser.parseClauses("SELECT MAX(price) WHERE side = BUY LIMIT 9", true));
                check("disk: ALSO describes the merged query", q.describe(),
                        "SELECT COUNT(*), MAX(price) FROM main WHERE ticker=AAPL AND side=BUY LIMIT 9");
                r = q.run(store);
                check("disk: ALSO narrows the scan", r.aggregators.get(0).result(), (double) all.stream().filter(aaplBuy).count());
                check("disk: ALSO adds aggregates", r.aggregators.get(1).result(),
                        all.stream().filter(aaplBuy).mapToDouble(DataPoint::getPrice).max().orElseThrow());

                // A query sees only records that existed when it started; later appends show up next time.
                store.append(new DataPoint(last + 1, "AAPL", 1, 1, DataPoint.Side.BUY));
                check("disk: a new run sees new appends", run(store, "COUNT(*) FROM main").aggregators.get(0).result(), 5001.0);

                try {
                    DiskQuery.of(QueryParser.parseClauses("* FROM main GROUP BY symbol", false));
                    check("disk: GROUP BY without aggregates is rejected", false, true);
                } catch (IllegalArgumentException e) {
                    check("disk: GROUP BY without aggregates is rejected", true, true);
                }
            }
        } finally {
            deleteTree(dir);
        }
    }

    private static void testEmptyStore() throws IOException {
        Path dir = Files.createTempDirectory("tsdb-querytest-empty");
        try (DiskStore store = DiskStore.open(dir, DiskStore.Options.defaults())) {
            DiskQuery.Result r = run(store, "COUNT(*) FROM main LAST 1h");
            check("empty store: flagged", r.storeEmpty, true);
            check("empty store: COUNT is 0", r.aggregators.get(0).result(), 0.0);
        } finally {
            deleteTree(dir);
        }
    }

    // ---- helpers ----

    private static DiskQuery.Result run(DiskStore store, String afterSelect) {
        QueryParser.Clauses c = QueryParser.parseClauses(afterSelect, false);
        check("parses as a database query: " + afterSelect, c.source, QueryParser.Source.DATABASE);
        return DiskQuery.of(c).run(store);
    }

    /** DataPoint has no equals(), and a stored trade comes back as a new object, so compare them as text. */
    private static List<String> rows(DiskQuery.Result r) {
        List<String> out = new ArrayList<>();
        for (DiskQuery.Row row : r.rows) out.add(row.point().toString());
        return out;
    }

    private static List<String> strings(List<DataPoint> points) {
        List<String> out = new ArrayList<>();
        for (DataPoint p : points) out.add(p.toString());
        return out;
    }

    private static List<String> names(List<Supplier<Aggregator>> aggs) {
        List<String> out = new ArrayList<>();
        for (Supplier<Aggregator> s : aggs) out.add(s.get().describe());
        return out;
    }

    private static long midnight(int y, int m, int d) {
        return LocalDate.of(y, m, d).atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }

    private static long local(int y, int mo, int d, int h, int mi, int s) {
        return LocalDateTime.of(y, mo, d, h, mi, s).atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }

    /** "yyyy-MM-dd HH:mm:ss", in the local zone, as a time literal. */
    private static String text(long epochMillis) {
        return GroupKey.formatBucket(epochMillis / 1000 * 1000);
    }

    private static boolean close(double a, double b) {
        return Math.abs(a - b) < 1e-9 * Math.max(1, Math.abs(b));
    }

    private static void bad(String text, boolean also, String why) {
        try {
            QueryParser.parseClauses(text, also);
            failures++;
            System.out.println("  FAIL bad input accepted (" + why + "): \"" + text + "\"");
        } catch (IllegalArgumentException e) {
            passed++;
            System.out.println("  ok   rejects " + why + ": " + e.getMessage());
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

    private static void deleteTree(Path dir) throws IOException {
        if (!Files.exists(dir)) return;
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(p);
        }
    }
}
