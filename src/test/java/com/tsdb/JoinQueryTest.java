package com.tsdb;

import com.tsdb.csv.RefTableLoader;
import com.tsdb.csv.TradeCsvLoader;
import com.tsdb.data.DataPoint;
import com.tsdb.join.RefTable;
import com.tsdb.shell.Catalog;
import com.tsdb.shell.Databases;
import com.tsdb.shell.DiskQuery;
import com.tsdb.shell.QueryParser;
import com.tsdb.shell.Shell;
import com.tsdb.shell.Tables;
import com.tsdb.storage.DiskStore;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Tests for joins in the query language: the table registry, the JOIN
 * clause and joined columns in WHERE / GROUP BY, database queries with a
 * join checked against by-hand counts over the sample files, and the shell
 * commands (LOAD TABLE, SHOW TABLES, DROP TABLE, LOAD CSV) end to end.
 *
 * samples/trades.csv holds 60 trades: AAPL 8, MSFT 2, GOOG 10, NVDA 17
 * (Tech, 37 in all), AMZN 17 (Retail) and TSLA 6, which samples/sectors.csv
 * leaves out on purpose.
 *
 * Run from the repository's top folder with:  java -cp out com.tsdb.JoinQueryTest
 */
public class JoinQueryTest {

    private static final Path SECTORS = Path.of("samples/sectors.csv");
    private static final Path TRADES = Path.of("samples/trades.csv");

    private static int failures = 0;
    private static int passed = 0;

    public static void main(String[] args) throws IOException {
        testTables();
        testParserJoinClause();
        testParserJoinedColumns();
        testParserBadInput();
        Path dir = Files.createTempDirectory("tsdb-join-query-test");
        try {
            testQueriesOnSamples(dir.resolve("queries"));
            testStoredTickers(dir.resolve("tickers"));
            testShellSession(dir.resolve("shell"));
            testShellErrorsChangeNothing(dir.resolve("errors"));
        } finally {
            deleteTree(dir);
        }

        System.out.println();
        if (failures == 0) {
            System.out.println("ALL " + passed + " JOIN QUERY TESTS PASSED");
        } else {
            System.out.println(failures + " JOIN QUERY TEST(S) FAILED (" + passed + " passed)");
            System.exit(1);
        }
    }

    // ---- Tables ----

    private static void testTables() throws IOException {
        Tables tables = new Tables();
        check("no tables at first", tables.all().isEmpty(), true);
        RefTable sectors = RefTableLoader.load("sectors", SECTORS);
        tables.add(sectors);
        check("get by name", tables.get("sectors") == sectors, true);
        check("names ignore case", tables.get(" SECTORS ") == sectors, true);
        check("contains", tables.contains("Sectors"), true);
        expectBad("a name already taken", () -> tables.add(sectors), "DROP TABLE sectors");
        expectBad("an unknown table", () -> tables.get("nope"), "No table named 'nope'");
        expectBad("a keyword as a table name", () -> tables.get("join"), "keyword");
        expectBad("an invalid table name", () -> tables.get("9x"), "isn't a table name");
        check("drop returns the table", tables.drop("SECTORS") == sectors, true);
        check("dropped tables are gone", tables.contains("sectors"), false);
        expectBad("dropping an unknown table", () -> tables.drop("sectors"), "No table named");
        for (String word : List.of("join", "on", "table")) {
            expectBad("'" + word + "' as a database name", () -> Databases.checkName(word), "keyword");
        }
    }

    // ---- parser ----

    /** A catalog with the sample sectors table, and JPM stored in the database "history". */
    private static Catalog sampleCatalog() throws IOException {
        Tables tables = new Tables();
        tables.add(RefTableLoader.load("sectors", SECTORS));
        return new Catalog() {
            @Override
            public RefTable table(String name) {
                return tables.get(name);
            }

            @Override
            public boolean hasTicker(String database, String ticker) {
                return database.equals("history") && ticker.equals("JPM");
            }
        };
    }

    private static QueryParser.Clauses select(String text) throws IOException {
        return QueryParser.parseClauses(text, false, sampleCatalog(), null);
    }

    private static void testParserJoinClause() throws IOException {
        QueryParser.Clauses c = select("COUNT(*) FROM history JOIN sectors ON ticker");
        check("JOIN: database", c.database, "history");
        check("JOIN: table and key", c.join.describe(), "JOIN sectors ON ticker");
        check("JOIN: no range", c.range, null);

        c = select("COUNT(*) FROM main LAST 10m join Sectors on TICKER");
        check("LAST before JOIN", c.range.toString(), "LAST 10m");
        check("JOIN keywords and names in any case", c.join.describe(), "JOIN sectors ON ticker");

        c = select("COUNT(*) FROM main BETWEEN 12:00 AND 12:05 JOIN sectors ON ticker WHERE price > 5 LIMIT 3");
        check("BETWEEN's AND doesn't confuse JOIN", c.range.toString(), "BETWEEN 12:00 AND 12:05");
        check("BETWEEN ... JOIN ... WHERE ... LIMIT", c.join.describe() + " " + c.where.describe() + " " + c.limit,
                "JOIN sectors ON ticker price>5 3");

        check("no JOIN, no join", select("COUNT(*) FROM main").join, null);
        check("describe() puts JOIN after the range", DiskQuery.of(select(
                "COUNT(*) FROM main LAST 1h JOIN sectors ON ticker WHERE sector = Tech GROUP BY sector LIMIT 5")).describe(),
                "SELECT COUNT(*) FROM main LAST 1h JOIN sectors ON ticker WHERE sector=Tech GROUP BY sector LIMIT 5");
    }

    private static void testParserJoinedColumns() throws IOException {
        QueryParser.Clauses c = select("COUNT(*) FROM history JOIN sectors ON ticker WHERE sector = Tech AND price > 150");
        check("joined column AND a trade field", c.where.describe(), "sector=Tech AND price>150");
        check("... passes a Tech trade over 150", c.where.test(trade("NVDA", 480)), true);
        check("... rejects a cheap Tech trade", c.where.test(trade("AAPL", 100)), false);
        check("... rejects a Retail trade", c.where.test(trade("AMZN", 480)), false);

        c = select("COUNT(*) FROM history JOIN sectors ON ticker WHERE sector != 'retail' OR ticker = AMZN");
        check("!= and OR, values in any case", c.where.test(trade("GOOG", 1)) && c.where.test(trade("AMZN", 1)), true);

        c = select("COUNT(*) FROM history JOIN sectors ON ticker WHERE ticker = AAPL");
        check("the key column stays the trade's own ticker", c.where.describe(), "ticker=AAPL");

        c = select("COUNT(*) FROM history JOIN sectors ON ticker GROUP BY sector, BUCKET(5m)");
        check("GROUP BY a joined column and a bucket", c.groupBy.label(), "sector, BUCKET(5m)");
        check("... its key", c.groupBy.keyOf(trade("AMZN", 1)).startsWith("Retail "), true);
        c = select("COUNT(*) FROM history JOIN sectors ON ticker GROUP BY Exchange, ticker, side");
        check("GROUP BY joined and trade fields", c.groupBy.keyOf(trade("AAPL", 1)), "NASDAQ AAPL BUY");

        DiskQuery last = DiskQuery.of(select("COUNT(*) FROM history JOIN sectors ON ticker"));
        c = QueryParser.parseClauses("WHERE sector != Retail GROUP BY sector", true, sampleCatalog(), last);
        check("ALSO sees the query's join", c.where.describe() + " / " + c.groupBy.label(), "sector!=Retail / sector");
        check("ALSO keeps the join", last.also(c).describe(),
                "SELECT COUNT(*) FROM history JOIN sectors ON ticker WHERE sector!=Retail GROUP BY sector");

        check("a ticker stored in the database is accepted",
                select("COUNT(*) FROM history WHERE ticker = jpm").where.describe(), "ticker=JPM");
        check("... in ALSO too", QueryParser.parseClauses("WHERE ticker = JPM", true, sampleCatalog(), last).where.describe(),
                "ticker=JPM");
    }

    private static void testParserBadInput() {
        bad("COUNT(*) FROM history JOIN nope ON ticker", "No table named 'nope'");
        bad("COUNT(*) FROM history JOIN sectors ON side", "keyed on ticker");
        bad("COUNT(*) FROM history JOIN sectors ON price", "keyed on ticker");
        bad("COUNT(*) FROM history JOIN sectors", "JOIN <table> ON");
        bad("COUNT(*) FROM history JOIN sectors ON", "JOIN <table> ON");
        bad("COUNT(*) FROM history JOIN ON ticker", "JOIN <table> ON");
        bad("COUNT(*) FROM history JOIN sectors USING ticker", "JOIN <table> ON");
        bad("COUNT(*) FROM history JOIN sectors ON ticker JOIN sectors ON ticker", "one table");
        bad("COUNT(*) FROM history JOIN sectors ON ticker LAST 10m", "JOIN <table> ON");
        bad("COUNT(*) FROM history WHERE price > 1 JOIN sectors ON ticker", "JOIN goes before WHERE");
        bad("COUNT(*) FROM LOCAL JOIN sectors ON ticker", "JOIN works with a saved database for now");
        bad("COUNT(*) FROM LOCAL JOIN nope ON ticker", "JOIN works with a saved database for now");
        bad("COUNT(*) FROM JOIN sectors ON ticker", "FROM is followed by");
        bad("COUNT(*) FROM join", "FROM is followed by");
        bad("COUNT(*) FROM on", "keyword");
        bad("COUNT(*) FROM history JOIN sectors ON ticker WHERE industry = x", "has no column 'industry'");
        bad("COUNT(*) FROM history JOIN sectors ON ticker WHERE sector > x", "only allows = and !=");
        bad("COUNT(*) FROM history JOIN sectors ON ticker WHERE sector <= Tech", "only allows = and !=");
        bad("COUNT(*) FROM history JOIN sectors ON ticker GROUP BY industry", "has no column 'industry'");
        bad("COUNT(*) FROM history JOIN sectors ON ticker GROUP BY sector, sector", "twice");
        bad("COUNT(*) FROM history JOIN sectors ON ticker GROUP BY price", "GROUP BY needs ticker, side");
        bad("COUNT(*) FROM history WHERE sector = Tech", "Unknown field 'sector'");
        bad("COUNT(*) FROM history GROUP BY sector", "Unknown field 'sector'");
        bad("COUNT(*) FROM history WHERE ticker = XYZ", "Unknown ticker 'XYZ'");
        bad("COUNT(*) FROM main WHERE ticker = JPM", "or a ticker stored in main");
        bad("COUNT(*) FROM LOCAL WHERE ticker = JPM", "Unknown ticker 'JPM'");
        expectBad("ALSO on the live query can't name joined columns",
                () -> QueryParser.parseClauses("WHERE sector = Tech", true, sampleCatalog(), null), "Unknown field 'sector'");
        expectBad("ALSO on the live query only knows the generator's tickers",
                () -> QueryParser.parseClauses("WHERE ticker = JPM", true, sampleCatalog(), null), "Unknown ticker");
    }

    // ---- database queries with a join, against by-hand counts ----

    private static void testQueriesOnSamples(Path dir) throws IOException {
        try (DiskStore store = DiskStore.open(dir, DiskStore.Options.defaults())) {
            TradeCsvLoader.load(TRADES, store);

            DiskQuery q = DiskQuery.of(select("AVG(price), COUNT(*) FROM history JOIN sectors ON ticker GROUP BY sector"));
            DiskQuery.Result r = q.run(store);
            check("GROUP BY sector: scanned", r.scanned, 60L);
            check("GROUP BY sector: 6 TSLA trades had no row", r.unmatched, 6L);
            check("GROUP BY sector: matched", r.matched, 54L);
            String out = print(q, r);
            check("GROUP BY sector: Tech 37", lastCell(row(out, "Tech")).equals("37"), true);
            check("GROUP BY sector: Retail 17", lastCell(row(out, "Retail")).equals("17"), true);
            check("GROUP BY sector: Tech's average price, by hand", row(out, "Tech").contains(
                    String.format("%.2f", averagePrice(store, Set.of("AAPL", "MSFT", "GOOG", "NVDA")))), true);
            check("GROUP BY sector: the summary line", lastLine(out).startsWith("2 rows from 54 trades, ")
                    && lastLine(out).endsWith(", 6 had no row in sectors"), true);

            q = DiskQuery.of(select("* FROM history JOIN sectors ON ticker WHERE sector = Retail"));
            r = q.run(store);
            Set<String> tickers = new HashSet<>();
            for (DiskQuery.Row row : r.rows) tickers.add(row.point().getSymbol());
            check("WHERE sector = Retail: only AMZN", tickers, Set.of("AMZN"));
            check("WHERE sector = Retail: all 17", r.rows.size(), 17);
            out = print(q, r);
            check("SELECT * shows the table's other columns",
                    out.lines().skip(1).findFirst().orElse("").endsWith("| qty | sector | company          | exchange |"), true);
            check("... with each trade's values", row(out, "AMZN").endsWith("| Retail | Amazon.com, Inc. | NASDAQ   |"), true);

            q = DiskQuery.of(select("* FROM history JOIN sectors ON ticker WHERE sector = Tech LIMIT 20"));
            r = q.run(store);
            check("LIMIT 20 of 37 Tech trades", r.rows.size() + " " + r.truncated, "20 true");
            check("a scan LIMIT stopped says how far it counted", lastLine(print(q, r)).endsWith(
                    ", " + r.unmatched + " of the " + r.scanned + " scanned had no row in sectors"), true);

            q = q.also(QueryParser.parseClauses("SELECT COUNT(*) WHERE sector != Retail", true, sampleCatalog(), q));
            r = q.run(store);
            check("ALSO WHERE sector != Retail keeps the join", r.aggregators.get(0).result() + " " + r.unmatched, "37.0 6");

            // 09:30:00 - 09:30:45, counted by hand from the file
            Map<String, Long> early = countBySector(store, local("2026-11-20 09:30:00"), local("2026-11-20 09:30:45"));
            q = DiskQuery.of(select("COUNT(*) FROM history BETWEEN '2026-11-20 09:30:00' AND '2026-11-20 09:30:45'"
                    + " JOIN sectors ON ticker GROUP BY sector"));
            r = q.run(store);
            out = print(q, r);
            check("BETWEEN with a join: fewer trades than the whole file", r.scanned > 0 && r.scanned < 60, true);
            check("BETWEEN with a join: Tech", lastCell(row(out, "Tech")), String.valueOf(early.get("Tech")));
            check("BETWEEN with a join: Retail", lastCell(row(out, "Retail")), String.valueOf(early.get("Retail")));
            check("BETWEEN with a join: unmatched", r.unmatched, early.get("(none)"));

            q = DiskQuery.of(select("COUNT(*) FROM history LAST 30s JOIN sectors ON ticker GROUP BY sector, BUCKET(10m)"));
            r = q.run(store);
            Map<String, Long> late = countBySector(store, store.lastTimestamp() - 30_000, store.lastTimestamp());
            check("LAST with a join: matched", r.matched, late.get("Tech") + late.get("Retail"));
            check("LAST with a join, grouped with a bucket", lastCell(row(print(q, r), "Tech 2026-11-20 09:30:00")),
                    String.valueOf(late.get("Tech")));

            q = DiskQuery.of(QueryParser.parseClauses("COUNT(*) FROM history GROUP BY ticker", false));
            r = q.run(store);
            out = print(q, r);
            check("without JOIN nothing is left out", r.matched + " " + r.unmatched, "60 0");
            check("without JOIN the summary is as before", lastLine(out).matches("6 rows from 60 trades, \\d+ ms"), true);
            check("without JOIN SELECT * has the trade columns only", print(DiskQuery.of(QueryParser.parseClauses(
                    "* FROM history LIMIT 1", false)), store).lines().skip(1).findFirst().orElse(""),
                    "| seq | time                    | ticker | side |  price | qty |");
        }
    }

    /** Tech / Retail / (none) -> trades with from <= time <= to, straight from the store. */
    private static Map<String, Long> countBySector(DiskStore store, long from, long to) {
        Map<String, Long> out = new TreeMap<>(Map.of("Tech", 0L, "Retail", 0L, "(none)", 0L));
        try (var c = store.scanAll()) {
            while (c.hasNext()) {
                DataPoint p = c.next();
                if (p.getTimestampMillis() < from || p.getTimestampMillis() > to) continue;
                String sector = p.getSymbol().equals("AMZN") ? "Retail" : p.getSymbol().equals("TSLA") ? "(none)" : "Tech";
                out.merge(sector, 1L, Long::sum);
            }
        }
        return out;
    }

    private static double averagePrice(DiskStore store, Set<String> tickers) {
        double sum = 0;
        long n = 0;
        try (var c = store.scanAll()) {
            while (c.hasNext()) {
                DataPoint p = c.next();
                if (!tickers.contains(p.getSymbol())) continue;
                sum += p.getPrice();
                n++;
            }
        }
        return sum / n;
    }

    private static void testStoredTickers(Path dir) throws IOException {
        try (Databases dbs = new Databases(dir)) {
            TradeCsvLoader.load(TRADES, dbs.open("history", true));
            check("a database's stored tickers", new java.util.TreeSet<>(dbs.tickers("history")).toString(),
                    "[AAPL, AMZN, GOOG, MSFT, NVDA, TSLA]");
            dbs.open("history", false).append(new DataPoint(dbs.open("history", false).lastTimestamp() + 1, "JPM", 200, 5,
                    DataPoint.Side.BUY));
            check("... picks up trades appended since", dbs.tickers("history").contains("JPM"), true);
            dbs.drop("history");
            expectBad("... of a dropped database", () -> dbs.tickers("history"), "No database named");
            dbs.open("history", true).append(new DataPoint(1, "IBM", 100, 1, DataPoint.Side.SELL));
            check("... starts over for a database made again", dbs.tickers("history"), Set.of("IBM"));
        }
    }

    // ---- the shell, end to end ----

    private static void testShellSession(Path dataDir) throws IOException {
        String out = shell(dataDir,
                "LOAD TABLE sectors FROM 'samples/sectors.csv';",
                "SHOW TABLES;",
                "LOAD CSV 'samples/trades.csv' INTO history;",
                "SELECT AVG(price), COUNT(*) FROM history JOIN sectors ON ticker GROUP BY sector;",
                "ALSO WHERE sector != Retail;",
                "SELECT * FROM history JOIN sectors ON ticker WHERE sector = Tech LIMIT 20;",
                "SELECT COUNT(*) FROM history LAST 1h JOIN sectors ON ticker GROUP BY sector, BUCKET(10m);",
                "SELECT COUNT(*) FROM history WHERE ticker = TSLA;",
                "DROP TABLE sectors;",
                "SHOW TABLES;",
                "SELECT COUNT(*) FROM history JOIN sectors ON ticker;",
                "HELP;");
        check("shell: LOAD TABLE", out.contains("Loaded table sectors: 5 rows, keyed on ticker."), true);
        check("shell: SHOW TABLES", out.contains("| sectors | ticker   | sector, company, exchange |    5 |"), true);
        check("shell: LOAD CSV", out.contains("Loaded 60 trades into history, from 2026-11-20 09:30:01.338"), true);
        check("shell: GROUP BY sector, Retail", out.contains("| Retail |     144.21 |       17 |"), true);
        check("shell: GROUP BY sector, Tech", out.contains("| Tech   |     329.74 |       37 |"), true);
        check("shell: unmatched trades are reported", out.contains("2 rows from 54 trades") && out.contains(", 6 had no row in sectors"), true);
        check("shell: ALSO keeps the join", out.contains(
                "Now: SELECT AVG(price), COUNT(*) FROM history JOIN sectors ON ticker WHERE sector!=Retail GROUP BY sector")
                && out.contains("1 row from 37 trades"), true);
        check("shell: SELECT * with joined columns", out.contains("| NVDA   | SELL | 479.76 | 361 | Tech   | NVIDIA Corp.    | NASDAQ   |")
                && out.contains("20 rows, more match (raise LIMIT)"), true);
        check("shell: a range, a join and a bucket", out.contains("| Tech 2026-11-20 09:30:00   |       37 |"), true);
        check("shell: a query without JOIN is unchanged", out.contains("|        6 |") && out.contains("1 row from 6 trades"), true);
        check("shell: DROP TABLE", out.contains("Dropped table sectors.") && out.contains("No tables loaded."), true);
        check("shell: a dropped table can't be joined", out.contains("Error: No table named 'sectors'."), true);
        for (String command : List.of("LOAD TABLE <name> FROM", "SHOW TABLES;", "DROP TABLE <name>;", "LOAD CSV '<file.csv>' INTO",
                "[JOIN <table> ON <key>]")) {
            check("shell: HELP lists " + command, out.contains(command), true);
        }
        check("shell: nothing went wrong", out.contains("Storage error") || out.contains("Exception"), false);
    }

    private static void testShellErrorsChangeNothing(Path dataDir) throws IOException {
        Path files = Files.createDirectories(dataDir.resolve("files"));
        Path duplicate = write(files, "dup.csv", "ticker,sector\nAAPL,Tech\naapl,Other\n");
        Path outOfOrder = write(files, "late.csv", "time,ticker,price,qty,side\n"
                + "2026-11-20 09:30:02,AAPL,1,1,BUY\n2026-11-20 09:30:01,AAPL,1,1,BUY\n");
        String out = shell(dataDir.resolve("data"),
                "LOAD TABLE dup FROM '" + duplicate + "';",
                "LOAD TABLE missing FROM 'no/such/file.csv';",
                "LOAD TABLE sectors FROM samples/sectors.csv;",
                "LOAD TABLE sectors FROM 'samples/sectors.csv';",
                "LOAD TABLE from FROM 'samples/sectors.csv' extra;",
                "SHOW TABLES;",
                "LOAD CSV '" + outOfOrder + "' INTO fresh;",
                "LOAD CSV 'samples/trades.csv';",
                "SHOW DATABASES;",
                "GENERATION START db=main window=count size=5 interval=1 events=3;",
                "LOAD CSV 'samples/trades.csv' INTO main;",
                "SELECT COUNT(*) FROM LOCAL JOIN sectors ON ticker;",
                "GENERATION STOP;",
                "SELECT COUNT(*) FROM main JOIN sectors ON ticker WHERE sector > x;",
                "DROP TABLE nope;",
                "SHOW VIEWS;");
        check("errors: a duplicate ticker names its line", out.contains("Error: Line 3: ticker AAPL appears twice"), true);
        check("errors: a missing file", out.contains("Error: No file at 'no/such/file.csv'"), true);
        check("errors: an unquoted file name loads too", out.contains("Loaded table sectors: 5 rows"), true);
        check("errors: a taken table name", out.contains("Error: A table named 'sectors' is already loaded. DROP TABLE sectors; first"), true);
        check("errors: only sectors was loaded", out.contains("| dup") || out.contains("| missing"), false);
        check("errors: trades out of time order", out.contains("Trades must be in time order"), true);
        check("errors: a failed LOAD CSV creates no database", out.contains("No databases yet.")
                && !Files.exists(dataDir.resolve("data").resolve("fresh")), true);
        check("errors: LOAD CSV without INTO", out.contains("Error: LOAD TABLE <name> FROM '<file.csv>';"), true);
        check("errors: LOAD CSV into the generator's database", out.contains("Error: The generator is writing to main."), true);
        check("errors: FROM LOCAL JOIN", out.contains("Error: JOIN works with a saved database for now"), true);
        check("errors: > on a joined column", out.contains("Error: Table column 'sector' is text, so it only allows = and !="), true);
        check("errors: DROP TABLE of an unknown table", out.contains("Error: No table named 'nope'."), true);
        check("errors: SHOW something else", out.contains("Error: SHOW DATABASES; lists the databases, SHOW TABLES;"), true);
    }

    /** Runs the statements through the real shell, on its own data directory, and returns everything it printed. */
    private static String shell(Path dataDir, String... statements) throws IOException {
        InputStream in = System.in;
        PrintStream out = System.out;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        try {
            System.setIn(new ByteArrayInputStream((String.join("\n", statements) + "\nEXIT\n").getBytes(StandardCharsets.UTF_8)));
            System.setOut(new PrintStream(captured, true, StandardCharsets.UTF_8));
            Shell.main(new String[] {"--data-dir", dataDir.toString()});
        } finally {
            System.setIn(in);
            System.setOut(out);
        }
        return captured.toString(StandardCharsets.UTF_8);
    }

    // ---- helpers ----

    private static DataPoint trade(String ticker, double price) {
        return new DataPoint(local("2026-11-20 09:30:00"), ticker, price, 10, DataPoint.Side.BUY);
    }

    private static long local(String dateTime) {
        return com.tsdb.shell.TimeLiterals.parseTime("'" + dateTime + "'");
    }

    private static String print(DiskQuery q, DiskStore store) {
        return print(q, q.run(store));
    }

    private static String print(DiskQuery q, DiskQuery.Result r) {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        q.print(r, new PrintStream(buf, true, StandardCharsets.UTF_8));
        return buf.toString(StandardCharsets.UTF_8);
    }

    /** The first table row whose text contains {@code cell}; "" if there is none. */
    private static String row(String printed, String cell) {
        return printed.lines().filter(l -> l.startsWith("|") && l.contains(" " + cell + " ")).findFirst().orElse("");
    }

    /** The value in a table row's last column. */
    private static String lastCell(String row) {
        String[] cells = row.split("\\|");
        return cells.length == 0 ? "" : cells[cells.length - 1].trim();
    }

    private static String lastLine(String printed) {
        List<String> lines = printed.lines().toList();
        return lines.get(lines.size() - 1);
    }

    private static Path write(Path dir, String name, String text) throws IOException {
        return Files.writeString(dir.resolve(name), text);
    }

    private interface IoAction {
        void run() throws IOException;
    }

    private static void bad(String query, String messagePart) {
        expectBad("\"" + query + "\"", () -> select(query), messagePart);
    }

    /** The action must throw IllegalArgumentException with a message containing {@code messagePart}. */
    private static void expectBad(String name, IoAction action, String messagePart) {
        try {
            action.run();
            failures++;
            System.out.println("  FAIL accepted: " + name);
        } catch (IllegalArgumentException e) {
            if (e.getMessage() != null && e.getMessage().contains(messagePart)) {
                passed++;
                System.out.println("  ok   rejects " + name + ": " + e.getMessage());
            } else {
                failures++;
                System.out.println("  FAIL " + name + " -- expected a message containing \"" + messagePart
                        + "\", got: " + e.getMessage());
            }
        } catch (IOException e) {
            failures++;
            System.out.println("  FAIL " + name + " -- I/O error: " + e);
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
