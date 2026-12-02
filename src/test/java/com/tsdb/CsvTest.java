package com.tsdb;

import com.tsdb.csv.CsvReader;
import com.tsdb.csv.RefTableLoader;
import com.tsdb.csv.TradeCsvLoader;
import com.tsdb.data.DataPoint;
import com.tsdb.join.RefTable;
import com.tsdb.storage.DiskStore;
import com.tsdb.storage.RecordCursor;

import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Tests for CSV loading: the reader, reference tables (LOAD TABLE) and
 * trades into a database (LOAD CSV ... INTO).
 *
 * Run with:  java -cp out com.tsdb.CsvTest
 */
public class CsvTest {

    private static int failures = 0;
    private static int passed = 0;
    private static final ZoneId NY = ZoneId.of("America/New_York");

    public static void main(String[] args) throws IOException {
        testReaderBasics();
        testReaderQuotes();
        testReaderLineEndingsAndBlankLines();
        testReaderErrors();
        testRefTableLoader();
        testRefTableLoaderErrors();
        testTradeLoaderStoresTrades();
        testTradeLoaderIsAllOrNothing();
        testTradeLoaderTimeOrder();
        testTradeLoaderBadValues();
        testSampleFiles();

        System.out.println();
        if (failures == 0) {
            System.out.println("ALL " + passed + " CSV TESTS PASSED");
        } else {
            System.out.println(failures + " CSV TEST(S) FAILED (" + passed + " passed)");
            System.exit(1);
        }
    }

    // ---- CsvReader ----

    private static List<List<String>> readAll(String text) throws IOException {
        List<List<String>> out = new ArrayList<>();
        try (CsvReader r = new CsvReader(new StringReader(text))) {
            for (List<String> rec; (rec = r.next()) != null; ) out.add(rec);
        }
        return out;
    }

    private static void testReaderBasics() throws IOException {
        check("reader: simple rows", readAll("a,b,c\n1,2,3\n"), List.of(List.of("a", "b", "c"), List.of("1", "2", "3")));
        check("reader: spaces around values trimmed", readAll(" a , b ,c \n"), List.of(List.of("a", "b", "c")));
        check("reader: empty values kept", readAll("a,,c,\n"), List.of(List.of("a", "", "c", "")));
        check("reader: no newline at the end", readAll("a,b"), List.of(List.of("a", "b")));
        check("reader: empty input", readAll(""), List.of());
        check("reader: byte order mark ignored", readAll("﻿ticker,sector\n"), List.of(List.of("ticker", "sector")));

        try (CsvReader r = new CsvReader(new StringReader("h1,h2\n\nx,y\n"))) {
            r.next();
            check("reader: header is on line 1", r.lineNumber(), 1L);
            r.next();
            check("reader: line number skips the blank line", r.lineNumber(), 3L);
        }
    }

    private static void testReaderQuotes() throws IOException {
        check("quotes: comma inside quotes", readAll("GOOG,\"Alphabet, Inc.\"\n"), List.of(List.of("GOOG", "Alphabet, Inc.")));
        check("quotes: doubled quote is one quote", readAll("\"say \"\"hi\"\"\"\n"), List.of(List.of("say \"hi\"")));
        check("quotes: spaces inside quotes kept", readAll("\"  x  \"\n"), List.of(List.of("  x  ")));
        check("quotes: spaces around quotes ignored", readAll("a,  \"b\"  ,c\n"), List.of(List.of("a", "b", "c")));
        check("quotes: empty quoted value", readAll("\"\",x\n"), List.of(List.of("", "x")));
        try (CsvReader r = new CsvReader(new StringReader("a,\"line one\nline two\"\nnext,row\n"))) {
            check("quotes: line break inside quotes", r.next(), List.of("a", "line one\nline two"));
            check("quotes: next record after it", r.next(), List.of("next", "row"));
            check("quotes: its line number counts the break", r.lineNumber(), 3L);
        }
    }

    private static void testReaderLineEndingsAndBlankLines() throws IOException {
        List<List<String>> expected = List.of(List.of("a", "b"), List.of("c", "d"));
        check("endings: \\r\\n", readAll("a,b\r\nc,d\r\n"), expected);
        check("endings: \\r alone", readAll("a,b\rc,d\r"), expected);
        check("endings: blank and whitespace-only lines skipped", readAll("\n a,b\n   \n\nc,d\n\n"), expected);
    }

    private static void testReaderErrors() {
        expectBad("reader: unclosed quote", () -> readAll("a,b\nx,\"oops\n"), "Line 2: a quoted value is never closed");
        expectBad("reader: text after closing quote", () -> readAll("\"a\"b,c\n"), "Line 1: unexpected text after a closing quote");
        expectBad("reader: quote inside unquoted value", () -> readAll("ok\n5'10\",x\n"), "Line 2: a quote inside an unquoted value");
    }

    // ---- RefTableLoader ----

    private static RefTable loadTable(String text) throws IOException {
        return RefTableLoader.load("sectors", new CsvReader(new StringReader(text)));
    }

    private static void testRefTableLoader() throws IOException {
        RefTable t = loadTable("Ticker,Sector,Company\nAAPL,Tech,Apple\ngoog,Tech,\"Alphabet, Inc.\"\nAMZN,Retail,Amazon\n");
        check("table: 3 rows", t.size(), 3);
        check("table: keyed on ticker", t.keyColumn(), "ticker");
        check("table: columns lower-cased", t.columns(), List.of("ticker", "sector", "company"));
        check("table: quoted value", t.lookup("GOOG", "company"), "Alphabet, Inc.");
        check("table: lower-case key found", t.lookup("goog", "sector"), "Tech");

        RefTable sides = loadTable("side,direction\nBUY,long\nSELL,short\n");
        check("table: keyed on side when there's no ticker column", sides.keyColumn(), "side");
        check("table: header only gives an empty table", loadTable("ticker,sector\n").size(), 0);
    }

    private static void testRefTableLoaderErrors() {
        expectBad("table: empty file", () -> loadTable(""), "The file is empty");
        expectBad("table: no ticker or side column", () -> loadTable("symbol,sector\nAAPL,Tech\n"), "Line 1: the header needs a ticker or side column");
        expectBad("table: bad header column", () -> loadTable("ticker,price\nAAPL,1\n"), "Line 1 (header)");
        expectBad("table: both ticker and side", () -> loadTable("ticker,side\nAAPL,BUY\n"), "same name as a trade field");
        expectBad("table: duplicate ticker, with its line", () -> loadTable("ticker,sector\nAAPL,Tech\n\nAAPL,Other\n"), "Line 4: ticker AAPL appears twice");
        expectBad("table: short row, with its line", () -> loadTable("ticker,sector\nAAPL,Tech\nMSFT\n"), "Line 3: expected 2 values");
    }

    // ---- TradeCsvLoader ----

    private static final String TRADES =
            "time,ticker,price,qty,side\n"
            + "2026-11-20 09:30:00.125,AAPL,187.42,250,BUY\n"
            + "2026-11-20T09:30:01,msft,410.10,100,sell\n"
            + "1795185002000,GOOG,175.25,33,Buy\n";              // 2026-11-20 09:30:02 New York time

    private static void testTradeLoaderStoresTrades() throws IOException {
        Path dir = Files.createTempDirectory("tsdb-csv");
        try {
            Path file = write(dir, "trades.csv", TRADES);
            Path db = dir.resolve("db");
            TradeCsvLoader.Result r;
            try (DiskStore store = DiskStore.open(db, DiskStore.Options.defaults())) {
                r = TradeCsvLoader.load(file, store, NY);
            }
            check("trades: 3 rows loaded", r.rows, 3L);
            check("trades: sequence numbers 0..2", List.of(r.firstSeq, r.lastSeq), List.of(0L, 2L));

            long t0 = LocalDateTime.of(2026, 11, 20, 9, 30, 0, 125_000_000).atZone(NY).toInstant().toEpochMilli();
            List<DataPoint> back = new ArrayList<>();
            try (DiskStore store = DiskStore.open(db, DiskStore.Options.defaults()); RecordCursor c = store.scanAll()) {
                while (c.hasNext()) back.add(c.next());
            }
            check("trades: all 3 are there after reopening", back.size(), 3);
            check("trades: date-time parsed in the given zone", back.get(0).getTimestampMillis(), t0);
            check("trades: 'T' form parsed", back.get(1).getTimestampMillis(), t0 + 875);
            check("trades: epoch milliseconds kept", back.get(2).getTimestampMillis(), 1795185002000L);
            check("trades: ticker upper-cased", back.get(1).getSymbol(), "MSFT");
            check("trades: side in any case", back.get(1).getSide(), DataPoint.Side.SELL);
            check("trades: price and qty exact", List.of(back.get(0).getPrice(), back.get(0).getQuantity()), List.of(187.42, 250));
            check("trades: first and last time reported", List.of(r.firstTimestamp, r.lastTimestamp), List.of(t0, 1795185002000L));

            // Columns can come in any order.
            Path reordered = write(dir, "reordered.csv", "side,qty,price,ticker,time\nSELL,5,99.5,TSLA,1795185003000\n");
            try (DiskStore store = DiskStore.open(db, DiskStore.Options.defaults())) {
                check("trades: header in any order", TradeCsvLoader.load(reordered, store, NY).rows, 1L);
                check("trades: appended after the earlier load", store.nextSeq(), 4L);
            }
        } finally {
            deleteTree(dir);
        }
    }

    private static void testTradeLoaderIsAllOrNothing() throws IOException {
        Path dir = Files.createTempDirectory("tsdb-csv");
        try {
            Path bad = write(dir, "bad.csv", TRADES + "1795185003000,NVDA,abc,1,BUY\n");
            try (DiskStore store = DiskStore.open(dir.resolve("db"), DiskStore.Options.defaults())) {
                expectBad("all or nothing: bad price on line 5", () -> loadQuietly(bad, store), "Line 5: price 'abc' isn't a number");
                check("all or nothing: nothing was stored", store.nextSeq(), 0L);
            }
        } finally {
            deleteTree(dir);
        }
    }

    private static void testTradeLoaderTimeOrder() throws IOException {
        Path dir = Files.createTempDirectory("tsdb-csv");
        try {
            Path backwards = write(dir, "backwards.csv",
                    "time,ticker,price,qty,side\n1795185002000,AAPL,1,1,BUY\n1795185001000,AAPL,1,1,BUY\n");
            Path same = write(dir, "same.csv",
                    "time,ticker,price,qty,side\n1795185002000,AAPL,1,1,BUY\n1795185002000,MSFT,1,1,SELL\n");
            Path older = write(dir, "older.csv", "time,ticker,price,qty,side\n1795184900000,AAPL,1,1,BUY\n");
            try (DiskStore store = DiskStore.open(dir.resolve("db"), DiskStore.Options.defaults())) {
                expectBad("order: a row older than the one before", () -> loadQuietly(backwards, store), "Line 3: time 1795185001000 is before the previous row's");
                check("order: equal times are fine", TradeCsvLoader.load(same, store, NY).rows, 2L);
                expectBad("order: older than what's already stored", () -> loadQuietly(older, store), "before the newest trade already in the database");
                check("order: the rejected file stored nothing", store.nextSeq(), 2L);
            }
        } finally {
            deleteTree(dir);
        }
    }

    private static void testTradeLoaderBadValues() throws IOException {
        Path dir = Files.createTempDirectory("tsdb-csv");
        try (DiskStore store = DiskStore.open(dir.resolve("db"), DiskStore.Options.defaults())) {
            String h = "time,ticker,price,qty,side\n";
            String[][] cases = {
                    {"missing column", "time,ticker,price,side\n", "Line 1: missing column"},
                    {"unknown column", "time,ticker,price,qty,side,venue\n", "Line 1: unknown column 'venue'"},
                    {"repeated column", "time,ticker,price,qty,qty\n", "appears twice"},
                    {"empty file", "", "The file is empty"},
                    {"epoch seconds", h + "1795185002,AAPL,1,1,BUY\n", "looks like epoch seconds"},
                    {"bad date", h + "2026-13-40 09:30,AAPL,1,1,BUY\n", "can't read the time"},
                    {"zero price", h + "1795185002000,AAPL,0,1,BUY\n", "price must be a number greater than 0"},
                    {"NaN price", h + "1795185002000,AAPL,NaN,1,BUY\n", "price must be a number greater than 0"},
                    {"fractional qty", h + "1795185002000,AAPL,1,1.5,BUY\n", "qty '1.5' isn't a whole number"},
                    {"negative qty", h + "1795185002000,AAPL,1,-3,BUY\n", "qty must be greater than 0"},
                    {"bad side", h + "1795185002000,AAPL,1,1,HOLD\n", "side must be BUY or SELL"},
                    {"ticker too long", h + "1795185002000,ABCDEFGH,1,1,BUY\n", "Line 2: symbol must be 1 to 7"},
                    {"empty ticker", h + "1795185002000,,1,1,BUY\n", "ticker is empty"},
                    {"wrong number of values", h + "1795185002000,AAPL,1,1\n", "Line 2: expected 5 values, got 4"},
            };
            for (String[] c : cases) {
                Path f = write(dir, "case.csv", c[1]);
                expectBad("bad value: " + c[0], () -> loadQuietly(f, store), c[2]);
            }
            check("bad values: nothing was ever stored", store.nextSeq(), 0L);
        } finally {
            deleteTree(dir);
        }
    }

    /** The sample files in samples/ load cleanly, so the shell work can use them. */
    private static void testSampleFiles() throws IOException {
        Path samples = Path.of("samples");
        if (!Files.isDirectory(samples)) {
            System.out.println("  skip samples/ not found (run from the repository root)");
            return;
        }
        RefTable sectors = RefTableLoader.load("sectors", samples.resolve("sectors.csv"));
        check("samples: sectors.csv has the generator's tickers but not TSLA",
                List.of(sectors.contains("AAPL"), sectors.contains("AMZN"), sectors.contains("TSLA")), List.of(true, true, false));
        Path dir = Files.createTempDirectory("tsdb-csv");
        try (DiskStore store = DiskStore.open(dir.resolve("db"), DiskStore.Options.defaults())) {
            check("samples: trades.csv loads", TradeCsvLoader.load(samples.resolve("trades.csv"), store).rows > 0, true);
        } finally {
            deleteTree(dir);
        }
    }

    // ---- helpers ----

    private static void loadQuietly(Path file, DiskStore store) {
        try {
            TradeCsvLoader.load(file, store, NY);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static Path write(Path dir, String name, String text) throws IOException {
        return Files.writeString(dir.resolve(name), text, StandardCharsets.UTF_8);
    }

    private static void deleteTree(Path dir) throws IOException {
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(p);
        }
    }

    private interface IoAction {
        void run() throws IOException;
    }

    private static void expectBad(String name, IoAction action, String messagePart) {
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
        } catch (IOException e) {
            failures++;
            System.out.println("  FAIL " + name + " -- I/O error " + e);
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
