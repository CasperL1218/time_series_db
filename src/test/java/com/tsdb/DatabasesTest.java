package com.tsdb;

import com.tsdb.data.DataPoint;
import com.tsdb.shell.Databases;
import com.tsdb.storage.DiskStore;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Tests for named databases: names, creating on write but not on read,
 * listing, dropping, reopening, and moving the old single-store layout into
 * the default database.
 *
 * Run with:  java -cp out com.tsdb.DatabasesTest
 */
public class DatabasesTest {

    private static int failures = 0;
    private static int passed = 0;

    public static void main(String[] args) throws IOException {
        testNames();
        testCreateListDrop();
        testOldLayout();

        System.out.println();
        if (failures == 0) {
            System.out.println("ALL " + passed + " DATABASES TESTS PASSED");
        } else {
            System.out.println(failures + " FAILURE(S), " + passed + " passed");
            System.exit(1);
        }
    }

    private static void testNames() {
        check("names are lower-cased", Databases.checkName(" Trades_2 "), "trades_2");
        for (String bad : List.of("", "9lives", "has space", "dash-ed", "local", "LAST", "between", "where", "x".repeat(33))) {
            try {
                Databases.checkName(bad);
                check("rejects '" + bad + "'", false, true);
            } catch (IllegalArgumentException e) {
                check("rejects '" + bad + "'", true, true);
            }
        }
    }

    private static void testCreateListDrop() throws IOException {
        Path root = Files.createTempDirectory("tsdb-dbtest");
        try {
            try (Databases dbs = new Databases(root)) {
                check("empty data directory has no databases", dbs.names(), List.of());
                try {
                    dbs.open("nope", false);
                    check("reading a missing database fails", false, true);
                } catch (IllegalArgumentException e) {
                    check("reading a missing database fails", e.getMessage().startsWith("No database named 'nope'"), true);
                }
                check("... and doesn't create it", dbs.exists("nope"), false);

                DiskStore main = dbs.open("main", true);
                main.append(new DataPoint(1, "AAPL", 10, 1, DataPoint.Side.BUY));
                main.append(new DataPoint(2, "AAPL", 11, 1, DataPoint.Side.BUY));
                dbs.open("Other", true).append(new DataPoint(5, "NVDA", 20, 1, DataPoint.Side.SELL));
                check("opening again returns the same store", dbs.open("MAIN", false) == main, true);
                check("names are listed sorted", dbs.names(), List.of("main", "other"));

                check("drop returns how many trades it removed", dbs.drop("other"), 1L);
                check("dropped database is gone", dbs.exists("other"), false);
                check("... from the list too", dbs.names(), List.of("main"));
                check("... and its directory is deleted", Files.exists(root.resolve("other")), false);
                try {
                    dbs.drop("other");
                    check("dropping it again fails", false, true);
                } catch (IllegalArgumentException e) {
                    check("dropping it again fails", true, true);
                }
            }
            try (Databases dbs = new Databases(root)) {
                check("a database survives reopening", dbs.open("main", false).nextSeq(), 2L);
                check("a dropped one can be created afresh", dbs.open("other", true).nextSeq(), 0L);
            }
        } finally {
            deleteTree(root);
        }
    }

    private static void testOldLayout() throws IOException {
        Path root = Files.createTempDirectory("tsdb-dbtest-old");
        try {
            // A store written the old way, straight into the data directory.
            try (DiskStore old = DiskStore.open(root, DiskStore.Options.defaults())) {
                for (int i = 0; i < 3; i++) old.append(new DataPoint(i, "MSFT", 50 + i, 1, DataPoint.Side.BUY));
            }
            try (Databases dbs = new Databases(root)) {
                check("old layout is moved into main", dbs.moveOldLayout(), true);
                check("main holds the old trades", dbs.open("main", false).nextSeq(), 3L);
                check("nothing is left in the data directory itself", hasSegments(root), false);
                check("moving again does nothing", dbs.moveOldLayout(), false);
            }
        } finally {
            deleteTree(root);
        }
    }

    private static boolean hasSegments(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.anyMatch(f -> f.getFileName().toString().startsWith("seg-"));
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
