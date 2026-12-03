package com.tsdb.shell;

import com.tsdb.storage.DiskStore;
import com.tsdb.storage.RecordCursor;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The named databases under one data directory: each is a subdirectory
 * holding one {@link DiskStore}, e.g. {@code data/main/} and {@code data/trades/}.
 * Names are case-insensitive and kept in lower case.
 *
 * Stores are opened when first used and stay open until {@link #close}
 * (each holds its directory's lock, so another process can't open the same
 * database meanwhile). Reading a database never creates it; writing to one
 * ({@link #open} with create) does.
 *
 * Not thread-safe: the shell calls it from its prompt thread only. The
 * stores it hands out are thread-safe themselves.
 */
public final class Databases implements AutoCloseable {

    /** Where trades stored before named databases existed are moved to (see moveOldLayout). */
    public static final String DEFAULT = "main";

    // Words that can follow FROM in a query, so they can't also be database (or table) names.
    private static final Set<String> RESERVED = Set.of("local", "last", "between", "where", "group", "limit",
            "join", "on", "table");

    private final Path root;
    private final Map<String, DiskStore> open = new LinkedHashMap<>();
    private final Map<String, StoredTickers> tickers = new HashMap<>();

    /** The tickers seen in one database so far, and where the next scan for more starts. */
    private static final class StoredTickers {
        final Set<String> seen = new HashSet<>();
        long nextSeq;
    }

    public Databases(Path root) {
        this.root = root;
    }

    public Path root() {
        return root;
    }

    /** A valid database name in lower case, or IllegalArgumentException saying why it isn't one. */
    public static String checkName(String name) {
        return checkName(name, "database");
    }

    /** The same rules for another kind of named thing, e.g. "table"; {@code kind} is only used in the error. */
    static String checkName(String name, String kind) {
        String n = name.trim().toLowerCase(Locale.ROOT);
        if (!n.matches("[a-z][a-z0-9_]{0,31}")) {
            throw new IllegalArgumentException("'" + name.trim() + "' isn't a " + kind + " name: use a letter, then letters,"
                    + " digits or _, at most 32 characters");
        }
        if (RESERVED.contains(n)) {
            throw new IllegalArgumentException("'" + n + "' is a keyword, so it can't name a " + kind);
        }
        return n;
    }

    /** True if the database has a directory, i.e. something has been stored in it. */
    public boolean exists(String name) {
        return Files.isDirectory(root.resolve(checkName(name)));
    }

    /** Every database, sorted by name. */
    public List<String> names() throws IOException {
        List<String> out = new ArrayList<>();
        if (!Files.isDirectory(root)) return out;
        try (DirectoryStream<Path> dirs = Files.newDirectoryStream(root, Files::isDirectory)) {
            for (Path d : dirs) {
                String n = d.getFileName().toString();
                if (n.matches("[a-z][a-z0-9_]{0,31}") && !RESERVED.contains(n)) out.add(n);
            }
        }
        Collections.sort(out);
        return out;
    }

    /** The database's store, opening it first if needed; creates the database if {@code create}. */
    public DiskStore open(String name, boolean create) throws IOException {
        String n = checkName(name);
        DiskStore s = open.get(n);
        if (s != null) return s;
        if (!create && !exists(n)) {
            throw new IllegalArgumentException("No database named '" + n + "'. SHOW DATABASES; lists them");
        }
        s = DiskStore.open(root.resolve(n), DiskStore.Options.defaults());
        open.put(n, s);
        return s;
    }

    /**
     * The tickers stored in the database, in upper case. The first call scans
     * the whole database; later ones only read the trades appended since.
     */
    public Set<String> tickers(String name) throws IOException {
        String n = checkName(name);
        DiskStore s = open(n, false);
        StoredTickers t = tickers.computeIfAbsent(n, k -> new StoredTickers());
        try (RecordCursor c = s.scanFromSeq(t.nextSeq)) {
            while (c.hasNext()) t.seen.add(c.next().getSymbol().toUpperCase(Locale.ROOT));
            t.nextSeq = c.nextSeq();
        }
        return Collections.unmodifiableSet(t.seen);
    }

    /**
     * Deletes the database: closes its store and removes its segment files,
     * any .torn-* files recovery moved aside, its lock file and then its
     * directory. Files it doesn't recognise are left alone, and so is the
     * directory if any remain. Returns how many stored trades were removed.
     */
    public long drop(String name) throws IOException {
        String n = checkName(name);
        if (!exists(n)) throw new IllegalArgumentException("No database named '" + n + "'. SHOW DATABASES; lists them");
        DiskStore s = open(n, false);
        long trades = s.nextSeq();
        open.remove(n);
        tickers.remove(n);
        s.close();
        Path dir = root.resolve(n);
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir)) {
            for (Path f : ds) {
                String fn = f.getFileName().toString();
                if (fn.startsWith("seg-") || fn.equals(".lock")) files.add(f);
            }
        }
        for (Path f : files) Files.delete(f);
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir)) {
            if (!ds.iterator().hasNext()) Files.delete(dir);
        }
        return trades;
    }

    /**
     * Before named databases, the store's files sat directly in the data
     * directory. If they still do (and there is no default database yet),
     * moves them into the default database so nothing stored is lost.
     * Returns true if it moved anything.
     */
    public boolean moveOldLayout() throws IOException {
        if (!Files.isDirectory(root)) return false;
        List<Path> old = new ArrayList<>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(root, "seg-*")) {
            for (Path f : ds) if (Files.isRegularFile(f)) old.add(f);
        }
        Path main = root.resolve(DEFAULT);
        if (old.isEmpty() || Files.exists(main)) return false;
        Files.createDirectories(main);
        for (Path f : old) Files.move(f, main.resolve(f.getFileName()));
        Files.deleteIfExists(root.resolve(".lock"));
        return true;
    }

    /** Syncs and closes every open store; reports failures but keeps going, then rethrows the first. */
    @Override
    public void close() throws IOException {
        IOException first = null;
        for (DiskStore s : open.values()) {
            try {
                s.close();
            } catch (IOException e) {
                if (first == null) first = e;
            }
        }
        open.clear();
        if (first != null) throw first;
    }
}
