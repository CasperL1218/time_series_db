package com.tsdb;

import com.tsdb.storage.DiskStore;
import com.tsdb.storage.RecordCursor;
import com.tsdb.storage.StoreStats;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Locale;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Interactive shell: start the data generator, then query its live window,
 * or the trades stored on disk, from the same terminal while it keeps
 * running in the background.
 *
 * Every statement ends with a semicolon and may span several lines; the
 * prompt changes to "->" while a statement is unfinished. Results print as
 * ASCII tables (see {@link Table}). Every query says
 * where it reads from:
 * <ul>
 *   <li>FROM LOCAL: a standing query over the live window, in memory. It
 *       only defines what to look at; VIEW watches it live (the matching
 *       trades, or an aggregate line whenever a value changes) until Enter
 *       (an empty line) or the next statement.</li>
 *   <li>FROM DISK [LAST d | SINCE t | BETWEEN t1 AND t2]: a one-off scan of
 *       the stored log (see {@link DiskQuery}), printed once.</li>
 * </ul>
 * The live path never reads the disk, so the store's speed never slows it;
 * the disk is only read by FROM DISK, STORAGE and, once, by GENERATION START
 * when it fills the new window from the log.
 *
 * Statements (keywords are case-insensitive; the clause grammar is in {@link QueryParser}):
 * <pre>
 *   GENERATION START window=&lt;count|time&gt; size=&lt;n&gt; [interval=&lt;ms&gt;] [events=&lt;n&gt;] [preload=on|off];
 *                         start generating trades in the background (labels in any order)
 *   SELECT * | aggregates FROM LOCAL | FROM DISK [range] [WHERE condition]
 *          [GROUP BY ticker|side|BUCKET(d), ...] [LIMIT n];
 *                         a new query. Aggregates are AVG | SUM | MIN | MAX | OPEN | CLOSE
 *                         (price|qty) and COUNT(*), separated by commas
 *   ALSO [SELECT aggregates] [WHERE condition] [GROUP BY ...] [LIMIT n];
 *                         add to the last query (local or disk): its filter AND condition,
 *                         plus the new aggregates; GROUP BY and LIMIT replace
 *   VIEW;                 watch the live (FROM LOCAL) query's full current result
 *   CHANGELOG;            watch it as a log of changes instead
 *   (Enter)               stop watching; the generator keeps running
 *   GENERATION STOP;      stop the generator; the window can still be queried
 *   STORAGE;              the disk store's record and segment counts
 *   HELP;  EXIT
 * </pre>
 * The condition uses the FilterParser syntax (ticker = AAPL, price < 200,
 * side = BUY, joined with AND / OR).
 *
 * The generator feeds two engines with the same window type and size: one
 * keeps every trade, the other runs the live query, i.e. its filter and its
 * aggregators, which update incrementally as trades arrive and leave.
 * SELECT rebuilds the live query from the first engine, so it sees the whole
 * window; ALSO rebuilds it from the query's own contents.
 *
 * Before the engines see a trade, it is appended to a DiskStore in the data
 * directory, so every trade ever generated survives a restart, not just the
 * window's. The append happens outside the lock, since it may fsync. A new
 * run's clock starts no earlier than the newest stored trade, so the log
 * stays in time order across runs; with preload (the default) its window
 * starts out holding the newest stored trades and its prices continue from
 * the last stored ones. The generator is stopped with a flag, never an
 * interrupt: an interrupt would close the store's files (see DiskStore).
 *
 * Usage:
 *   java -cp out com.tsdb.Shell [--data-dir &lt;path&gt;]     (default: data)
 */
public class Shell {

    private static final Set<String> GENERATE_LABELS = Set.of("window", "size", "interval", "events", "preload");
    private static final String GENERATE_USAGE =
            "Usage: GENERATION START window=<count|time> size=<n> [interval=<ms>] [events=<n>] [preload=on|off];";
    private static final int PRICE_LOOKBACK = 10_000; // stored trades read to find each symbol's last price

    private final DiskStore store;            // every trade, appended before the engines see it; thread-safe itself
    private final Object pause = new Object(); // the generator waits on it between trades; stopGenerator notifies it
    private volatile boolean stopRequested;    // GENERATION STOP / EXIT: the generator ends after its current trade

    // The lock guards every field below except generator: the generator thread feeds trades and
    // prints live updates, the prompt thread swaps queries. Holding it while printing keeps a
    // statement's output in one piece.
    private final Object lock = new Object();
    private StreamEngine all;                 // every trade, no filter; null until GENERATION START
    private StreamEngine query;               // the same trades through the current query's filter and aggregators
    private List<Supplier<Aggregator>> queryAggs = List.of(); // the query's aggregates, before GROUP BY
    private GroupKey queryGroupBy;            // the query's GROUP BY; null if none
    private Supplier<Window> newWindow;       // empty window of the same type and size, for rebuilding the query
    private boolean watching;                 // the query's result is printed after every change
    private Table liveTable;                  // the live view's table while it is open, for its rows and bottom border
    private String lastValues;                // the aggregate values printed last, so unchanged ones aren't repeated
    private Map<String, String> lastGroups = new HashMap<>(); // with GROUP BY: each group's values printed last
    private boolean changelog;                // the live view is CHANGELOG (a row per change), not VIEW (snapshots)
    private String lastSnapshot;              // VIEW: the table printed last, so an unchanged state isn't reprinted
    private long lastSnapshotNanos;           // VIEW: when it was printed, for printing at most once a second
    private boolean snapshotDue;              // VIEW: something changed since then that isn't printed yet
    private String windowLabel = "";          // e.g. "last 10 trades", for the live views' headers
    private boolean running;                  // the generator is still producing; unlike generator.isAlive(),
                                              // it turns false inside the lock, before the thread winds down
    private long generated;
    private Thread generator;
    private DiskQuery diskQuery;              // the last FROM DISK query, for ALSO; prompt thread only
    private boolean lastWasDisk;              // ALSO refines diskQuery, not the live query; prompt thread only

    private Shell(DiskStore store) {
        this.store = store;
    }

    public static void main(String[] args) throws IOException {
        Path dataDir = Path.of("data");
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--data-dir") && i + 1 < args.length) {
                dataDir = Path.of(args[++i]);
            } else {
                System.out.println("Usage: java -cp out com.tsdb.Shell [--data-dir <path>]");
                System.exit(2);
            }
        }
        DiskStore store;
        try {
            store = DiskStore.open(dataDir, DiskStore.Options.defaults());
        } catch (IOException e) {
            System.out.println("Can't open storage in " + dataDir + ": " + reason(e));
            System.exit(1);
            return;
        }
        StoreStats s = store.stats();
        System.out.println("Storage: " + dataDir + " (" + Table.count(s.totalRecords(), "trade") + " stored"
                + (s.recoveredTornBytes() > 0 ? "; recovered " + Table.count(s.recoveredTornBytes(), "torn byte") : "")
                + ")");
        Shell shell = new Shell(store);
        try {
            shell.run();
        } finally { // EXIT, end of input, or an unexpected error
            shell.stopGenerator();
            shell.closeStore();
        }
    }

    /** Reads lines until a ; ends a statement, then runs it. A line may also hold several statements. */
    private void run() throws IOException {
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in));
        System.out.println("End statements with ;  Try GENERATION START window=count size=20;  HELP; for more, EXIT quits.\n");
        StringBuilder pending = new StringBuilder(); // the unfinished statement typed so far
        boolean watchedBefore = false;               // a live view was running when the pending statement began
        while (true) {
            if (!isWatching()) {
                System.out.print(pending.length() == 0 ? "tsdb> " : "   -> ");
                System.out.flush();
            }
            String line = in.readLine();
            if (line == null) { // end of input (Ctrl+D, or Ctrl+Z then Enter on Windows)
                System.out.println();
                break;
            }
            boolean wasWatching = stopWatching(); // any input ends the live view; VIEW starts a new one
            String trimmed = line.trim();
            if (pending.length() == 0) {
                if (trimmed.isEmpty()) {
                    if (wasWatching) System.out.println("Stopped watching.\n");
                    continue;
                }
                if (isExit(trimmed)) break;
                watchedBefore = wasWatching;
            } else if (trimmed.isEmpty()) {
                System.out.println("(The statement isn't finished: end it with ;)");
                continue;
            }
            pending.append(line).append('\n');

            List<String> statements = new ArrayList<>();
            for (int end; (end = pending.indexOf(";")) >= 0; pending.delete(0, end + 1)) {
                String s = pending.substring(0, end).trim();
                if (!s.isEmpty()) statements.add(s);
            }
            if (pending.toString().isBlank()) pending.setLength(0);
            if (statements.isEmpty()) continue;

            if (watchedBefore) System.out.println();
            for (int i = 0; i < statements.size(); i++) {
                String s = statements.get(i);
                if (isExit(s)) {
                    stopGenerator();
                    return;
                }
                boolean resume = i == 0 ? watchedBefore : stopWatching(); // the previous one may have started watching
                try {
                    execute(s);
                } catch (IllegalArgumentException e) {
                    System.out.println("Error: " + e.getMessage());
                    if (resume) resumeWatching(); // a failed statement changes nothing, so a typo doesn't end the live view
                }
            }
            if (!isWatching()) System.out.println();
        }
        stopGenerator();
    }

    private static boolean isExit(String s) {
        return s.matches("(?i)(exit|quit)\\s*;?");
    }

    private void execute(String statement) {
        String[] words = statement.split("\\s+");
        String rest = statement.substring(words[0].length());
        switch (words[0].toUpperCase(Locale.ROOT)) {
            case "GENERATION":
                if (words.length >= 2 && words[1].equalsIgnoreCase("START")) {
                    generate(statement);
                    return;
                }
                if (words.length == 2 && words[1].equalsIgnoreCase("STOP")) {
                    stopData();
                    return;
                }
                throw new IllegalArgumentException("GENERATION is followed by START or STOP. " + GENERATE_USAGE);
            case "SELECT":
                query(rest, false);
                return;
            case "ALSO":
                query(rest, true);
                return;
            case "VIEW":
            case "CHANGELOG":
                noArguments(words);
                requireData();
                synchronized (lock) {
                    watch(words[0].equalsIgnoreCase("CHANGELOG"));
                }
                return;
            case "STORAGE":
                noArguments(words);
                printStorage();
                return;
            case "HELP":
                noArguments(words);
                printHelp();
                return;
            case "WINDOW":
                throw new IllegalArgumentException("WINDOW; is now VIEW;");
            case "GENERATE":
                throw new IllegalArgumentException("GENERATE DATA is now GENERATION START, e.g. GENERATION START window=count size=20;");
            case "STOP":
                throw new IllegalArgumentException("STOP DATA is now GENERATION STOP; (Enter stops watching)");
            case "FILTER":
                throw new IllegalArgumentException("FILTER is now WHERE, e.g. SELECT * FROM LOCAL WHERE ticker = AAPL;");
            case "AGGREGATE":
                throw new IllegalArgumentException("Aggregates now go after SELECT, e.g. SELECT AVG(price), COUNT(*) FROM LOCAL;");
            case "WHERE":
            case "GROUP":
                throw new IllegalArgumentException("Start with SELECT for a new query or ALSO to add to the current one,"
                        + " e.g. ALSO " + statement + ";");
            default:
                if (QueryParser.AGGREGATES.contains(words[0].replaceAll("\\(.*", "").toUpperCase(Locale.ROOT))) {
                    throw new IllegalArgumentException("Put SELECT first, e.g. SELECT " + statement + ";");
                }
                throw new IllegalArgumentException("Unknown statement '" + words[0] + "'. Type HELP; to see the statements");
        }
    }

    // ---- GENERATION START / GENERATION STOP ----

    /** "GENERATION START window=count size=20 interval=400 events=100": labels in any order, spaces around = allowed. */
    private void generate(String line) {
        String[] words = line.replaceAll("\\s*=\\s*", "=").split("\\s+");
        if (words.length < 2 || !words[1].equalsIgnoreCase("START")) throw new IllegalArgumentException(GENERATE_USAGE);
        Map<String, String> params = new HashMap<>();
        for (int i = 2; i < words.length; i++) {
            String[] kv = words[i].split("=", 2);
            String label = kv[0].toLowerCase(Locale.ROOT);
            if (kv.length != 2 || label.isEmpty() || kv[1].isEmpty()) {
                throw new IllegalArgumentException("Parameters look like label=value, got '" + words[i] + "'. " + GENERATE_USAGE);
            }
            if (!GENERATE_LABELS.contains(label)) {
                throw new IllegalArgumentException("Unknown parameter '" + kv[0] + "'. Expected window, size, interval or events");
            }
            if (params.put(label, kv[1]) != null) throw new IllegalArgumentException(label + " is given twice");
        }
        if (!params.containsKey("window") || !params.containsKey("size")) {
            throw new IllegalArgumentException("GENERATION START needs window and size. " + GENERATE_USAGE);
        }
        if (isRunning()) {
            throw new IllegalArgumentException("Already generating. GENERATION STOP; first to start over");
        }
        long size = wholeNumber(params, "size", 0);
        long intervalMs = wholeNumber(params, "interval", 400);
        long numEvents = wholeNumber(params, "events", 0); // 0 = until GENERATION STOP
        if (size <= 0 || size > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("size must be a positive whole number, got " + size);
        }
        if (intervalMs < 0 || numEvents < 0) {
            throw new IllegalArgumentException("interval and events can't be negative");
        }
        boolean preload = onOff(params, "preload", true);
        Supplier<Window> factory;
        switch (params.get("window").toLowerCase(Locale.ROOT)) {
            case "count": factory = () -> new CountWindow((int) size); break;
            case "time":  factory = () -> new TimeWindow(size * 1000L); break;
            default:
                throw new IllegalArgumentException("window must be count or time, got '" + params.get("window") + "'");
        }
        Window window = factory.get();

        // Simulated clock advances intervalMs/2 .. 2*intervalMs per event, roughly tracking real time.
        // It starts no earlier than the newest stored trade, so the store's log never goes back in time.
        FinancialDataGenerator source = new FinancialDataGenerator(Math.max(System.currentTimeMillis(), store.lastTimestamp()),
                Math.max(1, intervalMs / 2), Math.max(2, intervalMs * 2));

        // preload: the run picks up where the stored log ends, with the window already holding the newest
        // stored trades and each symbol's price continuing from its last stored one. A one-off read of at
        // most <size> trades (plus PRICE_LOOKBACK for the prices); from then on the window is in memory only.
        List<DataPoint> history = List.of();
        if (preload) {
            try {
                history = recentTrades(window instanceof TimeWindow, size);
                source.startPricesAt(lastPrices());
            } catch (RuntimeException e) {
                System.out.println("Storage error while loading the window: " + reason(e) + ". Starting empty.");
                history = List.of();
            }
        }
        synchronized (lock) {
            all = new StreamEngine(window);
            for (DataPoint p : history) all.processUpdate(p);
            newWindow = factory;
            windowLabel = window instanceof TimeWindow ? "last " + size + "s" : "last " + Table.count(size, "trade");
            setQuery(Filter.ACCEPT_ALL, List.of(), null, all.getWindow().contents());
            generated = 0;
            running = true;
        }
        lastWasDisk = false;
        stopRequested = false;
        generator = new Thread(() -> produce(source, intervalMs, numEvents), "generator");
        generator.setDaemon(true); // don't keep the JVM alive after EXIT
        generator.start();

        System.out.println("Generating into a " + (window instanceof TimeWindow ? size + "s time" : size + "-trade count")
                + " window, ~1 trade every " + intervalMs + " ms" + (numEvents == 0 ? "" : ", " + numEvents + " total")
                + (history.isEmpty() ? "." : "; loaded " + Table.count(history.size(), "stored trade") + "."));
    }

    private static boolean onOff(Map<String, String> params, String label, boolean ifMissing) {
        String v = params.get(label);
        if (v == null) return ifMissing;
        switch (v.toLowerCase(Locale.ROOT)) {
            case "on":  return true;
            case "off": return false;
            default: throw new IllegalArgumentException(label + " must be on or off, got '" + v + "'");
        }
    }

    /**
     * The stored trades a new window of this kind would hold if it had seen
     * the whole log: the last {@code size} trades, or those within {@code size}
     * seconds of the newest one. Oldest first.
     */
    private List<DataPoint> recentTrades(boolean timeWindow, long size) {
        List<DataPoint> out = new ArrayList<>();
        long total = store.nextSeq();
        if (total == 0) return out;
        long newest = store.lastTimestamp();
        try (RecordCursor c = timeWindow ? store.scan(newest - size * 1000L, newest)
                                         : store.scanFromSeq(Math.max(0, total - size))) {
            while (c.hasNext()) out.add(c.next());
        }
        return out;
    }

    /** Each symbol's newest price among the last PRICE_LOOKBACK stored trades. */
    private Map<String, Double> lastPrices() {
        Map<String, Double> out = new HashMap<>();
        try (RecordCursor c = store.scanFromSeq(Math.max(0, store.nextSeq() - PRICE_LOOKBACK))) {
            while (c.hasNext()) {
                DataPoint p = c.next();
                out.put(p.getSymbol(), p.getPrice());
            }
        }
        return out;
    }

    private static long wholeNumber(Map<String, String> params, String label, long ifMissing) {
        String v = params.get(label);
        if (v == null) return ifMissing;
        try {
            return Long.parseLong(v);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(label + " must be a whole number, got '" + v + "'");
        }
    }

    /**
     * Generator thread: stores each trade, then feeds it to both engines,
     * until GENERATION STOP, EXIT, numEvents or a storage error.
     */
    private void produce(FinancialDataGenerator source, long intervalMs, long numEvents) {
        for (long i = 0; numEvents == 0 || i < numEvents; i++) {
            DataPoint dp = source.next();
            try {
                store.append(dp); // outside the lock: an fsync must not hold up the prompt
            } catch (IOException | RuntimeException e) {
                synchronized (lock) { // the engines never see a trade the store refused
                    running = false;
                    if (watching) {
                        query.setOnUpdate(null);
                        watching = false;
                        closeLiveTable();
                    }
                    System.out.print("\nStorage error: " + reason(e) + ". Generator stopped.\n\ntsdb> ");
                    System.out.flush();
                }
                return;
            }
            synchronized (lock) {
                all.processUpdate(dp);
                query.processUpdate(dp); // prints the update if watching
                generated++;
            }
            if (!pause(intervalMs)) {
                synchronized (lock) {
                    running = false;
                }
                return; // GENERATION STOP or EXIT
            }
        }
        syncStore(); // the run is over, so nothing else would trigger the next fsync
        synchronized (lock) {
            running = false;
            if (watching) { // nothing will change any more, so hand the prompt back
                query.setOnUpdate(null);
                watching = false;
                if (!changelog && snapshotDue) printSnapshot();
                closeLiveTable();
                System.out.print("\nGenerator finished (" + generated + " trades).\n\ntsdb> ");
                System.out.flush();
            }
        }
    }

    private void stopData() {
        if (!isRunning()) {
            throw new IllegalArgumentException("The generator isn't running");
        }
        stopGenerator();
        syncStore();
        System.out.println("Generator stopped (" + generated + " trades).");
    }

    /**
     * Asks the generator to stop and waits for it. A flag and notify, never
     * interrupt(): interrupting a thread inside the store's file I/O would
     * close the store's files. Never called with lock held, since the
     * generator needs lock to finish its current trade.
     */
    private void stopGenerator() {
        if (generator == null) return;
        synchronized (pause) {
            stopRequested = true;
            pause.notifyAll();
        }
        joinGenerator();
    }

    /**
     * Waits for the generator thread to end. Nothing interrupts the prompt
     * thread; if something did, re-setting its interrupt flag would make the
     * next store call fail, so keep waiting instead.
     */
    private void joinGenerator() {
        while (generator.isAlive()) {
            try {
                generator.join();
            } catch (InterruptedException e) {
                // see above: deliberately not restored
            }
        }
    }

    /**
     * Sleeps intervalMs between trades, waking early if stopGenerator asks.
     * Loops against a deadline because wait() can wake up spuriously.
     * Returns false if the generator should stop.
     */
    private boolean pause(long intervalMs) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(intervalMs);
        synchronized (pause) {
            while (!stopRequested) {
                long left = deadline - System.nanoTime();
                if (left <= 0) return true;
                try {
                    TimeUnit.NANOSECONDS.timedWait(pause, left);
                } catch (InterruptedException e) {
                    return false; // nothing interrupts this thread; if something does, stop
                }
            }
            return false;
        }
    }

    // ---- Storage: STORAGE ----

    private void printStorage() {
        StoreStats s;
        try {
            s = store.stats();
        } catch (RuntimeException e) {
            System.out.println("Storage error: " + reason(e));
            return;
        }
        System.out.println("Storage in " + s.dataDir().toAbsolutePath() + ":");
        System.out.println("  records:   " + s.totalRecords()
                + (s.totalRecords() == 0 ? "" : " (seq 0.." + (s.totalRecords() - 1) + ")"));
        System.out.println("  segments:  " + s.segmentCount() + ", " + s.bytesOnDisk() + " byte(s) on disk");
        System.out.println("  buffered:  " + s.bufferedRecords() + " record(s) not yet written to the OS");
        System.out.println("  fsynced:   " + s.syncedRecords() + " record(s)");
        System.out.println("  newest:    " + (s.totalRecords() == 0 ? "(empty)" : DiskQuery.time(s.lastTimestamp())));
        if (s.recoveredTornBytes() > 0) {
            System.out.println("  recovered: " + s.recoveredTornBytes() + " torn byte(s) moved aside at startup");
        }
    }

    /** fsync the store; a failure is reported in one line rather than thrown. */
    private void syncStore() {
        try {
            store.sync();
        } catch (IOException | RuntimeException e) {
            System.out.println("Storage error: " + reason(e) + ". The last trades may not be on disk.");
        }
    }

    /** On the way out: sync, then close. Always releases the data directory, and never throws. */
    private void closeStore() {
        try {
            store.sync();
        } catch (IOException | RuntimeException e) {
            System.out.println("Storage error: " + reason(e) + ". The last trades may not be on disk.");
            try {
                store.close(); // still releases the files and the directory lock
            } catch (IOException | RuntimeException again) {
                // the same failure; already reported
            }
            return;
        }
        try {
            store.close();
        } catch (IOException | RuntimeException e) {
            System.out.println("Storage error while closing: " + reason(e));
        }
    }

    /**
     * An exception's message, prefixed by its type where the message alone
     * says nothing: a FileSystemException's message is just the file name,
     * and some (ClosedChannelException) have none.
     */
    private static String reason(Exception e) {
        String type = e.getClass().getSimpleName();
        if (e.getMessage() == null) return type;
        return e instanceof java.nio.file.FileSystemException ? type + ": " + e.getMessage() : e.getMessage();
    }

    // ---- Queries: SELECT ... and ALSO ... ----

    /**
     * SELECT starts a new query: FROM LOCAL over everything in the live
     * window, FROM DISK over the stored log. ALSO adds to the last
     * one (its filter AND the new condition, its aggregates plus the new
     * ones): a live query over the trades it holds, a disk query by scanning
     * again. Everything is parsed before anything changes, so a typo has no
     * effect.
     */
    private void query(String rest, boolean also) {
        QueryParser.Clauses c = QueryParser.parseClauses(rest, also);
        if (also ? lastWasDisk : c.source == QueryParser.Source.DISK) {
            DiskQuery q = also ? diskQuery.also(c) : DiskQuery.of(c);
            if (also) System.out.println("Now: " + q.describe());
            if (runDisk(q)) {
                diskQuery = q;
                lastWasDisk = true;
            }
            return;
        }
        if (c.limit != null) {
            throw new IllegalArgumentException("LIMIT applies to FROM DISK queries; the live window's size is its limit");
        }
        requireData();
        synchronized (lock) {
            if (also) {
                Filter filter = c.where == null ? query.getFilter() : QueryParser.and(query.getFilter(), c.where);
                List<Supplier<Aggregator>> aggs = new ArrayList<>(queryAggs);
                if (c.select != null) aggs.addAll(c.select);
                GroupKey by = c.groupBy != null ? c.groupBy : queryGroupBy;
                requireAggregatesFor(by, aggs);
                List<DataPoint> current = query.getWindow().contents();
                setQuery(filter, aggs, by, current);
                System.out.println("Now: " + describeQuery());
                System.out.println(query.getWindow().size() + " of " + Table.count(current.size(), "trade") + " match. VIEW; to watch.");
            } else {
                requireAggregatesFor(c.groupBy, c.select);
                List<DataPoint> window = all.getWindow().contents();
                setQuery(c.where == null ? Filter.ACCEPT_ALL : c.where, c.select, c.groupBy, window);
                System.out.println(query.getWindow().size() + " of " + Table.count(window.size(), "trade") + " match. VIEW; to watch.");
            }
        }
        lastWasDisk = false;
    }

    /**
     * Runs a FROM DISK query and prints its result. Not under lock: the scan
     * reads a snapshot of the store, so the generator keeps appending while it
     * runs. Returns false (after printing the error) if the store failed.
     */
    private boolean runDisk(DiskQuery q) {
        DiskQuery.Result r;
        try {
            r = q.run(store);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (RuntimeException e) {
            System.out.println("Storage error: " + reason(e));
            return false;
        }
        q.print(r, System.out);
        return true;
    }

    private static void requireAggregatesFor(GroupKey groupBy, List<Supplier<Aggregator>> aggs) {
        if (groupBy != null && aggs.isEmpty()) {
            throw new IllegalArgumentException("GROUP BY needs aggregates, e.g. SELECT AVG(price), COUNT(*) FROM LOCAL GROUP BY ticker;");
        }
    }

    /**
     * Swaps in a query engine with this filter and fresh aggregators (grouped
     * by {@code groupBy} if it isn't null), primed with {@code points} (oldest
     * first). Caller holds lock.
     */
    private void setQuery(Filter filter, List<Supplier<Aggregator>> aggs, GroupKey groupBy,
                          List<DataPoint> points) {
        List<Aggregator> fresh = new ArrayList<>();
        for (Supplier<Aggregator> a : QueryParser.grouped(aggs, groupBy)) fresh.add(a.get());
        query = new StreamEngine(newWindow.get(), filter, fresh);
        for (DataPoint p : points) query.processUpdate(p);
        queryAggs = aggs;
        queryGroupBy = groupBy;
    }

    // ---- Watching ----

    /**
     * The live views, until Enter or the next statement. Caller holds lock.
     * <ul>
     *   <li>VIEW: the query's full current result as a table, reprinted
     *       whenever it changes, at most once a second.</li>
     *   <li>CHANGELOG: one table that gains a row per change: each new trade,
     *       or each aggregate (or group) whose value changed.</li>
     * </ul>
     * With the generator stopped, both print the result once.
     */
    private void watch(boolean changes) {
        changelog = changes;
        boolean live = running;
        String label = query.getFilter() == Filter.ACCEPT_ALL ? windowLabel // a filtered count window keeps matching trades only
                                                             : windowLabel.replace(" trade", " matching trade");
        System.out.println((changes ? "Changes over the " : "Current state of the ") + label
                + (live ? " (Enter to stop):" : " (generator stopped):"));
        if (changes) {
            openLiveTable();
            printResult(false);
            if (!live) closeLiveTable();
        } else {
            lastSnapshot = null;
            printSnapshot();
        }
        if (live) startWatching();
    }

    /** Caller holds lock. */
    private void startWatching() {
        query.setOnUpdate(w -> {
            if (changelog) printResult(true);
            else snapshotSoon();
        });
        watching = true;
    }

    /** Picks the live view back up after a statement that failed. */
    private void resumeWatching() {
        synchronized (lock) {
            if (!running) return;
            System.out.println("Still watching (Enter to stop):");
            if (changelog) openLiveTable();
            startWatching();
        }
    }

    /** VIEW: prints a snapshot if the last one is at least a second old; otherwise remembers that one is due. Caller holds lock. */
    private void snapshotSoon() {
        if (System.nanoTime() - lastSnapshotNanos >= 1_000_000_000L) printSnapshot();
        else snapshotDue = true;
    }

    /**
     * VIEW: the live query's whole result as one table, under the time of
     * the newest trade: the window's trades (SELECT *), one row of
     * aggregates, or one row per group. Skipped if nothing changed since
     * the last one. Caller holds lock.
     */
    private void printSnapshot() {
        snapshotDue = false;
        lastSnapshotNanos = System.nanoTime();
        List<DataPoint> contents = query.getWindow().contents();
        List<Aggregator> aggs = query.getAggregators();
        List<String> headers = new ArrayList<>();
        List<List<String>> rows = new ArrayList<>();
        boolean[] right;
        if (aggs.isEmpty()) {
            headers.addAll(List.of("time", "ticker", "side", "price", "qty"));
            right = new boolean[] {false, false, false, true, true};
            for (DataPoint p : contents) {
                rows.add(List.of(DataPoint.formatTimestamp(p.getTimestampMillis()), p.getSymbol(), p.getSide().name(),
                        String.format("%.2f", p.getPrice()), String.valueOf(p.getQuantity())));
            }
        } else if (!(aggs.get(0) instanceof GroupByAggregator)) {
            List<String> row = new ArrayList<>();
            for (Aggregator a : aggs) {
                headers.add(a.describe());
                row.add(fmt(a.result()));
            }
            rows.add(row);
            right = new boolean[headers.size()];
            Arrays.fill(right, true);
        } else {
            headers.add(queryGroupBy.label());
            Map<String, List<String>> groups = new TreeMap<>();
            for (Aggregator a : aggs) {
                headers.add(((GroupByAggregator) a).innerLabel());
                ((GroupByAggregator) a).results().forEach((group, v) ->
                        groups.computeIfAbsent(group, k -> new ArrayList<>()).add(fmt(v)));
            }
            groups.forEach((k, v) -> {
                List<String> row = new ArrayList<>();
                row.add(k);
                row.addAll(v);
                rows.add(row);
            });
            right = new boolean[headers.size()];
            Arrays.fill(right, true);
            right[0] = false;
        }

        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        PrintStream table = new PrintStream(buf, true);
        if (rows.isEmpty()) table.println("(no trades in the window)");
        else Table.fit(headers, right, rows).print(table, rows);
        String text = buf.toString();
        if (text.equals(lastSnapshot)) return;
        lastSnapshot = text;
        DataPoint newest = contents.isEmpty() ? null : contents.get(contents.size() - 1);
        System.out.println();
        System.out.println(newest == null ? "-" : DataPoint.formatTimestamp(newest.getTimestampMillis()));
        System.out.print(text);
    }

    private boolean isWatching() {
        synchronized (lock) {
            return watching;
        }
    }

    private boolean isRunning() {
        synchronized (lock) {
            return running;
        }
    }

    /** Ends the live view, if there is one, closing its table; returns whether there was one. */
    private boolean stopWatching() {
        synchronized (lock) {
            boolean was = watching;
            if (query != null) query.setOnUpdate(null);
            watching = false;
            if (was) closeLiveTable();
            return was;
        }
    }

    // ---- Output ----

    /** The live query as a statement, e.g. "SELECT AVG(price), COUNT(*) FROM LOCAL WHERE ticker=NVDA GROUP BY side". Caller holds lock. */
    private String describeQuery() {
        StringBuilder sb = new StringBuilder(QueryParser.describeSelect(queryAggs)).append(" FROM LOCAL");
        Filter f = query.getFilter();
        if (f != Filter.ACCEPT_ALL) sb.append(" WHERE ").append(f.describe());
        if (queryGroupBy != null) sb.append(" GROUP BY ").append(queryGroupBy.label());
        return sb.toString();
    }

    /**
     * Prints the header of the live view's table. Its columns depend on the
     * query: the trades (SELECT *), the time and each aggregate, or the time,
     * the group and each aggregate. Widths are fixed up front, since rows
     * arrive one at a time. Caller holds lock.
     */
    private void openLiveTable() {
        List<String> headers = new ArrayList<>();
        List<Integer> widths = new ArrayList<>();
        List<Boolean> right = new ArrayList<>();
        headers.add("time");
        widths.add(12);
        right.add(false);
        if (queryAggs.isEmpty()) {
            for (String h : List.of("ticker", "side", "price", "qty")) headers.add(h);
            widths.addAll(List.of(6, 4, 9, 4));
            right.addAll(List.of(false, false, true, true));
        } else {
            if (queryGroupBy != null) {
                headers.add(queryGroupBy.label());
                widths.add(queryGroupBy.width());
                right.add(false);
            }
            for (Supplier<Aggregator> a : queryAggs) {
                headers.add(a.get().describe());
                widths.add(9);
                right.add(true);
            }
        }
        int[] w = new int[widths.size()];
        boolean[] r = new boolean[right.size()];
        for (int i = 0; i < w.length; i++) {
            w[i] = widths.get(i);
            r[i] = right.get(i);
        }
        liveTable = Table.fixed(headers, r, w);
        liveTable.printHeader(System.out);
        lastValues = null;
        lastGroups = new HashMap<>();
    }

    /** Prints the live table's bottom border, if it is open. Caller holds lock. */
    private void closeLiveTable() {
        if (liveTable == null) return;
        System.out.println(liveTable.border());
        liveTable = null;
    }

    /**
     * Rows for the live view's table. Without aggregates: the whole window,
     * or on an {@code update} just the trade that came in. With aggregates:
     * one row of values, or with GROUP BY one row per group; on an update
     * only the rows whose values changed (a group that emptied shows "-").
     * Caller holds lock.
     */
    private void printResult(boolean update) {
        List<DataPoint> contents = query.getWindow().contents();
        DataPoint newest = contents.isEmpty() ? null : contents.get(contents.size() - 1); // the newest point is last
        String time = newest == null ? "-" : DataPoint.formatTimestamp(newest.getTimestampMillis());
        List<Aggregator> aggs = query.getAggregators();
        if (aggs.isEmpty()) {
            for (DataPoint p : update ? List.of(newest) : contents) {
                System.out.println(liveTable.row(List.of(DataPoint.formatTimestamp(p.getTimestampMillis()), p.getSymbol(),
                        p.getSide().name(), String.format("%.2f", p.getPrice()), String.valueOf(p.getQuantity()))));
            }
            return;
        }

        if (!(aggs.get(0) instanceof GroupByAggregator)) { // GROUP BY applies to every aggregate in the list
            List<String> cells = new ArrayList<>();
            for (Aggregator a : aggs) cells.add(fmt(a.result()));
            String text = String.join(" ", cells);
            if (update && text.equals(lastValues)) return;
            lastValues = text;
            List<String> row = new ArrayList<>();
            row.add(time);
            row.addAll(cells);
            System.out.println(liveTable.row(row));
            return;
        }

        Map<String, List<String>> groups = new TreeMap<>();
        for (Aggregator a : aggs) {
            ((GroupByAggregator) a).results().forEach((group, v) ->
                    groups.computeIfAbsent(group, k -> new ArrayList<>()).add(fmt(v)));
        }
        for (Map.Entry<String, List<String>> e : groups.entrySet()) {
            String text = String.join(" ", e.getValue());
            if (text.equals(lastGroups.get(e.getKey()))) continue;
            List<String> row = new ArrayList<>(List.of(time, e.getKey()));
            row.addAll(e.getValue());
            System.out.println(liveTable.row(row));
        }
        for (String gone : lastGroups.keySet()) {
            if (groups.containsKey(gone)) continue;
            List<String> row = new ArrayList<>(List.of(time, gone));
            for (int i = 0; i < aggs.size(); i++) row.add("-");
            System.out.println(liveTable.row(row));
        }
        lastGroups = new HashMap<>();
        groups.forEach((k, v) -> lastGroups.put(k, String.join(" ", v)));
    }

    /** Whole numbers without decimals; the 1e15 cap keeps the long cast exact. */
    static String fmt(double v) {
        return v == Math.rint(v) && Math.abs(v) < 1e15 ? String.valueOf((long) v) : String.format("%.2f", v);
    }

    private void requireData() {
        if (all == null) {
            throw new IllegalArgumentException("Nothing is in LOCAL until GENERATION START, e.g."
                    + " GENERATION START window=count size=20; Stored trades work now: SELECT COUNT(*) FROM DISK;");
        }
    }

    private static void noArguments(String[] words) {
        if (words.length > 1) {
            throw new IllegalArgumentException(words[0].toUpperCase(Locale.ROOT) + " takes no arguments");
        }
    }

    private static void printHelp() {
        System.out.println("Statements end with ; and can span several lines. Keywords are case-insensitive.");
        System.out.println("  GENERATION START window=<count|time> size=<n> [interval=<ms>] [events=<n>] [preload=on|off];");
        System.out.println("      Start generating trades. count keeps the last <size> trades, time the last <size> seconds.");
        System.out.println("      interval: ms between trades (default 400). events: how many (default: until GENERATION STOP).");
        System.out.println("      preload: start the window with the newest stored trades (default on).");
        System.out.println("  SELECT * | <aggregates> FROM LOCAL | FROM DISK [<range>]");
        System.out.println("         [WHERE <condition>] [GROUP BY <group>] [LIMIT <n>];");
        System.out.println("      LOCAL is the live window (VIEW; watches it). DISK scans the stored trades once.");
        System.out.println("      aggregates: AVG(f), SUM(f), MIN(f), MAX(f), OPEN(f), CLOSE(f) with f = price or qty;");
        System.out.println("                  COUNT(*). OPEN/CLOSE are the first/last trade's value.");
        System.out.println("      condition:  <field> <op> <value>, joined with AND / OR. fields: ticker, side, price, qty;");
        System.out.println("                  ops: = != > < >= <=");
        System.out.println("      range:      LAST 10m | SINCE 12:00 | BETWEEN '2026-11-20 12:00' AND 12:30   (DISK only)");
        System.out.println("      group:      ticker, side and/or BUCKET(<duration>), separated by commas");
        System.out.println("      LIMIT:      rows printed (DISK only, default 100)");
        System.out.println("      e.g. SELECT AVG(price), COUNT(*) FROM LOCAL WHERE ticker = AAPL GROUP BY side;");
        System.out.println("           SELECT OPEN(price), MAX(price), MIN(price), CLOSE(price) FROM DISK LAST 1h");
        System.out.println("             WHERE ticker = NVDA GROUP BY BUCKET(1m);");
        System.out.println("  ALSO [SELECT <aggregates>] [WHERE <condition>] [GROUP BY <group>] [LIMIT <n>];");
        System.out.println("      Add to the last query: WHERE narrows it, SELECT adds aggregates, GROUP BY / LIMIT replace.");
        System.out.println("  VIEW;            Watch the live query's full current result (refreshed up to once a second).");
        System.out.println("  CHANGELOG;       Watch it as a log instead: one row per new trade or changed value.");
        System.out.println("                   Enter stops either.");
        System.out.println("  GENERATION STOP; Stop the generator.");
        System.out.println("  STORAGE;         Show what is stored on disk (--data-dir, default data).");
        System.out.println("  HELP;  EXIT");
        System.out.println("Tickers: " + String.join(", ", FinancialDataGenerator.SYMBOLS));
    }
}
