package com.tsdb;

import com.tsdb.storage.DiskStore;
import com.tsdb.storage.RecordCursor;
import com.tsdb.storage.StoreStats;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Locale;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Interactive shell: start the data generator, then query its live window,
 * or the trades stored on disk, from the same terminal while it keeps
 * running in the background.
 *
 * Every statement ends with a semicolon and may span several lines; the
 * prompt changes to "->" while a statement is unfinished. There are two
 * kinds of query, picked by FROM:
 * <ul>
 *   <li>FROM WINDOW (the default): a standing query over the live window, in
 *       memory. It only defines what to look at; WINDOW watches it live (the
 *       matching trades, or an aggregate line whenever a value changes) until
 *       Enter (an empty line) or the next statement.</li>
 *   <li>FROM DISK [LAST d | SINCE t | BETWEEN t1 AND t2]: a one-off scan of
 *       the stored log (see {@link DiskQuery}), printed once.</li>
 * </ul>
 * The live path never reads the disk, so the store's speed never slows it;
 * the disk is only read by FROM DISK, STORAGE and, once, by
 * GENERATE DATA when it fills the new window from the log.
 *
 * Statements (keywords are case-insensitive; the clause grammar is in {@link QueryParser}):
 * <pre>
 *   GENERATE DATA window=&lt;count|time&gt; size=&lt;n&gt; [interval=&lt;ms&gt;] [events=&lt;n&gt;] [preload=on|off];
 *                         start generating trades in the background (labels in any order)
 *   SELECT * | aggregates [FROM WINDOW | FROM DISK [range]] [WHERE condition]
 *          [GROUP BY symbol|side|BUCKET(d), ...] [LIMIT n];
 *                         a new query. Aggregates are AVERAGE | SUM | MIN | MAX | OPEN | CLOSE
 *                         [price|qty] and COUNT, price by default, separated by commas
 *   ALSO [SELECT aggregates] [WHERE condition] [GROUP BY ...] [LIMIT n];
 *                         add to the last query (live or disk): its filter AND condition,
 *                         plus the new aggregates; GROUP BY and LIMIT replace
 *   WINDOW;               watch the live query
 *   (Enter)               stop watching; the generator keeps running
 *   STOP DATA;            stop the generator; the window can still be queried
 *   STORAGE;              the disk store's record and segment counts
 *   HELP;  EXIT
 * </pre>
 * The condition uses the FilterParser syntax (ticker = AAPL, price < 200,
 * side = BUY, joined with AND / OR); ticker is another name for symbol.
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
            "Usage: GENERATE DATA window=<count|time> size=<n> [interval=<ms>] [events=<n>] [preload=on|off];";
    private static final int PRICE_LOOKBACK = 10_000; // stored trades read to find each symbol's last price

    private final DiskStore store;            // every trade, appended before the engines see it; thread-safe itself
    private final Object pause = new Object(); // the generator waits on it between trades; stopGenerator notifies it
    private volatile boolean stopRequested;    // STOP DATA / EXIT: the generator ends after its current trade

    // The lock guards every field below except generator: the generator thread feeds trades and
    // prints live updates, the prompt thread swaps queries. Holding it while printing keeps a
    // statement's output in one piece.
    private final Object lock = new Object();
    private StreamEngine all;                 // every trade, no filter; null until GENERATE DATA
    private StreamEngine query;               // the same trades through the current query's filter and aggregators
    private List<Supplier<Aggregator>> queryAggs = List.of(); // the query's aggregates, before GROUP BY
    private GroupKey queryGroupBy;            // the query's GROUP BY; null if none
    private Supplier<Window> newWindow;       // empty window of the same type and size, for rebuilding the query
    private boolean watching;                 // the query's result is printed after every change
    private String lastValues;                // the aggregate values printed last, so unchanged ones aren't repeated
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
        System.out.println("Storage: " + dataDir + " (" + s.totalRecords() + " record(s) in " + s.segmentCount()
                + " segment(s)" + (s.recoveredTornBytes() > 0 ? "; recovered " + s.recoveredTornBytes() + " torn byte(s)" : "")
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
        System.out.println("End every statement with ; (it can span several lines). Start with e.g.\n"
                + "GENERATE DATA window=count size=20;  HELP; lists every statement, EXIT quits.\n");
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
            boolean wasWatching = stopWatching(); // any input ends the live view; WINDOW starts a new one
            String trimmed = line.trim();
            if (pending.length() == 0) {
                if (trimmed.isEmpty()) {
                    if (wasWatching) System.out.println("Stopped watching. The generator keeps running; STOP DATA; stops it.\n");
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
            case "GENERATE":
                generate(statement);
                return;
            case "SELECT":
                query(rest, false);
                return;
            case "ALSO":
                query(rest, true);
                return;
            case "WINDOW":
                noArguments(words);
                requireData();
                if (lastWasDisk) {
                    System.out.println("(FROM DISK queries print once; WINDOW; watches the live query.)");
                }
                synchronized (lock) {
                    watch();
                }
                return;
            case "STOP":
                if (words.length != 2 || !words[1].equalsIgnoreCase("DATA")) {
                    throw new IllegalArgumentException("STOP DATA; stops the generator; press Enter to stop watching");
                }
                stopData();
                return;
            case "STORAGE":
                noArguments(words);
                printStorage();
                return;
            case "HELP":
                noArguments(words);
                printHelp();
                return;
            case "FILTER":
                throw new IllegalArgumentException("FILTER is now WHERE: SELECT * WHERE ticker = AAPL; starts a query,"
                        + " ALSO WHERE price < 200; narrows it");
            case "AGGREGATE":
                throw new IllegalArgumentException("Aggregates now go after SELECT, e.g. SELECT AVERAGE, COUNT WHERE ticker = AAPL;");
            case "WHERE":
            case "GROUP":
                throw new IllegalArgumentException("Start with SELECT for a new query or ALSO to add to the current one,"
                        + " e.g. ALSO " + statement + ";");
            default:
                if (QueryParser.AGGREGATES.contains(words[0].replaceAll("[^A-Za-z]", "").toUpperCase(Locale.ROOT))) {
                    throw new IllegalArgumentException("Put SELECT first, e.g. SELECT " + statement + ";");
                }
                throw new IllegalArgumentException("Unknown statement '" + words[0] + "'. Type HELP; to see the statements");
        }
    }

    // ---- GENERATE DATA / STOP DATA ----

    /** "GENERATE DATA window=count size=20 interval=400 events=100": labels in any order, spaces around = allowed. */
    private void generate(String line) {
        String[] words = line.replaceAll("\\s*=\\s*", "=").split("\\s+");
        if (words.length < 2 || !words[1].equalsIgnoreCase("DATA")) throw new IllegalArgumentException(GENERATE_USAGE);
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
            throw new IllegalArgumentException("GENERATE DATA needs window and size. " + GENERATE_USAGE);
        }
        if (isRunning()) {
            throw new IllegalArgumentException("Already generating. STOP DATA; first to start over");
        }
        long size = wholeNumber(params, "size", 0);
        long intervalMs = wholeNumber(params, "interval", 400);
        long numEvents = wholeNumber(params, "events", 0); // 0 = until STOP DATA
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
            setQuery(Filter.ACCEPT_ALL, List.of(), null, all.getWindow().contents());
            generated = 0;
            running = true;
        }
        lastWasDisk = false;
        if (!history.isEmpty()) {
            System.out.println("Loaded the newest " + window.size() + " stored trade(s) into the window, up to "
                    + DiskQuery.time(history.get(history.size() - 1).getTimestampMillis()) + ". preload=off starts it empty.");
        }
        stopRequested = false;
        generator = new Thread(() -> produce(source, intervalMs, numEvents), "generator");
        generator.setDaemon(true); // don't keep the JVM alive after EXIT
        generator.start();

        System.out.println("Generating trades into a " + window.describe() + ", about one every " + intervalMs + " ms"
                + (numEvents == 0 ? " until STOP DATA." : ", " + numEvents + " in total.")
                + " The query starts as SELECT *; WINDOW; watches it.");
    }

    private static boolean onOff(Map<String, String> params, String label, boolean ifMissing) {
        String v = params.get(label);
        if (v == null) return ifMissing;
        switch (v.toLowerCase(Locale.ROOT)) {
            case "on": case "yes": case "true":  return true;
            case "off": case "no": case "false": return false;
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
     * until STOP DATA, EXIT, numEvents or a storage error.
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
                return; // STOP DATA or EXIT
            }
        }
        syncStore(); // the run is over, so nothing else would trigger the next fsync
        synchronized (lock) {
            running = false;
            if (watching) { // nothing will change any more, so hand the prompt back
                query.setOnUpdate(null);
                watching = false;
                System.out.print("\nThe generator finished after " + generated + " trade(s).\n\ntsdb> ");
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
        System.out.println("Stopped the generator after " + generated + " trade(s). The window can still be queried;"
                + " GENERATE DATA starts over.");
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
     * SELECT starts a new query: FROM WINDOW (the default) over everything in
     * the live window, FROM DISK over the stored log. ALSO adds to the last
     * one (its filter AND the new condition, its aggregates plus the new
     * ones): a live query over the trades it holds, a disk query by scanning
     * again. Everything is parsed before anything changes, so a typo has no
     * effect.
     */
    private void query(String rest, boolean also) {
        QueryParser.Clauses c = QueryParser.parseClauses(rest, also);
        if (also ? lastWasDisk : c.source == QueryParser.Source.DISK) {
            DiskQuery q = also ? diskQuery.also(c) : DiskQuery.of(c);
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
                System.out.println("Query is now " + describeQuery() + ": " + query.getWindow().size()
                        + " of " + current.size() + " trade(s) still match. WINDOW; watches it.");
            } else {
                requireAggregatesFor(c.groupBy, c.select);
                List<DataPoint> window = all.getWindow().contents();
                setQuery(c.where == null ? Filter.ACCEPT_ALL : c.where, c.select, c.groupBy, window);
                System.out.println("New query " + describeQuery() + ": " + query.getWindow().size()
                        + " of the " + window.size() + " trade(s) in the window match. WINDOW; watches it.");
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
            throw new IllegalArgumentException("GROUP BY needs aggregates, e.g. SELECT AVERAGE, COUNT GROUP BY symbol;");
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
     * Prints the query's result now and, while the generator runs, again as
     * its window changes, until Enter or the next statement. Caller holds lock.
     */
    private void watch() {
        boolean live = running;
        String when = query.getAggregators().isEmpty() ? "" : " A new line prints whenever a value changes.";
        System.out.println((live ? "Watching " : "Showing ") + describeQuery() + " over a " + query.getWindow().describe()
                + (live ? "." + when + " Press Enter to stop." : ". The generator is stopped, so this won't change."));
        printResult(false);
        if (live) startWatching();
    }

    /** Caller holds lock. */
    private void startWatching() {
        query.setOnUpdate(w -> printResult(true));
        watching = true;
    }

    /** Picks the live view back up after a statement that failed. */
    private void resumeWatching() {
        synchronized (lock) {
            if (!running) return;
            System.out.println("Still watching " + describeQuery() + ". Press Enter to stop.");
            startWatching();
        }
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

    /** Ends the live view, if there is one; returns whether there was. */
    private boolean stopWatching() {
        synchronized (lock) {
            boolean was = watching;
            if (query != null) query.setOnUpdate(null);
            watching = false;
            return was;
        }
    }

    // ---- Output ----

    /** The current query as a statement, e.g. "SELECT AVERAGE price, COUNT WHERE symbol=NVDA GROUP BY side". Caller holds lock. */
    private String describeQuery() {
        StringBuilder sb = new StringBuilder(QueryParser.describeSelect(queryAggs));
        Filter f = query.getFilter();
        if (f != Filter.ACCEPT_ALL) sb.append(" WHERE ").append(f.describe());
        if (queryGroupBy != null) sb.append(" GROUP BY ").append(queryGroupBy.label());
        return sb.toString();
    }

    /**
     * Without aggregates: the query's window, after the trade that just came
     * in (if {@code update}). With aggregates: the time of the newest trade
     * and every aggregate's value, on one line (with GROUP BY, one line per
     * aggregate listing each group's value); an update whose values didn't
     * change prints nothing. Caller holds lock.
     */
    private void printResult(boolean update) {
        List<DataPoint> contents = query.getWindow().contents();
        DataPoint newest = contents.isEmpty() ? null : contents.get(contents.size() - 1); // the newest point is last
        List<Aggregator> aggs = query.getAggregators();
        if (aggs.isEmpty()) {
            if (update) System.out.println("\nIncoming: " + newest);
            System.out.println("Window (" + contents.size() + " trade(s)):");
            for (DataPoint p : contents) System.out.println("  " + p);
            return;
        }

        StringBuilder values = new StringBuilder();
        if (aggs.get(0) instanceof GroupByAggregator) { // GROUP BY applies to every aggregate in the list
            for (Aggregator a : aggs) {
                StringJoiner groups = new StringJoiner("   ").setEmptyValue("(no trades)");
                ((GroupByAggregator) a).results().forEach((group, v) -> groups.add(group + " " + fmt(v)));
                values.append("\n      ").append(a.describe()).append(": ").append(groups);
            }
        } else {
            StringJoiner line = new StringJoiner("   ", "  ", "");
            for (Aggregator a : aggs) line.add(a.describe() + " = " + fmt(a.result()));
            values.append(line);
        }
        String text = values.toString();
        if (update && text.equals(lastValues)) return;
        lastValues = text;
        String time = newest == null ? "(empty)" : DataPoint.formatTimestamp(newest.getTimestampMillis());
        System.out.printf("  %-12s%s%n", time, text);
    }

    /** Whole numbers without decimals; the 1e15 cap keeps the long cast exact. */
    static String fmt(double v) {
        return v == Math.rint(v) && Math.abs(v) < 1e15 ? String.valueOf((long) v) : String.format("%.2f", v);
    }

    private void requireData() {
        if (all == null) {
            throw new IllegalArgumentException("The live window is empty until GENERATE DATA, e.g."
                    + " GENERATE DATA window=count size=20; Stored trades can be queried now with FROM DISK,"
                    + " e.g. SELECT COUNT FROM DISK;");
        }
    }

    private static void noArguments(String[] words) {
        if (words.length > 1) {
            throw new IllegalArgumentException(words[0].toUpperCase(Locale.ROOT) + " takes no arguments");
        }
    }

    private static void printHelp() {
        System.out.println("Statements (case-insensitive) end with ; and can span several lines.");
        System.out.println("  GENERATE DATA window=<count|time> size=<n> [interval=<ms>] [events=<n>] [preload=on|off];");
        System.out.println("                    Start generating trades in the background (labels in any order). The window");
        System.out.println("                    keeps the last <size> trades (count) or <size> seconds of trades (time).");
        System.out.println("                    About one trade every interval ms (default 400); events = how many trades,");
        System.out.println("                    0 or omitted = until STOP DATA. preload (default on) fills the window from");
        System.out.println("                    the stored trades first. e.g. GENERATE DATA window=count size=20;");
        System.out.println("  SELECT * | <aggregates> [FROM WINDOW | FROM DISK [<range>]] [WHERE <condition>]");
        System.out.println("         [GROUP BY <group>] [LIMIT <n>];");
        System.out.println("                    A new query. FROM WINDOW (the default) is the live window: WINDOW; watches");
        System.out.println("                    it. FROM DISK scans the stored trades once and prints the result.");
        System.out.println("                    * = the matching trades; aggregates are AVERAGE, SUM, MIN, MAX,");
        System.out.println("                    OPEN, CLOSE [field] and COUNT, separated by commas; field is price (default)");
        System.out.println("                    or qty. Conditions are <field> <op> <value> joined with AND / OR; fields:");
        System.out.println("                    ticker (or symbol), side, price, qty; ops: = != > < >= <=.");
        System.out.println("                    <range>: LAST 10m | SINCE 12:00 | BETWEEN '2026-11-20 12:00' AND 12:30");
        System.out.println("                             (durations ms s m h d; times 2026-11-20, 'yyyy-MM-dd HH:mm[:ss]',");
        System.out.println("                             HH:mm[:ss] today, now; LAST counts back from the newest stored trade)");
        System.out.println("                    <group>: symbol, side and/or BUCKET(<duration>), separated by commas");
        System.out.println("                    LIMIT: rows printed for FROM DISK (default 100). e.g.");
        System.out.println("                      SELECT AVERAGE, MAX qty, COUNT WHERE ticker = AAPL GROUP BY side;");
        System.out.println("                      SELECT COUNT, AVERAGE FROM DISK LAST 1h GROUP BY symbol;");
        System.out.println("                      SELECT OPEN, MAX, MIN, CLOSE FROM DISK WHERE ticker = NVDA");
        System.out.println("                        GROUP BY BUCKET(1m);");
        System.out.println("  ALSO [SELECT <aggregates>] [WHERE <condition>] [GROUP BY <group>] [LIMIT <n>];");
        System.out.println("                    Add to the last query (live or disk) instead of starting over: WHERE narrows");
        System.out.println("                    it (old condition AND new one), SELECT adds aggregates, GROUP BY regroups.");
        System.out.println("                    A disk query is scanned again. e.g. ALSO WHERE side = BUY;");
        System.out.println("  WINDOW;           Watch the live query: its trades, or a line whenever an aggregate changes.");
        System.out.println("  (Enter)           Stop watching. The generator keeps running.");
        System.out.println("  STOP DATA;        Stop the generator. The window can still be queried.");
        System.out.println("  STORAGE;          Every trade is also appended to disk (--data-dir, default data):");
        System.out.println("                    show how many are stored, in how many segments, how many are fsynced.");
        System.out.println("  HELP;  EXIT");
        System.out.println("Tickers: " + String.join(", ", FinancialDataGenerator.SYMBOLS));
    }
}
