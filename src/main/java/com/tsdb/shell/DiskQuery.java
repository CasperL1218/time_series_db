package com.tsdb.shell;

import com.tsdb.aggregate.Aggregator;
import com.tsdb.aggregate.GroupByAggregator;
import com.tsdb.aggregate.GroupKey;
import com.tsdb.data.DataPoint;
import com.tsdb.filter.Filter;
import com.tsdb.join.Join;
import com.tsdb.storage.DiskStore;
import com.tsdb.storage.RecordCursor;

import java.io.PrintStream;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * A query over a stored database: {@code SELECT ... FROM <database> [range]
 * [JOIN <table> ON <key>] [WHERE ...] [GROUP BY ...] [LIMIT n]}. Unlike a live query it doesn't
 * stand: run() scans the database's store once and returns the answer.
 *
 * It runs the same filter and aggregators as the live engine, through one
 * sequential scan. The time range is pushed down to the store, whose
 * scan(from, to) binary-searches for the start; the WHERE condition is
 * checked on each record in the range. A JOIN is an inner hash join against
 * a table in memory: one lookup per record, before WHERE, and a record with
 * no row in the table is left out and counted. Aggregators only ever see onInsert,
 * since nothing leaves a scan's "window". Memory stays constant for
 * aggregates (plus one entry per group); SELECT * keeps at most LIMIT rows.
 *
 * Immutable: ALSO makes a new DiskQuery with {@link #also}.
 */
public final class DiskQuery {

    /** Rows printed when no LIMIT is given: SELECT * trades, or GROUP BY groups. */
    public static final int DEFAULT_LIMIT = 100;

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    private final String database;                  // the name it reads, for describe(); the caller opens it
    private final QueryParser.TimeRange range;     // null = the whole log
    private final Join join;                        // null = no JOIN
    private final Filter filter;
    private final List<Supplier<Aggregator>> aggs; // before GROUP BY; empty = SELECT *
    private final GroupKey groupBy;                 // null = no GROUP BY
    private final Integer limit;                    // null = DEFAULT_LIMIT

    public DiskQuery(String database, QueryParser.TimeRange range, Join join, Filter filter,
                     List<Supplier<Aggregator>> aggs, GroupKey groupBy, Integer limit) {
        if (groupBy != null && aggs.isEmpty()) {
            throw new IllegalArgumentException("GROUP BY needs aggregates, e.g. SELECT AVG(price), COUNT(*) FROM "
                    + database + " GROUP BY ticker;");
        }
        this.database = database;
        this.range = range;
        this.join = join;
        this.filter = filter == null ? Filter.ACCEPT_ALL : filter;
        this.aggs = List.copyOf(aggs);
        this.groupBy = groupBy;
        this.limit = limit;
    }

    /** From a SELECT ... FROM <database> statement's clauses. */
    public static DiskQuery of(QueryParser.Clauses c) {
        return new DiskQuery(c.database, c.range, c.join, c.where, c.select, c.groupBy, c.limit);
    }

    /** The database it reads. */
    public String database() {
        return database;
    }

    /** The table it joins the trades to; null if it has no JOIN. */
    public Join join() {
        return join;
    }

    /**
     * ALSO: this query's filter AND the new condition, its aggregates plus the new ones; GROUP BY and LIMIT
     * replace. The database, range and join stay.
     */
    public DiskQuery also(QueryParser.Clauses c) {
        Filter f = c.where == null ? filter : QueryParser.and(filter, c.where);
        List<Supplier<Aggregator>> a = new ArrayList<>(aggs);
        if (c.select != null) a.addAll(c.select);
        return new DiskQuery(database, range, join, f, a, c.groupBy != null ? c.groupBy : groupBy, c.limit != null ? c.limit : limit);
    }

    public int limit() {
        return limit == null ? DEFAULT_LIMIT : limit;
    }

    /** As a statement, e.g. "SELECT COUNT(*) FROM main LAST 10m JOIN sectors ON ticker WHERE sector=Tech GROUP BY side". */
    public String describe() {
        StringBuilder sb = new StringBuilder(QueryParser.describeSelect(aggs)).append(" FROM ").append(database);
        if (range != null) sb.append(' ').append(range);
        if (join != null) sb.append(' ').append(join.describe());
        if (filter != Filter.ACCEPT_ALL) sb.append(" WHERE ").append(filter.describe());
        if (groupBy != null) sb.append(" GROUP BY ").append(groupBy.label());
        if (limit != null) sb.append(" LIMIT ").append(limit);
        return sb.toString();
    }

    /** One stored trade and its sequence number. */
    public record Row(long seq, DataPoint point) {}

    /** What a run found. */
    public static final class Result {
        public long scanned;        // records read from the range
        public long unmatched;      // of those, how many the JOIN left out: no row in its table
        public long matched;        // of the rest, how many passed WHERE (for SELECT *: until the limit was hit)
        public boolean truncated;   // SELECT *: more trades matched than LIMIT; the scan stopped there
        public boolean storeEmpty;  // nothing has ever been stored, so nothing was scanned
        public long from, to;       // the range actually scanned, inclusive
        public long elapsedNanos;
        public final List<Row> rows = new ArrayList<>();          // SELECT *
        public final List<Aggregator> aggregators = new ArrayList<>(); // otherwise, after the scan
    }

    /**
     * Scans the store once. Safe while the generator appends: a cursor sees
     * the records that existed when it was created. Storage failures are
     * thrown as unchecked exceptions (UncheckedIOException, CorruptRecordException).
     */
    public Result run(DiskStore store) {
        long start = System.nanoTime();
        Result r = new Result();
        for (Supplier<Aggregator> s : QueryParser.grouped(aggs, groupBy)) r.aggregators.add(s.get());

        long newest = store.lastTimestamp();
        if (store.nextSeq() == 0) {
            r.storeEmpty = true;
            r.elapsedNanos = System.nanoTime() - start;
            return r;
        }
        long[] span = range == null ? new long[] {Long.MIN_VALUE, Long.MAX_VALUE} : range.resolve(newest);
        r.from = span[0];
        r.to = span[1];

        int max = limit();
        try (RecordCursor c = range == null ? store.scanAll() : store.scan(span[0], span[1])) {
            while (c.hasNext()) {
                long seq = c.nextSeq();
                DataPoint p = c.next();
                r.scanned++;
                if (join != null && !join.matches(p)) { // inner join: before WHERE, whose joined columns need a row
                    r.unmatched++;
                    continue;
                }
                if (!filter.test(p)) continue;
                if (aggs.isEmpty()) {
                    if (r.rows.size() == max) {
                        r.truncated = true;
                        break;
                    }
                    r.rows.add(new Row(seq, p));
                    r.matched++;
                } else {
                    r.matched++;
                    for (Aggregator a : r.aggregators) a.onInsert(p);
                }
            }
        }
        r.elapsedNanos = System.nanoTime() - start;
        return r;
    }

    /**
     * Prints a run's result as a table (the trades, one row of aggregates, or
     * one row per group) and then one short line: how many rows, how many
     * trades matched, how long the scan took, whether LIMIT cut anything, and
     * how many trades a JOIN left out. SELECT * with a JOIN shows the table's
     * other columns after the trade's own.
     */
    public void print(Result r, PrintStream out) {
        if (r.storeEmpty) {
            out.println("No trades stored yet.");
            return;
        }
        String ms = String.format("%.0f ms", r.elapsedNanos / 1e6);
        if (aggs.isEmpty()) {
            List<String> headers = new ArrayList<>(TRADE_HEADERS);
            List<String> joined = joinedColumns();
            headers.addAll(joined);
            boolean[] right = Arrays.copyOf(TRADE_RIGHT, headers.size()); // the joined columns are text
            List<List<String>> rows = new ArrayList<>();
            for (Row row : r.rows) {
                List<String> cells = new ArrayList<>(tradeCells(row));
                for (String column : joined) cells.add(join.column(row.point(), column));
                rows.add(cells);
            }
            if (!rows.isEmpty()) Table.fit(headers, right, rows).print(out, rows);
            out.println(Table.count(rows.size(), "row") + (r.truncated ? ", more match (raise LIMIT)" : "")
                    + ", " + ms + unmatchedNote(r));
            return;
        }

        List<String> headers = new ArrayList<>();
        List<List<String>> rows = new ArrayList<>();
        int hidden = 0;
        if (groupBy == null) {
            List<String> row = new ArrayList<>();
            for (Aggregator a : r.aggregators) {
                headers.add(a.describe());
                row.add(Table.fmt(a.result()));
            }
            rows.add(row);
        } else {
            headers.add(groupBy.label());
            SortedMap<String, List<String>> groups = new TreeMap<>();
            for (Aggregator a : r.aggregators) { // every aggregator saw the same trades, so they share groups
                GroupByAggregator g = (GroupByAggregator) a;
                headers.add(g.innerLabel());
                for (Map.Entry<String, Double> e : g.results().entrySet()) {
                    groups.computeIfAbsent(e.getKey(), k -> new ArrayList<>()).add(Table.fmt(e.getValue()));
                }
            }
            for (Map.Entry<String, List<String>> e : groups.entrySet()) {
                if (rows.size() == limit()) break;
                List<String> row = new ArrayList<>();
                row.add(e.getKey());
                row.addAll(e.getValue());
                rows.add(row);
            }
            hidden = groups.size() - rows.size();
        }
        boolean[] right = new boolean[headers.size()];
        Arrays.fill(right, true);
        if (groupBy != null) right[0] = false; // the group column is text
        if (!rows.isEmpty()) Table.fit(headers, right, rows).print(out, rows);
        out.println(Table.count(rows.size(), "row") + (hidden > 0 ? " (" + hidden + " more, raise LIMIT)" : "")
                + " from " + Table.count(r.matched, "trade") + ", " + ms + unmatchedNote(r));
    }

    /** The joined table's columns other than its key, which the trade already shows. */
    private List<String> joinedColumns() {
        List<String> out = new ArrayList<>();
        if (join == null) return out;
        for (String column : join.table().columns()) {
            if (!column.equals(join.on())) out.add(column);
        }
        return out;
    }

    /**
     * ", 6 had no row in sectors", so a ticker missing from the table is
     * obvious; empty if every trade had one. A scan that LIMIT stopped early
     * says how far it got, since it only counted up to there.
     */
    private String unmatchedNote(Result r) {
        if (join == null || r.unmatched == 0) return "";
        return ", " + r.unmatched + (r.truncated ? " of the " + r.scanned + " scanned" : "")
                + " had no row in " + join.table().name();
    }

    static final List<String> TRADE_HEADERS = List.of("seq", "time", "ticker", "side", "price", "qty");
    static final boolean[] TRADE_RIGHT = {true, false, false, false, true, true};

    private static List<String> tradeCells(Row row) {
        DataPoint p = row.point();
        return List.of(String.valueOf(row.seq()), time(p.getTimestampMillis()), p.getSymbol(), p.getSide().name(),
                String.format("%.2f", p.getPrice()), String.valueOf(p.getQuantity()));
    }

    /** e.g. 2026-11-20 11:14:03.221 in the local zone; the open ends of a range print as "start" / "end". */
    public static String time(long epochMillis) {
        if (epochMillis == Long.MIN_VALUE) return "start";
        if (epochMillis == Long.MAX_VALUE) return "end";
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.systemDefault()).format(TIME);
    }
}
