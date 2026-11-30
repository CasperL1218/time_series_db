package com.tsdb;

import com.tsdb.storage.DiskStore;
import com.tsdb.storage.RecordCursor;

import java.io.PrintStream;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * A query over the stored log: {@code SELECT ... FROM DISK [range] [WHERE ...]
 * [GROUP BY ...] [LIMIT n]}. Unlike a live query it doesn't stand: run()
 * scans the store once and returns the answer.
 *
 * It runs the same filter and aggregators as the live engine, through one
 * sequential scan. The time range is pushed down to the store, whose
 * scan(from, to) binary-searches for the start; the WHERE condition is
 * checked on each record in the range. Aggregators only ever see onInsert,
 * since nothing leaves a scan's "window". Memory stays constant for
 * aggregates (plus one entry per group); SELECT * keeps at most LIMIT rows.
 *
 * Immutable: ALSO makes a new DiskQuery with {@link #also}.
 */
public final class DiskQuery {

    /** Rows printed when no LIMIT is given: SELECT * trades, or GROUP BY groups. */
    public static final int DEFAULT_LIMIT = 100;

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS");

    private final QueryParser.TimeRange range;     // null = the whole log
    private final Filter filter;
    private final List<Supplier<Aggregator>> aggs; // before GROUP BY; empty = SELECT *
    private final GroupKey groupBy;                 // null = no GROUP BY
    private final Integer limit;                    // null = DEFAULT_LIMIT

    public DiskQuery(QueryParser.TimeRange range, Filter filter, List<Supplier<Aggregator>> aggs,
                     GroupKey groupBy, Integer limit) {
        if (groupBy != null && aggs.isEmpty()) {
            throw new IllegalArgumentException("GROUP BY needs aggregates, e.g. SELECT AVERAGE, COUNT FROM DISK GROUP BY symbol;");
        }
        this.range = range;
        this.filter = filter == null ? Filter.ACCEPT_ALL : filter;
        this.aggs = List.copyOf(aggs);
        this.groupBy = groupBy;
        this.limit = limit;
    }

    /** From a SELECT ... FROM DISK statement's clauses. */
    public static DiskQuery of(QueryParser.Clauses c) {
        return new DiskQuery(c.range, c.where, c.select, c.groupBy, c.limit);
    }

    /** ALSO: this query's filter AND the new condition, its aggregates plus the new ones; GROUP BY and LIMIT replace. */
    public DiskQuery also(QueryParser.Clauses c) {
        Filter f = c.where == null ? filter : QueryParser.and(filter, c.where);
        List<Supplier<Aggregator>> a = new ArrayList<>(aggs);
        if (c.select != null) a.addAll(c.select);
        return new DiskQuery(range, f, a, c.groupBy != null ? c.groupBy : groupBy, c.limit != null ? c.limit : limit);
    }

    public int limit() {
        return limit == null ? DEFAULT_LIMIT : limit;
    }

    /** As a statement, e.g. "SELECT COUNT FROM DISK LAST 10m WHERE symbol=AAPL GROUP BY side". */
    public String describe() {
        StringBuilder sb = new StringBuilder(QueryParser.describeSelect(aggs)).append(" FROM DISK");
        if (range != null) sb.append(' ').append(range);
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
        public long matched;        // of those, how many passed WHERE (for SELECT *: until the limit was hit)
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

    /** Prints a run's result: a line about the scan, then the trades, one aggregate line, or a table of groups. */
    public void print(Result r, PrintStream out) {
        out.println(describe() + ":");
        if (r.storeEmpty) {
            out.println("  The store is empty. GENERATE DATA ...; stores trades as it generates them.");
            return;
        }
        String span = range == null ? "the whole log" : range + " (" + time(r.from) + " .. " + time(r.to) + ")";
        String when = String.format("%.1f ms", r.elapsedNanos / 1e6);
        if (aggs.isEmpty()) {
            out.println("  Scanned " + r.scanned + " stored trade(s) over " + span + " in " + when + "; "
                    + (r.truncated ? "showing the first " + r.rows.size() + " that match (more do; raise LIMIT or narrow"
                    + " the range)." : r.matched + " match."));
            for (Row row : r.rows) {
                DataPoint p = row.point();
                out.printf("  %8d  %s  %-7s %-4s $%-10.2f qty=%d%n", row.seq(), time(p.getTimestampMillis()),
                        p.getSymbol(), p.getSide(), p.getPrice(), p.getQuantity());
            }
            return;
        }
        out.println("  Scanned " + r.scanned + " stored trade(s) over " + span + " in " + when + "; "
                + r.matched + " match.");
        if (groupBy == null) {
            StringBuilder line = new StringBuilder("  ");
            for (int i = 0; i < r.aggregators.size(); i++) {
                Aggregator a = r.aggregators.get(i);
                if (i > 0) line.append("   ");
                line.append(a.describe()).append(" = ").append(Shell.fmt(a.result()));
            }
            out.println(line);
            return;
        }
        printTable(r, out);
    }

    /** GROUP BY: one row per group, one column per aggregate. Every aggregator saw the same points, so they share groups. */
    private void printTable(Result r, PrintStream out) {
        List<String> header = new ArrayList<>();
        header.add(groupBy.label());
        SortedMap<String, List<String>> rows = new TreeMap<>();
        for (Aggregator a : r.aggregators) {
            GroupByAggregator g = (GroupByAggregator) a;
            header.add(g.innerLabel());
            for (Map.Entry<String, Double> e : g.results().entrySet()) {
                rows.computeIfAbsent(e.getKey(), k -> new ArrayList<>()).add(Shell.fmt(e.getValue()));
            }
        }
        if (rows.isEmpty()) {
            out.println("  (no trades match, so there are no groups)");
            return;
        }
        int max = limit();
        List<List<String>> shown = new ArrayList<>();
        for (Map.Entry<String, List<String>> e : rows.entrySet()) {
            if (shown.size() == max) break;
            List<String> row = new ArrayList<>();
            row.add(e.getKey());
            row.addAll(e.getValue());
            shown.add(row);
        }
        int[] width = new int[header.size()];
        for (int i = 0; i < width.length; i++) width[i] = header.get(i).length();
        for (List<String> row : shown) {
            for (int i = 0; i < width.length; i++) width[i] = Math.max(width[i], row.get(i).length());
        }
        out.println(tableLine(header, width));
        StringBuilder rule = new StringBuilder("  ");
        for (int i = 0; i < width.length; i++) rule.append(i == 0 ? "" : "  ").append("-".repeat(width[i]));
        out.println(rule);
        for (List<String> row : shown) out.println(tableLine(row, width));
        if (rows.size() > shown.size()) {
            out.println("  ... " + (rows.size() - shown.size()) + " more group(s); raise LIMIT or narrow the range.");
        }
    }

    /** The group column left-aligned, the numbers right-aligned. */
    private static String tableLine(List<String> cells, int[] width) {
        StringBuilder sb = new StringBuilder("  ");
        for (int i = 0; i < cells.size(); i++) {
            if (i > 0) sb.append("  ");
            String fmt = i == 0 ? "%-" + width[i] + "s" : "%" + width[i] + "s";
            sb.append(String.format(fmt, cells.get(i)));
        }
        return sb.toString().stripTrailing();
    }

    /** e.g. 2026-11-20T11:14:03.221 in the local zone; the open ends of a range print as "start" / "end". */
    static String time(long epochMillis) {
        if (epochMillis == Long.MIN_VALUE) return "start";
        if (epochMillis == Long.MAX_VALUE) return "end";
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.systemDefault()).format(TIME);
    }
}
