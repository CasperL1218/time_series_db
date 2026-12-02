package com.tsdb.csv;

import com.tsdb.data.DataPoint;
import com.tsdb.storage.DiskStore;
import com.tsdb.storage.RecordCodec;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Appends the trades in a CSV file to a database, for
 * {@code LOAD CSV '<file>' INTO <database>}. This is how real historical
 * trades get into the system.
 *
 * The header must name exactly these five columns, in any order:
 * <pre>
 *   time,ticker,price,qty,side
 *   2026-11-20 09:30:00.125,AAPL,187.42,250,BUY
 *   1763649000250,MSFT,410.10,100,sell
 * </pre>
 * <ul>
 *   <li>{@code time}: epoch milliseconds (13 digits), or a local date-time
 *       {@code yyyy-MM-dd HH:mm[:ss[.SSS]]} (a 'T' instead of the space works too).</li>
 *   <li>{@code ticker}: 1-7 printable characters, stored in upper case.</li>
 *   <li>{@code price}: a number greater than 0.  {@code qty}: a whole number greater than 0.</li>
 *   <li>{@code side}: BUY or SELL, in any case.</li>
 * </ul>
 * The store keeps trades in time order, so the rows must be in time order
 * too, and the first one can't be older than the newest trade already in the
 * database.
 *
 * <b>All or nothing for bad data.</b> The file is read twice. The first pass
 * checks every row and stores nothing; only if the whole file is valid does
 * the second pass append the rows, then fsync. So a typo on line 90,000
 * doesn't leave 89,999 trades behind. Memory stays constant: neither pass
 * keeps more than one row. (An I/O failure during the second pass can still
 * leave the rows written so far; the exception says how many.)
 *
 * The caller must not load into a database the generator is writing to: the
 * two would interleave timestamps, and append() would reject the loader's.
 */
public final class TradeCsvLoader {

    /** The columns the header must have. */
    public static final List<String> COLUMNS = List.of("time", "ticker", "price", "qty", "side");

    private static final DateTimeFormatter DATE_TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd[ ]['T']H:mm[:ss[.SSS]]");

    private TradeCsvLoader() {}

    /** What a load (or a check) found. Timestamps and sequence numbers are inclusive; -1 when nothing was stored. */
    public static final class Result {
        public final long rows;
        public final long firstTimestamp, lastTimestamp;
        public final long firstSeq, lastSeq;

        Result(long rows, long firstTimestamp, long lastTimestamp, long firstSeq, long lastSeq) {
            this.rows = rows;
            this.firstTimestamp = firstTimestamp;
            this.lastTimestamp = lastTimestamp;
            this.firstSeq = firstSeq;
            this.lastSeq = lastSeq;
        }
    }

    /** Checks and appends the file's trades, with times in the local time zone. */
    public static Result load(Path file, DiskStore store) throws IOException {
        return load(file, store, ZoneId.systemDefault());
    }

    /**
     * Checks every row, then appends them all and syncs.
     *
     * @throws IllegalArgumentException ("Line N: ...") if any row is invalid; nothing is stored
     * @throws IOException if the file can't be read or the store can't be written
     */
    public static Result load(Path file, DiskStore store, ZoneId zone) throws IOException {
        Result checked = check(file, store.lastTimestamp(), zone);
        if (checked.rows == 0) return checked;

        long firstSeq = -1, lastSeq = -1, stored = 0;
        try (CsvReader csv = CsvReader.open(file)) {
            int[] at = columnPositions(csv.next(), csv.lineNumber());
            for (List<String> row; (row = csv.next()) != null; ) {
                DataPoint p = parseRow(row, at, csv.lineNumber(), zone);
                long seq;
                try {
                    seq = store.append(p);
                } catch (IllegalArgumentException | IOException e) {
                    // Only if the store changed since the check (e.g. something else appended to it).
                    String msg = "Line " + csv.lineNumber() + ": couldn't store the trade (" + e.getMessage() + "). "
                            + stored + " trade(s) from this file were stored before it";
                    if (e instanceof IOException) throw new IOException(msg, e);
                    throw new IllegalArgumentException(msg, e);
                }
                if (firstSeq < 0) firstSeq = seq;
                lastSeq = seq;
                stored++;
            }
        }
        store.sync();
        return new Result(stored, checked.firstTimestamp, checked.lastTimestamp, firstSeq, lastSeq);
    }

    /**
     * Reads the whole file and checks every row without storing anything.
     *
     * @param notBefore the oldest allowed timestamp, e.g. the database's newest
     *                  (Long.MIN_VALUE for an empty one)
     * @throws IllegalArgumentException ("Line N: ...") for the first invalid row
     */
    public static Result check(Path file, long notBefore, ZoneId zone) throws IOException {
        long rows = 0, first = -1, previous = notBefore;
        try (CsvReader csv = CsvReader.open(file)) {
            List<String> header = csv.next();
            if (header == null) {
                throw new IllegalArgumentException("The file is empty. Its first line must be the header: "
                        + String.join(",", COLUMNS));
            }
            int[] at = columnPositions(header, csv.lineNumber());
            ByteBuffer scratch = ByteBuffer.allocate(RecordCodec.RECORD_SIZE).order(ByteOrder.LITTLE_ENDIAN);
            for (List<String> row; (row = csv.next()) != null; ) {
                long line = csv.lineNumber();
                DataPoint p = parseRow(row, at, line, zone);
                try {
                    scratch.clear();
                    RecordCodec.encode(p, scratch); // the store's own checks, e.g. ticker length
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Line " + line + ": " + e.getMessage(), e);
                }
                long ts = p.getTimestampMillis();
                if (ts < previous) {
                    throw new IllegalArgumentException("Line " + line + ": time " + ts + " is before "
                            + (rows == 0 ? "the newest trade already in the database (" + previous + ")"
                                         : "the previous row's (" + previous + ")")
                            + ". Trades must be in time order");
                }
                if (rows == 0) first = ts;
                previous = ts;
                rows++;
            }
        }
        return new Result(rows, first, rows == 0 ? -1 : previous, -1, -1);
    }

    /** Where each of COLUMNS is in the header: at[0] is time's position, and so on. */
    static int[] columnPositions(List<String> header, long line) {
        String expected = "The header must be " + String.join(",", COLUMNS) + " (in any order)";
        Map<String, Integer> pos = new HashMap<>();
        for (int i = 0; i < header.size(); i++) {
            String h = header.get(i).trim().toLowerCase(Locale.ROOT);
            if (!COLUMNS.contains(h)) throw new IllegalArgumentException("Line " + line + ": unknown column '" + header.get(i) + "'. " + expected);
            if (pos.put(h, i) != null) throw new IllegalArgumentException("Line " + line + ": column '" + h + "' appears twice");
        }
        if (pos.size() != COLUMNS.size()) {
            throw new IllegalArgumentException("Line " + line + ": missing column(s). " + expected);
        }
        int[] at = new int[COLUMNS.size()];
        for (int i = 0; i < at.length; i++) at[i] = pos.get(COLUMNS.get(i));
        return at;
    }

    /** One row as a trade, or IllegalArgumentException ("Line N: ...") saying which value is wrong. */
    static DataPoint parseRow(List<String> row, int[] at, long line, ZoneId zone) {
        if (row.size() != COLUMNS.size()) {
            throw new IllegalArgumentException("Line " + line + ": expected " + COLUMNS.size() + " values, got " + row.size());
        }
        String time = row.get(at[0]).trim(), ticker = row.get(at[1]).trim(), price = row.get(at[2]).trim(),
               qty = row.get(at[3]).trim(), side = row.get(at[4]).trim();

        long ts = parseTime(time, zone, line);
        double p;
        try {
            p = Double.parseDouble(price);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Line " + line + ": price '" + price + "' isn't a number");
        }
        if (!(p > 0) || Double.isInfinite(p)) {
            throw new IllegalArgumentException("Line " + line + ": price must be a number greater than 0, got '" + price + "'");
        }
        int q;
        try {
            q = Integer.parseInt(qty);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Line " + line + ": qty '" + qty + "' isn't a whole number");
        }
        if (q <= 0) throw new IllegalArgumentException("Line " + line + ": qty must be greater than 0, got " + q);
        DataPoint.Side s;
        switch (side.toUpperCase(Locale.ROOT)) {
            case "BUY":  s = DataPoint.Side.BUY; break;
            case "SELL": s = DataPoint.Side.SELL; break;
            default: throw new IllegalArgumentException("Line " + line + ": side must be BUY or SELL, got '" + side + "'");
        }
        if (ticker.isEmpty()) throw new IllegalArgumentException("Line " + line + ": ticker is empty");
        return new DataPoint(ts, ticker.toUpperCase(Locale.ROOT), p, q, s);
    }

    /** Epoch milliseconds, or a local date-time in the given zone. */
    static long parseTime(String text, ZoneId zone, long line) {
        if (text.matches("\\d+")) {
            if (text.length() <= 10) {
                throw new IllegalArgumentException("Line " + line + ": time " + text + " looks like epoch seconds;"
                        + " use milliseconds (13 digits) or a date-time like 2026-11-20 09:30:00");
            }
            try {
                return Long.parseLong(text);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Line " + line + ": time " + text + " is too large");
            }
        }
        try {
            return LocalDateTime.parse(text, DATE_TIME).atZone(zone).toInstant().toEpochMilli();
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("Line " + line + ": can't read the time '" + text + "'. Use epoch"
                    + " milliseconds or yyyy-MM-dd HH:mm[:ss[.SSS]]");
        }
    }
}
