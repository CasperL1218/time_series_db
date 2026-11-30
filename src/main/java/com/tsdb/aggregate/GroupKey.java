package com.tsdb.aggregate;

import com.tsdb.data.DataPoint;
import com.tsdb.filter.FieldFilter;
import com.tsdb.shell.TimeLiterals;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.StringJoiner;

/**
 * What a GROUP BY groups on: one or more parts, each a text field (ticker or
 * side) or a time bucket ({@code BUCKET(1m)}). A point's key is its parts'
 * values joined by spaces, e.g. "2026-11-20 12:05:00 AAPL".
 *
 * Keys sort the way they should read: a bucket's value is its start time as
 * yyyy-MM-dd HH:mm:ss, which sorts chronologically as text, and the
 * generator's tickers all have the same length.
 *
 * Buckets line up with the local clock: BUCKET(1h) starts on the hour,
 * BUCKET(1d) at local midnight.
 */
public final class GroupKey {

    private static final DateTimeFormatter BUCKET_TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    /** One part of a key: a text field, or a bucket width (field null). */
    private static final class Part {
        final FieldFilter.Field field;
        final long bucketMillis;

        Part(FieldFilter.Field field, long bucketMillis) {
            this.field = field;
            this.bucketMillis = bucketMillis;
        }
    }

    private final List<Part> parts;

    private GroupKey(List<Part> parts) {
        this.parts = List.copyOf(parts);
    }

    /** Groups on one text field: ticker or side. */
    public static GroupKey of(FieldFilter.Field field) {
        return new Builder().field(field).build();
    }

    /** Groups on time buckets this many milliseconds wide. */
    public static GroupKey bucket(long millis) {
        return new Builder().bucket(millis).build();
    }

    /** Builds a key from parts in the order given, e.g. BUCKET(1m) then ticker. */
    public static final class Builder {
        private final List<Part> parts = new ArrayList<>();

        public Builder field(FieldFilter.Field field) {
            if (field == null || field.numeric) {
                throw new IllegalArgumentException("GROUP BY needs a text field (ticker or side), got "
                        + (field == null ? "null" : field.label()));
            }
            for (Part p : parts) {
                if (p.field == field) throw new IllegalArgumentException("GROUP BY lists " + field.label() + " twice");
            }
            parts.add(new Part(field, 0));
            return this;
        }

        public Builder bucket(long millis) {
            if (millis <= 0) throw new IllegalArgumentException("BUCKET needs a positive width, got " + millis + " ms");
            for (Part p : parts) {
                if (p.field == null) throw new IllegalArgumentException("GROUP BY can have only one BUCKET");
            }
            parts.add(new Part(null, millis));
            return this;
        }

        public GroupKey build() {
            if (parts.isEmpty()) throw new IllegalArgumentException("GROUP BY needs at least one field");
            return new GroupKey(parts);
        }
    }

    /** The group this point belongs to. */
    public String keyOf(DataPoint p) {
        if (parts.size() == 1) return valueOf(parts.get(0), p);
        StringJoiner key = new StringJoiner(" ");
        for (Part part : parts) key.add(valueOf(part, p));
        return key.toString();
    }

    private static String valueOf(Part part, DataPoint p) {
        if (part.field == null) return formatBucket(bucketStart(p.getTimestampMillis(), part.bucketMillis));
        switch (part.field) {
            case SYMBOL: return p.getSymbol();
            case SIDE:   return p.getSide().name();
            default: throw new AssertionError(part.field);
        }
    }

    /** The start of the bucket holding {@code ts}, lined up with the local clock. */
    public static long bucketStart(long ts, long width) {
        long offset = ZoneId.systemDefault().getRules().getOffset(Instant.ofEpochMilli(ts)).getTotalSeconds() * 1000L;
        long local = ts + offset;
        return local - Math.floorMod(local, width) - offset;
    }

    public static String formatBucket(long epochMillis) {
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.systemDefault()).format(BUCKET_TIME);
    }

    /** How wide a key usually prints, for laying out a table before any rows exist. */
    public int width() {
        int w = parts.size() - 1; // the spaces between parts
        for (Part p : parts) w += p.field == null ? 19 : p.field == FieldFilter.Field.SIDE ? 4 : 6;
        return Math.max(w, label().length());
    }

    /** True if this key has a BUCKET part. */
    public boolean hasBucket() {
        for (Part p : parts) if (p.field == null) return true;
        return false;
    }

    /** As typed after GROUP BY, e.g. "BUCKET(1m), ticker". */
    public String label() {
        StringJoiner out = new StringJoiner(", ");
        for (Part p : parts) out.add(p.field == null ? "BUCKET(" + TimeLiterals.formatDuration(p.bucketMillis) + ")" : p.field.label());
        return out.toString();
    }

    @Override
    public String toString() {
        return label();
    }
}
