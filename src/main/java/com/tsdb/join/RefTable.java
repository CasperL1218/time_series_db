package com.tsdb.join;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * A reference table held in memory, e.g. a loaded sectors.csv:
 * <pre>
 *   ticker,sector,company
 *   AAPL,Tech,Apple
 *   AMZN,Retail,Amazon
 * </pre>
 * Rows are kept in a hash map from the key column (ticker or side) to the
 * row, so {@link #lookup} is O(1) and memory is O(rows). That makes a join
 * with trades a hash join: built once from the small table, probed once per
 * trade.
 *
 * Keys are compared case-insensitively and stored in upper case, like
 * tickers everywhere else. Each key appears at most once: a key with two rows
 * would turn one trade into two and silently double COUNT and SUM.
 *
 * Immutable once built, so a live query can keep using a table without
 * locking. To change a table, drop it and load it again.
 *
 * Built by the CSV loader ({@code com.tsdb.csv.RefTableLoader}), or by hand
 * in tests, through {@link #builder}.
 */
public final class RefTable {

    /** Columns a trade already has. A table column can't reuse one (except the key), or WHERE would be ambiguous. */
    public static final Set<String> TRADE_FIELDS = Set.of("ticker", "side", "price", "qty", "time", "seq");

    /** Trade fields a table can be joined on. Both are text, so the join is an equality lookup. */
    public static final Set<String> JOIN_KEYS = Set.of("ticker", "side");

    private static final Pattern COLUMN_NAME = Pattern.compile("[a-z][a-z0-9_]{0,31}");

    private final String name;
    private final String keyColumn;
    private final List<String> columns;
    private final Map<String, List<String>> rows; // upper-cased key -> the row's values, in column order

    private RefTable(String name, String keyColumn, List<String> columns, Map<String, List<String>> rows) {
        this.name = name;
        this.keyColumn = keyColumn;
        this.columns = columns;
        this.rows = rows;
    }

    /**
     * Starts a table. Column names are lower-cased; they must be letters,
     * digits or _, start with a letter, and not clash with a trade field.
     *
     * @throws IllegalArgumentException saying what's wrong with the name, key or columns
     */
    public static Builder builder(String name, String keyColumn, List<String> columns) {
        return new Builder(name, keyColumn, columns);
    }

    public String name() { return name; }
    public String keyColumn() { return keyColumn; }
    public List<String> columns() { return columns; }
    public int size() { return rows.size(); }

    /** True if the table has a row for this key (case-insensitive). */
    public boolean contains(String key) {
        return key != null && rows.containsKey(key.toUpperCase(Locale.ROOT));
    }

    /**
     * The value of {@code column} in the row with this key, or null if there
     * is no such row.
     *
     * @throws IllegalArgumentException if the table has no such column
     */
    public String lookup(String key, String column) {
        int i = columnIndex(column);
        if (key == null) return null;
        List<String> row = rows.get(key.toUpperCase(Locale.ROOT));
        return row == null ? null : row.get(i);
    }

    /** Position of a column, or IllegalArgumentException naming the columns there are. */
    int columnIndex(String column) {
        int i = column == null ? -1 : columns.indexOf(column.toLowerCase(Locale.ROOT));
        if (i < 0) {
            throw new IllegalArgumentException("Table '" + name + "' has no column '" + column + "'. Its columns are "
                    + String.join(", ", columns));
        }
        return i;
    }

    @Override
    public String toString() {
        return name + " (" + String.join(", ", columns) + "; " + rows.size() + " row" + (rows.size() == 1 ? "" : "s")
                + ", keyed on " + keyColumn + ")";
    }

    /** Collects rows, checking each one, then {@link #build}s the immutable table. Not thread-safe. */
    public static final class Builder {
        private final String name;
        private final String keyColumn;
        private final List<String> columns;
        private final int keyIndex;
        private final Map<String, List<String>> rows = new HashMap<>();
        private boolean built;

        private Builder(String name, String keyColumn, List<String> columns) {
            if (name == null || name.isBlank()) throw new IllegalArgumentException("A table needs a name");
            if (columns == null || columns.isEmpty()) throw new IllegalArgumentException("A table needs columns");
            List<String> cols = new ArrayList<>();
            for (String c : columns) cols.add(c == null ? "" : c.trim().toLowerCase(Locale.ROOT));
            String key = keyColumn == null ? "" : keyColumn.trim().toLowerCase(Locale.ROOT);

            if (!JOIN_KEYS.contains(key)) {
                throw new IllegalArgumentException("A table can only be joined on ticker or side, not '" + keyColumn + "'");
            }
            if (!cols.contains(key)) {
                throw new IllegalArgumentException("The key column '" + key + "' isn't one of the columns: "
                        + String.join(", ", cols));
            }
            Set<String> seen = new HashSet<>();
            for (String c : cols) {
                if (!COLUMN_NAME.matcher(c).matches()) {
                    throw new IllegalArgumentException("Column '" + c + "' isn't a valid name: use a letter, then"
                            + " letters, digits or _ (at most 32 characters)");
                }
                if (!seen.add(c)) throw new IllegalArgumentException("Column '" + c + "' appears twice");
                if (!c.equals(key) && TRADE_FIELDS.contains(c)) {
                    throw new IllegalArgumentException("Column '" + c + "' has the same name as a trade field;"
                            + " rename it (trade fields are " + String.join(", ", TRADE_FIELDS) + ")");
                }
            }
            this.name = name.trim();
            this.keyColumn = key;
            this.columns = Collections.unmodifiableList(cols);
            this.keyIndex = cols.indexOf(key);
        }

        /**
         * Adds one row. Values are trimmed and the key is upper-cased.
         * {@code lineNumber} is only used in error messages.
         *
         * @throws IllegalArgumentException for the wrong number of values, an empty key or a repeated key
         */
        public Builder addRow(List<String> cells, long lineNumber) {
            if (built) throw new IllegalStateException("Table '" + name + "' is already built");
            if (cells.size() != columns.size()) {
                throw new IllegalArgumentException("Line " + lineNumber + ": expected " + columns.size() + " values ("
                        + String.join(", ", columns) + "), got " + cells.size());
            }
            List<String> row = new ArrayList<>(cells.size());
            for (String c : cells) row.add(c == null ? "" : c.trim());
            String key = row.get(keyIndex).toUpperCase(Locale.ROOT);
            if (key.isEmpty()) throw new IllegalArgumentException("Line " + lineNumber + ": the " + keyColumn + " is empty");
            if (rows.containsKey(key)) {
                throw new IllegalArgumentException("Line " + lineNumber + ": " + keyColumn + " " + key
                        + " appears twice; each " + keyColumn + " can have only one row");
            }
            row.set(keyIndex, key);
            rows.put(key, Collections.unmodifiableList(row));
            return this;
        }

        /** Rows added so far. */
        public int size() {
            return rows.size();
        }

        /** The finished table. The builder can't be used afterwards. */
        public RefTable build() {
            if (built) throw new IllegalStateException("Table '" + name + "' is already built");
            built = true;
            return new RefTable(name, keyColumn, columns, Collections.unmodifiableMap(rows));
        }
    }
}
