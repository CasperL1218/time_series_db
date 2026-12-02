package com.tsdb.join;

import com.tsdb.data.DataPoint;
import com.tsdb.filter.Filter;

import java.util.Locale;
import java.util.function.Function;

/**
 * {@code JOIN <table> ON <field>}: joins each trade to the table row whose
 * key equals the trade's ticker (or side).
 *
 * Because the key is a trade field and each key has at most one row, a
 * joined column is just a function of the trade:
 * {@code sector(trade) = table.lookup(trade.ticker, "sector")}. So the join
 * needs no new row type, and windows, aggregators and storage are unchanged.
 * It adds three things:
 * <ul>
 *   <li>{@link #matches}: the inner-join test. A trade with no row is dropped,
 *       and the caller counts it ("12 trades had no row in sectors").</li>
 *   <li>{@link #columnFilter}: {@code WHERE sector = Tech}.</li>
 *   <li>{@link #keyFunction}: {@code GROUP BY sector}.</li>
 * </ul>
 * The table never changes, so each trade is joined once, when it arrives
 * (the STREAM paper's [Now] lookup) and live aggregates stay incremental.
 *
 * Immutable and thread-safe.
 */
public final class Join {

    private final RefTable table;
    private final String on;

    /**
     * @param on the trade field to join on; must be the table's key column
     * @throws IllegalArgumentException if it isn't
     */
    public Join(RefTable table, String on) {
        if (table == null) throw new IllegalArgumentException("Join needs a table");
        String field = on == null ? "" : on.trim().toLowerCase(Locale.ROOT);
        if (!field.equals(table.keyColumn())) {
            throw new IllegalArgumentException("Table '" + table.name() + "' is keyed on " + table.keyColumn()
                    + ", so join it ON " + table.keyColumn());
        }
        this.table = table;
        this.on = field;
    }

    public RefTable table() { return table; }
    public String on() { return on; }

    /** e.g. "JOIN sectors ON ticker". */
    public String describe() {
        return "JOIN " + table.name() + " ON " + on;
    }

    private String key(DataPoint p) {
        return on.equals("ticker") ? p.getSymbol() : p.getSide().name();
    }

    /** Inner join: true if the table has a row for this trade. */
    public boolean matches(DataPoint p) {
        return table.contains(key(p));
    }

    /** A joined column's value for this trade, or null if the trade has no row. */
    public String column(DataPoint p, String column) {
        return table.lookup(key(p), column);
    }

    /**
     * {@code WHERE <column> = <value>} or {@code !=}, compared without regard
     * to case. A trade with no row is never equal to anything.
     *
     * @throws IllegalArgumentException for an unknown column or an operator other than = and !=
     */
    public Filter columnFilter(String column, String op, String value) {
        int index = table.columnIndex(column); // validates the column now, not on the first trade
        String col = table.columns().get(index);
        boolean equals;
        switch (op == null ? "" : op.trim()) {
            case "=": case "==": equals = true; break;
            case "!=": equals = false; break;
            default:
                throw new IllegalArgumentException("Table column '" + col + "' is text, so it only allows = and !=, not '"
                        + op + "'");
        }
        if (value == null || value.isBlank()) throw new IllegalArgumentException(col + " needs a value");
        String wanted = value.trim();
        String label = col + (equals ? "=" : "!=") + wanted;
        return new Filter() {
            @Override
            public boolean test(DataPoint p) {
                String v = table.lookup(key(p), col);
                boolean same = v != null && v.equalsIgnoreCase(wanted);
                return equals == same;
            }

            @Override
            public String describe() {
                return label;
            }
        };
    }

    /**
     * {@code GROUP BY <column>}: the trade's value in that column, or null if
     * the trade has no row (an inner join drops those before grouping).
     *
     * @throws IllegalArgumentException for an unknown column
     */
    public Function<DataPoint, String> keyFunction(String column) {
        String col = table.columns().get(table.columnIndex(column));
        return p -> table.lookup(key(p), col);
    }
}
