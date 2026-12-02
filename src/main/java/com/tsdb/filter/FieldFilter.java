package com.tsdb.filter;

import com.tsdb.data.DataPoint;

import java.util.Locale;

/**
 * A single comparison between one field of a {@link DataPoint} and a constant,
 * e.g. {@code ticker=AAPL}, {@code side!=SELL}, {@code price>200},
 * {@code qty<=100}.
 *
 * Text fields (ticker, side) support only = and !=.
 * Numeric fields (price, qty) support = != > < >= <=.
 *
 * Text values are normalized to upper case and compared case-insensitively;
 * side must be BUY or SELL. Invalid combinations throw IllegalArgumentException.
 */
public final class FieldFilter implements Filter {

    public enum Field {
        SYMBOL("ticker", false), SIDE("side", false), PRICE("price", true), QUANTITY("qty", true);

        private final String label;
        public final boolean numeric;
        Field(String label, boolean numeric) {
            this.label = label;
            this.numeric = numeric;
        }

        /** Accepts the field's one name: ticker, side, price or qty (any case). */
        public static Field fromName(String name) {
            String n = name.trim().toLowerCase(Locale.ROOT);
            for (Field f : values()) {
                if (f.label.equals(n)) return f;
            }
            throw new IllegalArgumentException("Unknown field '" + name.trim() + "'. Expected ticker, side, price or qty");
        }

        /** The name the query language uses: ticker, side, price or qty. */
        public String label() { return label; }
    }

    public enum Op {
        EQ("="), NE("!="), GT(">"), LT("<"), GE(">="), LE("<=");

        final String symbol;
        Op(String symbol) { this.symbol = symbol; }

        /** Accepts = (or ==), !=, >, <, >=, <=. */
        public static Op fromSymbol(String s) {
            switch (s) {
                case "=": case "==": return EQ;
                case "!=":           return NE;
                case ">":            return GT;
                case "<":            return LT;
                case ">=":           return GE;
                case "<=":           return LE;
                default: throw new IllegalArgumentException("Unknown operator '" + s + "'");
            }
        }

        /** Applies this operator to a compareTo-style result (negative, zero, positive). */
        boolean compare(int cmp) {
            switch (this) {
                case EQ: return cmp == 0;
                case NE: return cmp != 0;
                case GT: return cmp > 0;
                case LT: return cmp < 0;
                case GE: return cmp >= 0;
                case LE: return cmp <= 0;
                default: throw new AssertionError(this);
            }
        }
    }

    private final Field field;
    private final Op op;
    private final String textValue;   // used when field is ticker or side (upper-cased)
    private final double numValue;    // used when field is price or qty

    /** Text comparison: ticker or side. */
    public static FieldFilter text(Field field, Op op, String value) {
        return new FieldFilter(field, op, value, Double.NaN);
    }

    /** Numeric comparison: price or qty. */
    public static FieldFilter numeric(Field field, Op op, double value) {
        return new FieldFilter(field, op, null, value);
    }

    private FieldFilter(Field field, Op op, String textValue, double numValue) {
        if (field == null || op == null) throw new IllegalArgumentException("field and op are required");
        this.field = field;
        this.op = op;
        if (field.numeric) {
            if (Double.isNaN(numValue)) {
                throw new IllegalArgumentException(field.label() + " needs a numeric value");
            }
            this.textValue = null;
            this.numValue = numValue;
        } else {
            if (op != Op.EQ && op != Op.NE) {
                throw new IllegalArgumentException("Operator '" + op.symbol + "' is not allowed on "
                        + field.label() + " (only = and != work on text fields)");
            }
            if (textValue == null || textValue.trim().isEmpty()) {
                throw new IllegalArgumentException(field.label() + " needs a value");
            }
            String v = textValue.trim().toUpperCase(Locale.ROOT);
            if (field == Field.SIDE && !v.equals("BUY") && !v.equals("SELL")) {
                throw new IllegalArgumentException("side must be BUY or SELL, got '" + textValue + "'");
            }
            this.textValue = v;
            this.numValue = Double.NaN;
        }
    }

    @Override
    public boolean test(DataPoint p) {
        switch (field) {
            case SYMBOL:   return op.compare(p.getSymbol().compareToIgnoreCase(textValue));
            case SIDE:     return op.compare(p.getSide().name().compareTo(textValue));
            case PRICE:    return op.compare(Double.compare(p.getPrice(), numValue));
            case QUANTITY: return op.compare(Double.compare(p.getQuantity(), numValue));
            default: throw new AssertionError(field);
        }
    }

    @Override
    public String describe() {
        return field.label() + op.symbol + valueText();
    }

    /**
     * Value as text; whole numbers print without a trailing ".0" (200, not 200.0).
     * The 1e15 cap keeps the long cast exact, so 1e300 doesn't print as Long.MAX_VALUE.
     */
    private String valueText() {
        if (!field.numeric) return textValue;
        return numValue == Math.rint(numValue) && Math.abs(numValue) < 1e15
                ? String.valueOf((long) numValue) : String.valueOf(numValue);
    }
}
