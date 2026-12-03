package com.tsdb.filter;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Turns a filter string into a {@link Filter}.
 *
 * Grammar (no parentheses, keywords are case-insensitive):
 * <pre>
 *   expr      := andGroup ( OR andGroup )*
 *   andGroup  := condition ( AND condition )*
 *   condition := field op value
 *   field     := ticker | side | price | qty | a column the caller's {@link Columns} knows
 *   op        := = | == | != | > | < | >= | <=
 *   value     := a single token, optionally quoted (no spaces or = < > !)
 * </pre>
 * AND binds tighter than OR:
 * {@code ticker=AAPL AND price>200 OR ticker=NVDA} means
 * {@code (ticker=AAPL AND price>200) OR ticker=NVDA}.
 *
 * Values may be quoted ('AAPL' or "AAPL"). Spaces around operators are fine,
 * but AND/OR must be surrounded by whitespace.
 * A null/blank string returns {@link Filter#ACCEPT_ALL}.
 * Any malformed input throws IllegalArgumentException with a readable message.
 */
public final class FilterParser {

    private static final Pattern OR_SPLIT  = Pattern.compile("\\s+OR\\s+", Pattern.CASE_INSENSITIVE);
    private static final Pattern AND_SPLIT = Pattern.compile("\\s+AND\\s+", Pattern.CASE_INSENSITIVE);
    // Longest operators first so ">=" is not read as ">" followed by "=200".
    private static final Pattern CONDITION = Pattern.compile(
            "^\\s*([A-Za-z_][A-Za-z0-9_]*)\\s*(==|!=|>=|<=|=|>|<)\\s*(.+?)\\s*$");

    private FilterParser() {}

    /**
     * Conditions on columns a trade doesn't have itself, e.g. a joined
     * table's {@code sector = Tech}.
     */
    @FunctionalInterface
    public interface Columns {
        /**
         * The filter for {@code column op value}, or null if the column
         * isn't one of these, in which case it is read as a trade field.
         *
         * @throws IllegalArgumentException if the column is one of these but the condition is invalid
         */
        Filter condition(String column, String op, String value);
    }

    /**
     * Parses a full filter expression. Returns a FieldFilter, AndFilter or
     * OrFilter (single-element groups are not wrapped), or ACCEPT_ALL if blank.
     */
    public static Filter parse(String text) {
        return parse(text, null);
    }

    /** The same, with conditions on {@code columns} allowed too (null for trade fields only). */
    public static Filter parse(String text, Columns columns) {
        if (text == null || text.trim().isEmpty()) {
            return Filter.ACCEPT_ALL;
        }
        String trimmed = text.trim();
        rejectDanglingKeyword(trimmed);

        List<Filter> orParts = new ArrayList<>();
        for (String orPart : OR_SPLIT.split(trimmed, -1)) {
            List<Filter> andParts = new ArrayList<>();
            for (String cond : AND_SPLIT.split(orPart, -1)) {
                andParts.add(parseCondition(cond, columns));
            }
            orParts.add(andParts.size() == 1 ? andParts.get(0) : new AndFilter(andParts));
        }
        return orParts.size() == 1 ? orParts.get(0) : new OrFilter(orParts);
    }

    /** Parses one comparison such as "price>=200" or "ticker = 'AAPL'". */
    private static Filter parseCondition(String cond, Columns columns) {
        if (cond == null || cond.trim().isEmpty()) {
            throw new IllegalArgumentException("Empty condition (check for doubled AND/OR)");
        }
        if (cond.contains("(") || cond.contains(")")) {
            throw new IllegalArgumentException("Parentheses are not supported: '" + cond.trim() + "'");
        }
        Matcher m = CONDITION.matcher(cond);
        if (!m.matches()) {
            throw new IllegalArgumentException("Can't parse condition '" + cond.trim()
                    + "'. Expected <field><op><value>, e.g. price>200");
        }
        String raw = unquote(m.group(3));
        if (raw.isEmpty()) {
            throw new IllegalArgumentException("Missing value in '" + cond.trim() + "'");
        }
        if (raw.matches(".*[=<>!].*") || raw.contains(" ")) {
            throw new IllegalArgumentException("Unexpected value '" + raw + "' in '" + cond.trim() + "'");
        }
        Filter other = columns == null ? null : columns.condition(m.group(1), m.group(2), raw);
        if (other != null) return other;
        FieldFilter.Field field = FieldFilter.Field.fromName(m.group(1));
        FieldFilter.Op op = FieldFilter.Op.fromSymbol(m.group(2));

        if (field.numeric) {
            double v;
            try {
                v = Double.parseDouble(raw);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(field.label() + " must be compared to a number, got '" + raw + "'");
            }
            if (Double.isNaN(v) || Double.isInfinite(v)) {
                throw new IllegalArgumentException(field.label() + " must be a finite number, got '" + raw + "'");
            }
            return FieldFilter.numeric(field, op, v);
        }
        return FieldFilter.text(field, op, raw);
    }

    /** The split patterns need whitespace on both sides, so a leading/trailing AND/OR must be caught here. */
    private static void rejectDanglingKeyword(String s) {
        String u = " " + s.toUpperCase(java.util.Locale.ROOT) + " ";
        if (u.matches("^\\s*(AND|OR)\\s.*") || u.matches(".*\\s(AND|OR)\\s*$")) {
            throw new IllegalArgumentException("Filter can't start or end with AND/OR: '" + s + "'");
        }
    }

    /** Strips one pair of matching single or double quotes, if present. */
    private static String unquote(String v) {
        String t = v.trim();
        if (t.length() >= 2 && ((t.startsWith("'") && t.endsWith("'")) || (t.startsWith("\"") && t.endsWith("\"")))) {
            return t.substring(1, t.length() - 1).trim();
        }
        return t;
    }
}
