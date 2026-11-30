package com.tsdb;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parses the clauses of the shell's SELECT and ALSO statements:
 * <pre>
 *   SELECT ( * | aggregates ) [FROM source] [WHERE condition] [GROUP BY group] [LIMIT n]
 *   ALSO [SELECT aggregates] [WHERE condition] [GROUP BY group] [LIMIT n]   -- at least one clause
 *
 *   aggregates := aggregate ( , aggregate )*
 *   aggregate  := ( AVERAGE | AVG | SUM | MIN | MAX | OPEN | CLOSE ) [price | qty]  |  COUNT
 *   source     := WINDOW                                -- the live window (the default)
 *               | DISK [ LAST duration | SINCE time | BETWEEN time AND time ]
 *   group      := part ( , part )*      part := symbol | ticker | side | BUCKET(duration)
 * </pre>
 * Clauses go in that order. Durations and times are {@link TimeLiterals}.
 * Nothing here touches the engines or the store: the result is a
 * {@link Clauses} that the shell runs.
 */
public final class QueryParser {

    /** Every aggregate name, for spotting one that is in the wrong place. */
    public static final Set<String> AGGREGATES = Set.of(
            "AVERAGE", "AVG", "SUM", "MIN", "MAX", "OPEN", "CLOSE", "COUNT");

    private static final Pattern SELECT_KEYWORD = Pattern.compile("^SELECT(?:\\s|$)", Pattern.CASE_INSENSITIVE);
    private static final Pattern WHERE = Pattern.compile("(?:^|\\s)WHERE(?:\\s|$)", Pattern.CASE_INSENSITIVE);
    private static final Pattern FROM = Pattern.compile("(?:^|\\s)FROM(?:\\s|$)", Pattern.CASE_INSENSITIVE);
    private static final Pattern LIMIT_AT_END = Pattern.compile("\\s+LIMIT\\s+(\\S+)\\s*$", Pattern.CASE_INSENSITIVE);
    private static final Pattern LIMIT = Pattern.compile("(?:^|\\s)LIMIT(?:\\s|$)", Pattern.CASE_INSENSITIVE);
    private static final Pattern GROUP_BY = Pattern.compile("\\s+GROUP\\s+BY(?:\\s+|$)", Pattern.CASE_INSENSITIVE);
    // An aggregate name (or SELECT) inside a condition means the clauses are out of order.
    private static final Pattern AGGREGATE_NAME = Pattern.compile(
            "(?:^|\\s)(?:SELECT|" + String.join("|", AGGREGATES) + ")\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern AND = Pattern.compile("\\s+AND\\s+", Pattern.CASE_INSENSITIVE);
    private static final Pattern AND_OR = Pattern.compile("\\s+(?:AND|OR)\\s+", Pattern.CASE_INSENSITIVE);
    private static final Pattern SYMBOL_CONDITION = Pattern.compile(
            "^\\s*(?:symbol|ticker)\\s*(?:==|!=|=)\\s*['\"]?([A-Za-z]+)['\"]?\\s*$", Pattern.CASE_INSENSITIVE);
    private static final Pattern AGGREGATE = Pattern.compile("^\\s*([A-Za-z]+)(?:\\s+([A-Za-z]+))?\\s*$");
    private static final Pattern BUCKET = Pattern.compile("^BUCKET\\s*\\(\\s*([^)]*?)\\s*\\)$", Pattern.CASE_INSENSITIVE);

    private QueryParser() {}

    /** Where a query reads its trades from. */
    public enum Source {
        /** The live sliding window, in memory; the query is standing and WINDOW watches it. */
        WINDOW,
        /** The stored log; the query runs once over a scan of it. */
        DISK
    }

    /**
     * A time range over the stored log: LAST d, SINCE t or BETWEEN t1 AND t2.
     * LAST is relative to the newest stored trade, the way a time window is
     * relative to its newest point, so it is resolved when the query runs.
     */
    public static final class TimeRange {
        private final long from;       // epoch millis, inclusive; unused for LAST
        private final long to;         // epoch millis, inclusive; unused for LAST
        private final long lastMillis; // > 0 for LAST
        private final String text;     // as typed, for describing the query

        private TimeRange(long from, long to, long lastMillis, String text) {
            this.from = from;
            this.to = to;
            this.lastMillis = lastMillis;
            this.text = text;
        }

        public static TimeRange last(long millis) {
            return new TimeRange(0, 0, millis, "LAST " + TimeLiterals.formatDuration(millis));
        }

        public static TimeRange between(long from, long to, String text) {
            if (from > to) throw new IllegalArgumentException("The range starts after it ends: " + text);
            return new TimeRange(from, to, 0, text);
        }

        /** {from, to}, inclusive, given the newest stored trade's timestamp. */
        public long[] resolve(long newestTimestamp) {
            if (lastMillis > 0) return new long[] {newestTimestamp - lastMillis, newestTimestamp};
            return new long[] {from, to};
        }

        @Override
        public String toString() {
            return text;
        }
    }

    /** The clauses of a SELECT or ALSO statement; null where a clause was left out. */
    public static final class Clauses {
        public Source source;                     // SELECT only; WINDOW if FROM was left out
        public TimeRange range;                   // only with FROM DISK; null = the whole log
        public List<Supplier<Aggregator>> select; // an empty list for SELECT *
        public Filter where;
        public GroupKey groupBy;
        public Integer limit;
    }

    /**
     * The clauses after SELECT or after ALSO (see the class comment).
     * Throws IllegalArgumentException, with a message saying what to type
     * instead, for anything malformed.
     */
    public static Clauses parseClauses(String text, boolean also) {
        Clauses c = new Clauses();
        String rest = " " + text.trim(); // the clause patterns need whitespace before their keyword

        Matcher lim = LIMIT_AT_END.matcher(rest);
        if (lim.find()) {
            c.limit = parseLimit(lim.group(1));
            rest = rest.substring(0, lim.start());
        }
        if (LIMIT.matcher(rest).find()) {
            throw new IllegalArgumentException("LIMIT goes last, followed by a number, e.g. SELECT * FROM DISK LIMIT 20;");
        }

        Matcher gb = GROUP_BY.matcher(rest);
        if (gb.find()) {
            c.groupBy = parseGroupBy(rest.substring(gb.end()));
            rest = rest.substring(0, gb.start());
        }
        rest = rest.trim();

        String select = rest;
        Matcher w = WHERE.matcher(rest);
        if (w.find()) {
            select = rest.substring(0, w.start()).trim();
            String condition = rest.substring(w.end());
            if (AGGREGATE_NAME.matcher(condition).find()) {
                throw new IllegalArgumentException("Aggregates go after SELECT, before WHERE,"
                        + " e.g. SELECT AVERAGE WHERE side = BUY GROUP BY symbol;");
            }
            if (FROM.matcher(condition).find()) {
                throw new IllegalArgumentException("FROM goes before WHERE, e.g. SELECT COUNT FROM DISK WHERE ticker = AAPL;");
            }
            if (WHERE.matcher(condition).find()) {
                throw new IllegalArgumentException("WHERE appears twice; join conditions with AND / OR");
            }
            c.where = parseFilter(condition);
        }

        Matcher f = FROM.matcher(select);
        if (f.find()) {
            if (also) {
                throw new IllegalArgumentException("ALSO keeps the query's FROM; start a new SELECT to read from somewhere else");
            }
            parseSource(select.substring(f.end()), c);
            select = select.substring(0, f.start()).trim();
        } else if (!also) {
            c.source = Source.WINDOW;
        }

        if (also) {
            if (!select.isEmpty()) {
                Matcher s = SELECT_KEYWORD.matcher(select);
                if (!s.find()) {
                    throw new IllegalArgumentException("ALSO is followed by SELECT, WHERE, GROUP BY or LIMIT,"
                            + " e.g. ALSO WHERE price < 200;");
                }
                select = select.substring(s.end()).trim();
                if (select.equals("*")) {
                    throw new IllegalArgumentException("ALSO SELECT adds aggregates; SELECT * on its own starts a new query");
                }
                c.select = parseSelectList(select);
            } else if (c.where == null && c.groupBy == null && c.limit == null) {
                throw new IllegalArgumentException("ALSO needs SELECT, WHERE, GROUP BY or LIMIT, e.g. ALSO WHERE price < 200;");
            }
        } else {
            c.select = select.equals("*") ? List.of() : parseSelectList(select);
        }
        return c;
    }

    private static int parseLimit(String text) {
        int n;
        try {
            n = Integer.parseInt(text);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("LIMIT needs a whole number, got '" + text + "'");
        }
        if (n <= 0) throw new IllegalArgumentException("LIMIT needs at least 1, got " + n);
        return n;
    }

    /** "DISK LAST 10m", "WINDOW", ... -> c.source and c.range. */
    private static void parseSource(String text, Clauses c) {
        String t = text.trim();
        String[] words = t.split("\\s+", 2);
        String range = words.length > 1 ? words[1].trim() : "";
        switch (words[0].toUpperCase(Locale.ROOT)) {
            case "WINDOW":
                if (!range.isEmpty()) {
                    throw new IllegalArgumentException("A time range needs FROM DISK; the window's range is its size."
                            + " e.g. SELECT COUNT FROM DISK " + range + ";");
                }
                c.source = Source.WINDOW;
                return;
            case "DISK":
                c.source = Source.DISK;
                c.range = range.isEmpty() ? null : parseRange(range);
                return;
            default:
                throw new IllegalArgumentException("FROM is followed by WINDOW (the live window) or DISK (the stored trades),"
                        + " got '" + (t.isEmpty() ? "nothing" : words[0]) + "'");
        }
    }

    /** "LAST 10m", "SINCE 12:00", "BETWEEN '2026-11-20 12:00' AND 12:05". */
    static TimeRange parseRange(String text) {
        String[] words = text.split("\\s+", 2);
        String arg = words.length > 1 ? words[1].trim() : "";
        String range = "LAST 10m, SINCE 12:00 or BETWEEN '2026-11-20 12:00' AND '2026-11-20 13:00'";
        switch (words[0].toUpperCase(Locale.ROOT)) {
            case "LAST":
                if (arg.isEmpty()) throw new IllegalArgumentException("LAST needs a duration, e.g. LAST 10m");
                return TimeRange.last(TimeLiterals.parseDuration(arg));
            case "SINCE":
                if (arg.isEmpty()) throw new IllegalArgumentException("SINCE needs a time, e.g. SINCE 12:00");
                return TimeRange.between(TimeLiterals.parseTime(arg), Long.MAX_VALUE, "SINCE " + arg);
            case "BETWEEN": {
                String[] ends = AND.split(arg, -1);
                if (ends.length != 2 || ends[0].isBlank() || ends[1].isBlank()) {
                    throw new IllegalArgumentException("BETWEEN needs two times joined by AND, e.g. BETWEEN 12:00 AND 12:05");
                }
                return TimeRange.between(TimeLiterals.parseTime(ends[0]), TimeLiterals.parseTime(ends[1]),
                        "BETWEEN " + ends[0].trim() + " AND " + ends[1].trim());
            }
            default:
                throw new IllegalArgumentException("Can't read the range '" + text + "'. Expected " + range);
        }
    }

    private static List<Supplier<Aggregator>> parseSelectList(String text) {
        if (text.isBlank()) {
            throw new IllegalArgumentException("SELECT needs * or aggregates, e.g. SELECT * WHERE ticker = AAPL;"
                    + " or SELECT AVERAGE, COUNT;");
        }
        List<Supplier<Aggregator>> out = new ArrayList<>();
        for (String part : text.split(",", -1)) out.add(parseAggregate(part));
        return out;
    }

    /**
     * "AVERAGE, MAX qty, COUNT [GROUP BY symbol]" -> one factory per aggregate.
     * The field defaults to price; GROUP BY applies to every aggregate in the list.
     */
    public static List<Supplier<Aggregator>> parseAggregates(String text) {
        GroupKey by = null;
        Matcher gb = GROUP_BY.matcher(text);
        if (gb.find()) {
            by = parseGroupBy(text.substring(gb.end()));
            text = text.substring(0, gb.start());
        }
        return grouped(parseSelectList(text), by);
    }

    /** The parts after GROUP BY: symbol (or ticker), side and BUCKET(duration), separated by commas. */
    static GroupKey parseGroupBy(String text) {
        String hint = " e.g. SELECT AVERAGE, COUNT GROUP BY symbol; or SELECT OPEN, CLOSE GROUP BY BUCKET(1m), symbol;";
        if (text.isBlank()) throw new IllegalArgumentException("GROUP BY needs symbol, ticker, side or BUCKET(<duration>)," + hint);
        GroupKey.Builder key = new GroupKey.Builder();
        for (String part : text.split(",", -1)) {
            String p = part.trim();
            Matcher b = BUCKET.matcher(p);
            if (b.matches()) {
                key.bucket(TimeLiterals.parseDuration(b.group(1)));
                continue;
            }
            if (!p.matches("[A-Za-z]+")) {
                throw new IllegalArgumentException("GROUP BY goes last (before LIMIT), followed by symbol, ticker, side"
                        + " or BUCKET(<duration>)," + hint);
            }
            FieldFilter.Field field = FieldFilter.Field.fromName(p);
            if (field.numeric) {
                throw new IllegalArgumentException("GROUP BY needs symbol (or ticker), side or BUCKET(<duration>), got "
                        + field.label());
            }
            key.field(field);
        }
        return key.build();
    }

    /** Wraps each aggregate in a GroupByAggregator on {@code by}, or returns them as they are if by is null. */
    public static List<Supplier<Aggregator>> grouped(List<Supplier<Aggregator>> aggs, GroupKey by) {
        if (by == null) return aggs;
        List<Supplier<Aggregator>> out = new ArrayList<>();
        for (Supplier<Aggregator> one : aggs) out.add(() -> new GroupByAggregator(by, one));
        return out;
    }

    /** "AVERAGE", "MAX qty", "COUNT" -> a factory for that aggregate. */
    private static Supplier<Aggregator> parseAggregate(String part) {
        if (part.isBlank()) throw new IllegalArgumentException("Missing an aggregate between commas");
        Matcher m = AGGREGATE.matcher(part);
        if (!m.matches()) {
            throw new IllegalArgumentException("Can't read '" + part.trim() + "'. Expected e.g. AVERAGE, MAX qty, COUNT");
        }
        String name = m.group(1).toUpperCase(Locale.ROOT);
        if (name.equals("COUNT")) {
            if (m.group(2) != null) throw new IllegalArgumentException("COUNT takes no field, just COUNT");
            return CountAgg::new;
        }
        Function<FieldFilter.Field, Aggregator> make;
        switch (name) {
            case "AVERAGE":
            case "AVG":   make = AvgAgg::new; break;
            case "SUM":   make = SumAgg::new; break;
            case "MIN":   make = MinAgg::new; break;
            case "MAX":   make = MaxAgg::new; break;
            case "OPEN":  make = OpenAgg::new; break;
            case "CLOSE": make = CloseAgg::new; break;
            default:
                throw new IllegalArgumentException("Unknown aggregate '" + m.group(1)
                        + "'. Expected AVERAGE, SUM, MIN, MAX, OPEN, CLOSE or COUNT");
        }
        FieldFilter.Field field = m.group(2) == null ? FieldFilter.Field.PRICE : FieldFilter.Field.fromName(m.group(2));
        if (!field.numeric) {
            throw new IllegalArgumentException(name + " needs a numeric field (price or qty), got " + field.label());
        }
        return () -> make.apply(field);
    }

    /**
     * WHERE's condition in FilterParser syntax. A ticker the generator never
     * trades is rejected, since filtering on a typo would quietly match nothing.
     */
    public static Filter parseFilter(String text) {
        if (text.isBlank()) {
            throw new IllegalArgumentException("WHERE needs a condition, e.g. WHERE ticker = AAPL AND price < 200");
        }
        Filter filter = FilterParser.parse(text);
        for (String condition : AND_OR.split(text)) {
            Matcher m = SYMBOL_CONDITION.matcher(condition);
            if (m.matches() && !FinancialDataGenerator.SYMBOLS.contains(m.group(1).toUpperCase(Locale.ROOT))) {
                throw new IllegalArgumentException("Unknown ticker '" + m.group(1) + "'. Expected one of "
                        + String.join(", ", FinancialDataGenerator.SYMBOLS));
            }
        }
        return filter;
    }

    /** current AND extra, flattened so it reads "a AND b AND c" rather than nesting. */
    public static Filter and(Filter current, Filter extra) {
        if (current == Filter.ACCEPT_ALL) return extra;
        List<Filter> parts = new ArrayList<>();
        for (Filter f : List.of(current, extra)) {
            if (f instanceof AndFilter a) parts.addAll(a.getChildren());
            else parts.add(f);
        }
        return new AndFilter(parts);
    }

    /** "SELECT AVERAGE price, COUNT", from the aggregates before GROUP BY; "SELECT *" if there are none. */
    public static String describeSelect(List<Supplier<Aggregator>> aggs) {
        if (aggs.isEmpty()) return "SELECT *";
        StringBuilder sb = new StringBuilder("SELECT ");
        for (int i = 0; i < aggs.size(); i++) {
            if (i > 0) sb.append(", ");
            sb.append(aggs.get(i).get().describe());
        }
        return sb.toString();
    }
}
