package com.tsdb.shell;

import com.tsdb.aggregate.Aggregator;
import com.tsdb.aggregate.AvgAgg;
import com.tsdb.aggregate.CloseAgg;
import com.tsdb.aggregate.CountAgg;
import com.tsdb.aggregate.GroupByAggregator;
import com.tsdb.aggregate.GroupKey;
import com.tsdb.aggregate.MaxAgg;
import com.tsdb.aggregate.MinAgg;
import com.tsdb.aggregate.OpenAgg;
import com.tsdb.aggregate.SumAgg;
import com.tsdb.data.FinancialDataGenerator;
import com.tsdb.filter.AndFilter;
import com.tsdb.filter.FieldFilter;
import com.tsdb.filter.Filter;
import com.tsdb.filter.FilterParser;
import com.tsdb.join.Join;
import com.tsdb.join.RefTable;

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
 *   SELECT ( * | aggregates ) FROM source [WHERE condition] [GROUP BY group] [LIMIT n]
 *   ALSO [SELECT aggregates] [WHERE condition] [GROUP BY group] [LIMIT n]   -- at least one clause
 *
 *   aggregates := aggregate ( , aggregate )*
 *   aggregate  := ( AVG | SUM | MIN | MAX | OPEN | CLOSE ) ( price | qty )  |  COUNT(*)
 *   source     := LOCAL                                 -- the live window, in memory
 *               | database [ LAST duration | BETWEEN time AND time ] [ JOIN table ON key ]
 *                                                       -- a stored database, optionally joined
 *   key        := ticker | side                         -- the loaded table's key column
 *   group      := part ( , part )*      part := ticker | side | BUCKET(duration) | column
 * </pre>
 * Clauses go in that order. Durations and times are {@link TimeLiterals}.
 * With a JOIN, WHERE and GROUP BY may also name the table's columns
 * ({@code WHERE sector = Tech GROUP BY sector}); they are text, so WHERE
 * allows only = and != on them. FROM is therefore read before WHERE and
 * GROUP BY, whose columns depend on it.
 *
 * Nothing here touches the engines or the store: tables and stored tickers
 * are looked up through a {@link Catalog}, and the result is a
 * {@link Clauses} that the shell runs.
 */
public final class QueryParser {

    /** Every aggregate name, for spotting one that is in the wrong place. */
    public static final Set<String> AGGREGATES = Set.of("AVG", "SUM", "MIN", "MAX", "OPEN", "CLOSE", "COUNT");

    private static final Pattern SELECT_KEYWORD = Pattern.compile("^SELECT(?:\\s|$)", Pattern.CASE_INSENSITIVE);
    private static final Pattern WHERE = Pattern.compile("(?:^|\\s)WHERE(?:\\s|$)", Pattern.CASE_INSENSITIVE);
    private static final Pattern FROM = Pattern.compile("(?:^|\\s)FROM(?:\\s|$)", Pattern.CASE_INSENSITIVE);
    private static final Pattern LIMIT_AT_END = Pattern.compile("\\s+LIMIT\\s+(\\S+)\\s*$", Pattern.CASE_INSENSITIVE);
    private static final Pattern LIMIT = Pattern.compile("(?:^|\\s)LIMIT(?:\\s|$)", Pattern.CASE_INSENSITIVE);
    private static final Pattern GROUP_BY = Pattern.compile("\\s+GROUP\\s+BY(?:\\s+|$)", Pattern.CASE_INSENSITIVE);
    // An aggregate name (or SELECT) inside a condition means the clauses are out of order.
    private static final Pattern AGGREGATE_NAME = Pattern.compile(
            "(?:^|\\s)(?:SELECT|" + String.join("|", AGGREGATES) + ")\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern JOIN = Pattern.compile("(?:^|\\s)JOIN(?:\\s|$)", Pattern.CASE_INSENSITIVE);
    private static final Pattern JOIN_CLAUSE = Pattern.compile("^(\\S+)\\s+ON\\s+(\\S+)$", Pattern.CASE_INSENSITIVE);
    private static final String JOIN_FORM = "JOIN <table> ON ticker, right after the database and its range,"
            + " e.g. SELECT COUNT(*) FROM main LAST 1h JOIN sectors ON ticker GROUP BY sector;";
    private static final Pattern AND = Pattern.compile("\\s+AND\\s+", Pattern.CASE_INSENSITIVE);
    private static final Pattern AND_OR = Pattern.compile("\\s+(?:AND|OR)\\s+", Pattern.CASE_INSENSITIVE);
    private static final Pattern TICKER_CONDITION = Pattern.compile(
            "^\\s*ticker\\s*(?:==|!=|=)\\s*['\"]?([A-Za-z]+)['\"]?\\s*$", Pattern.CASE_INSENSITIVE);
    private static final Pattern AGGREGATE = Pattern.compile("^\\s*([A-Za-z]+)\\s*\\(\\s*([A-Za-z]*|\\*)\\s*\\)\\s*$");
    private static final Pattern BUCKET = Pattern.compile("^BUCKET\\s*\\(\\s*([^)]*?)\\s*\\)$", Pattern.CASE_INSENSITIVE);
    private static final String AGGREGATE_FORMS = "e.g. AVG(price), MAX(qty), COUNT(*)";
    private static final String FROM_HINT = "FROM LOCAL (the live window) or FROM <database> (stored trades, e.g. FROM main)";

    private QueryParser() {}

    /** Where a query reads its trades from. */
    public enum Source {
        /** The live sliding window, in memory; the query is standing and VIEW watches it. */
        LOCAL,
        /** A stored database; the query runs once over a scan of its log. */
        DATABASE
    }

    /**
     * A time range over the stored log: LAST d or BETWEEN t1 AND t2.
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
        public Source source;                     // SELECT only (required there); null for ALSO
        public String database;                   // with Source.DATABASE: its name, lower case
        public TimeRange range;                   // only with a database; null = the whole log
        public Join join;                         // only with a database; null = no JOIN
        public List<Supplier<Aggregator>> select; // an empty list for SELECT *
        public Filter where;
        public GroupKey groupBy;
        public Integer limit;
    }

    /** {@link #parseClauses(String, boolean, Catalog, DiskQuery)} with no tables loaded and nothing stored. */
    public static Clauses parseClauses(String text, boolean also) {
        return parseClauses(text, also, Catalog.NONE, null);
    }

    /**
     * The clauses after SELECT or after ALSO (see the class comment).
     * Throws IllegalArgumentException, with a message saying what to type
     * instead, for anything malformed.
     *
     * @param catalog the loaded tables and stored tickers the text may name
     * @param last    for ALSO on a database query, the query it adds to: its
     *                join and database are the ones WHERE and GROUP BY see.
     *                Null for SELECT, and for ALSO on the live query.
     */
    public static Clauses parseClauses(String text, boolean also, Catalog catalog, DiskQuery last) {
        Clauses c = new Clauses();
        String rest = " " + text.trim(); // the clause patterns need whitespace before their keyword

        Matcher lim = LIMIT_AT_END.matcher(rest);
        if (lim.find()) {
            c.limit = parseLimit(lim.group(1));
            rest = rest.substring(0, lim.start());
        }
        if (LIMIT.matcher(rest).find()) {
            throw new IllegalArgumentException("LIMIT goes last, followed by a number, e.g. SELECT * FROM main LIMIT 20;");
        }

        // WHERE and GROUP BY are cut off here but parsed after FROM: a JOIN decides which columns they may name.
        String groupBy = null;
        Matcher gb = GROUP_BY.matcher(rest);
        if (gb.find()) {
            groupBy = rest.substring(gb.end());
            rest = rest.substring(0, gb.start());
        }
        rest = rest.trim();

        String select = rest;
        String condition = null;
        Matcher w = WHERE.matcher(rest);
        if (w.find()) {
            select = rest.substring(0, w.start()).trim();
            condition = rest.substring(w.end());
            if (AGGREGATE_NAME.matcher(condition).find()) {
                throw new IllegalArgumentException("Aggregates go after SELECT, before FROM,"
                        + " e.g. SELECT AVG(price) FROM LOCAL WHERE side = BUY;");
            }
            if (FROM.matcher(condition).find()) {
                throw new IllegalArgumentException("FROM goes before WHERE, e.g. SELECT COUNT(*) FROM main WHERE ticker = AAPL;");
            }
            if (WHERE.matcher(condition).find()) {
                throw new IllegalArgumentException("WHERE appears twice; join conditions with AND / OR");
            }
            if (JOIN.matcher(condition).find()) {
                throw new IllegalArgumentException("JOIN goes before WHERE: " + JOIN_FORM);
            }
        }

        Matcher f = FROM.matcher(select);
        if (f.find()) {
            if (also) {
                throw new IllegalArgumentException("ALSO keeps the query's FROM; start a new SELECT to read from somewhere else");
            }
            parseSource(select.substring(f.end()), c, catalog);
            select = select.substring(0, f.start()).trim();
        } else if (!also) {
            throw new IllegalArgumentException("SELECT needs " + FROM_HINT + ", e.g. SELECT COUNT(*) FROM LOCAL;");
        }

        Join join = also ? (last == null ? null : last.join()) : c.join;
        String database = also ? (last == null ? null : last.database()) : c.database;
        if (condition != null) c.where = parseFilter(condition, join, database, catalog);
        if (groupBy != null) c.groupBy = parseGroupBy(groupBy, join);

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

    /** "main LAST 10m", "LOCAL", "main LAST 10m JOIN sectors ON ticker", ... -> c.source, c.database, c.range and c.join. */
    private static void parseSource(String text, Clauses c, Catalog catalog) {
        // JOIN is split off first: BETWEEN ... AND ... has an AND of its own, so the range can't be found by its end.
        String joined = null;
        Matcher j = JOIN.matcher(text);
        if (j.find()) {
            joined = text.substring(j.end()).trim();
            text = text.substring(0, j.start());
        }
        parseDatabase(text, c);
        if (joined == null) return;
        if (c.source == Source.LOCAL) {
            throw new IllegalArgumentException("JOIN works with a saved database for now, not the live window,"
                    + " e.g. SELECT COUNT(*) FROM main JOIN sectors ON ticker GROUP BY sector;");
        }
        if (JOIN.matcher(joined).find()) throw new IllegalArgumentException("A query can JOIN one table");
        Matcher m = JOIN_CLAUSE.matcher(joined);
        if (!m.matches()) throw new IllegalArgumentException("Write a join as " + JOIN_FORM);
        c.join = new Join(catalog.table(m.group(1)), m.group(2));
    }

    /** "main LAST 10m", "LOCAL", ... -> c.source, c.database and c.range. */
    private static void parseDatabase(String text, Clauses c) {
        String t = text.trim();
        String[] words = t.split("\\s+", 2);
        String range = words.length > 1 ? words[1].trim() : "";
        switch (words[0].toUpperCase(Locale.ROOT)) {
            case "LOCAL":
                if (!range.isEmpty()) {
                    throw new IllegalArgumentException("A time range needs a database; the live window's range is its size."
                            + " e.g. SELECT COUNT(*) FROM main " + range + ";");
                }
                c.source = Source.LOCAL;
                return;
            default:
                if (t.isEmpty()) throw new IllegalArgumentException("FROM is followed by " + FROM_HINT.substring(5));
                c.source = Source.DATABASE;
                c.database = Databases.checkName(words[0]);
                c.range = range.isEmpty() ? null : parseRange(range);
        }
    }

    /** "LAST 10m", "BETWEEN '2026-11-20 12:00' AND 12:05". */
    static TimeRange parseRange(String text) {
        String[] words = text.split("\\s+", 2);
        String arg = words.length > 1 ? words[1].trim() : "";
        String range = "LAST 10m or BETWEEN '2026-11-20 12:00' AND now";
        switch (words[0].toUpperCase(Locale.ROOT)) {
            case "LAST":
                if (arg.isEmpty()) throw new IllegalArgumentException("LAST needs a duration, e.g. LAST 10m");
                return TimeRange.last(TimeLiterals.parseDuration(arg));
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
            throw new IllegalArgumentException("SELECT needs * or aggregates, e.g. SELECT * FROM LOCAL;"
                    + " or SELECT AVG(price), COUNT(*) FROM LOCAL;");
        }
        List<Supplier<Aggregator>> out = new ArrayList<>();
        for (String part : text.split(",", -1)) out.add(parseAggregate(part));
        return out;
    }

    /**
     * "AVG(price), MAX(qty), COUNT(*) [GROUP BY ticker]" -> one factory per
     * aggregate; GROUP BY applies to every aggregate in the list.
     */
    public static List<Supplier<Aggregator>> parseAggregates(String text) {
        GroupKey by = null;
        Matcher gb = GROUP_BY.matcher(text);
        if (gb.find()) {
            by = parseGroupBy(text.substring(gb.end()), null);
            text = text.substring(0, gb.start());
        }
        return grouped(parseSelectList(text), by);
    }

    /**
     * The parts after GROUP BY: ticker, side, BUCKET(duration) and, with a
     * join, the joined table's columns, separated by commas.
     */
    static GroupKey parseGroupBy(String text, Join join) {
        String hint = " e.g. GROUP BY ticker or GROUP BY BUCKET(1m), ticker";
        if (text.isBlank()) throw new IllegalArgumentException("GROUP BY needs ticker, side or BUCKET(<duration>)," + hint);
        GroupKey.Builder key = new GroupKey.Builder();
        for (String part : text.split(",", -1)) {
            String p = part.trim();
            Matcher b = BUCKET.matcher(p);
            if (b.matches()) {
                key.bucket(TimeLiterals.parseDuration(b.group(1)));
                continue;
            }
            if (!p.matches("[A-Za-z][A-Za-z0-9_]*")) {
                throw new IllegalArgumentException("GROUP BY goes last (before LIMIT), followed by ticker, side"
                        + " or BUCKET(<duration>)," + hint);
            }
            if (isJoinedColumn(p, join)) {
                key.column(p.toLowerCase(Locale.ROOT), join.keyFunction(p));
                continue;
            }
            FieldFilter.Field field = FieldFilter.Field.fromName(p);
            if (field.numeric) {
                throw new IllegalArgumentException("GROUP BY needs ticker, side or BUCKET(<duration>), got " + field.label());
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

    /** "AVG(price)", "MAX(qty)", "COUNT(*)" -> a factory for that aggregate. */
    private static Supplier<Aggregator> parseAggregate(String part) {
        if (part.isBlank()) throw new IllegalArgumentException("Missing an aggregate between commas");
        Matcher m = AGGREGATE.matcher(part);
        if (!m.matches()) {
            throw new IllegalArgumentException("Can't read '" + part.trim() + "'. Write aggregates as " + AGGREGATE_FORMS);
        }
        String name = m.group(1).toUpperCase(Locale.ROOT);
        String arg = m.group(2);
        if (name.equals("COUNT")) {
            if (!arg.equals("*")) throw new IllegalArgumentException("COUNT counts trades: write COUNT(*)");
            return CountAgg::new;
        }
        Function<FieldFilter.Field, Aggregator> make;
        switch (name) {
            case "AVG":   make = AvgAgg::new; break;
            case "SUM":   make = SumAgg::new; break;
            case "MIN":   make = MinAgg::new; break;
            case "MAX":   make = MaxAgg::new; break;
            case "OPEN":  make = OpenAgg::new; break;
            case "CLOSE": make = CloseAgg::new; break;
            default:
                throw new IllegalArgumentException("Unknown aggregate '" + m.group(1)
                        + "'. Expected AVG, SUM, MIN, MAX, OPEN, CLOSE or COUNT");
        }
        if (arg.isEmpty() || arg.equals("*")) {
            throw new IllegalArgumentException(name + " needs a field: " + name + "(price) or " + name + "(qty)");
        }
        FieldFilter.Field field = FieldFilter.Field.fromName(arg);
        if (!field.numeric) {
            throw new IllegalArgumentException(name + " needs a numeric field (price or qty), got " + field.label());
        }
        return () -> make.apply(field);
    }

    /**
     * True if {@code name} should be read as a column of the joined table: there is a join and it isn't a
     * trade field (the table's key is one, so it stays the trade's own ticker or side).
     */
    private static boolean isJoinedColumn(String name, Join join) {
        return join != null && !RefTable.TRADE_FIELDS.contains(name.toLowerCase(Locale.ROOT));
    }

    /**
     * WHERE's condition in FilterParser syntax, plus the joined table's
     * columns if there is a join. A ticker that is neither one the generator
     * trades nor stored in the database being queried (trades loaded from a
     * CSV can have others) is rejected, since filtering on a typo would
     * quietly match nothing.
     *
     * @param database the database being queried; null for the live window
     */
    private static Filter parseFilter(String text, Join join, String database, Catalog catalog) {
        if (text.isBlank()) {
            throw new IllegalArgumentException("WHERE needs a condition, e.g. WHERE ticker = AAPL AND price < 200");
        }
        Filter filter = FilterParser.parse(text, (column, op, value) ->
                isJoinedColumn(column, join) ? join.columnFilter(column, op, value) : null);
        for (String condition : AND_OR.split(text)) {
            Matcher m = TICKER_CONDITION.matcher(condition);
            if (!m.matches()) continue;
            String ticker = m.group(1).toUpperCase(Locale.ROOT);
            if (FinancialDataGenerator.SYMBOLS.contains(ticker)) continue;
            if (database != null && catalog.hasTicker(database, ticker)) continue;
            throw new IllegalArgumentException("Unknown ticker '" + m.group(1) + "'. Expected one of "
                    + String.join(", ", FinancialDataGenerator.SYMBOLS)
                    + (database == null ? "" : ", or a ticker stored in " + database));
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

    /** "SELECT AVG(price), COUNT(*)", from the aggregates before GROUP BY; "SELECT *" if there are none. */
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
