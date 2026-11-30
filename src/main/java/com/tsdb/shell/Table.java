package com.tsdb.shell;

import java.io.PrintStream;
import java.util.List;

/**
 * Plain-ASCII result tables, in the style of a SQL client:
 * <pre>
 *   +--------+----------+------------+
 *   | ticker | COUNT(*) | AVG(price) |
 *   +--------+----------+------------+
 *   | AAPL   |      323 |     319.74 |
 *   +--------+----------+------------+
 * </pre>
 * ASCII only, so it lines up in every terminal, including the Windows
 * console. A table is either fitted to rows known up front ({@link #fit}),
 * or given fixed widths so rows can be printed one at a time as a live view
 * produces them ({@link #fixed}); a cell wider than its column just pushes
 * the rest of its row over.
 */
public final class Table {

    private final List<String> headers;
    private final boolean[] right; // right-align this column (numbers)
    private final int[] width;

    private Table(List<String> headers, boolean[] right, int[] width) {
        this.headers = List.copyOf(headers);
        this.right = right.clone();
        this.width = width;
    }

    /** Columns as wide as their header or widest cell. */
    public static Table fit(List<String> headers, boolean[] right, List<List<String>> rows) {
        int[] w = new int[headers.size()];
        for (int i = 0; i < w.length; i++) w[i] = headers.get(i).length();
        for (List<String> row : rows) {
            for (int i = 0; i < w.length; i++) w[i] = Math.max(w[i], row.get(i).length());
        }
        return new Table(headers, right, w);
    }

    /** Columns at least {@code minWidth[i]} wide (and never narrower than their header), for rows printed later. */
    public static Table fixed(List<String> headers, boolean[] right, int[] minWidth) {
        int[] w = new int[headers.size()];
        for (int i = 0; i < w.length; i++) w[i] = Math.max(headers.get(i).length(), minWidth[i]);
        return new Table(headers, right, w);
    }

    /** "+------+-----+" */
    public String border() {
        StringBuilder sb = new StringBuilder("+");
        for (int w : width) sb.append("-".repeat(w + 2)).append('+');
        return sb.toString();
    }

    /** "| a    |   1 |" */
    public String row(List<String> cells) {
        StringBuilder sb = new StringBuilder("|");
        for (int i = 0; i < width.length; i++) {
            String c = cells.get(i);
            String pad = " ".repeat(Math.max(0, width[i] - c.length()));
            sb.append(' ').append(right[i] ? pad + c : c + pad).append(" |");
        }
        return sb.toString();
    }

    /** Top border, the header row and the border under it. */
    public void printHeader(PrintStream out) {
        out.println(border());
        out.println(row(headers));
        out.println(border());
    }

    /** The whole table: header, every row, bottom border. */
    public void print(PrintStream out, List<List<String>> rows) {
        printHeader(out);
        for (List<String> r : rows) out.println(row(r));
        out.println(border());
    }

    /** "1 trade", "3 trades". */
    public static String count(long n, String noun) {
        return n + " " + noun + (n == 1 ? "" : "s");
    }

    /** A value as a table shows it: whole numbers without decimals (the 1e15 cap keeps the long cast exact), others to 2 places. */
    public static String fmt(double v) {
        return v == Math.rint(v) && Math.abs(v) < 1e15 ? String.valueOf((long) v) : String.format("%.2f", v);
    }
}
