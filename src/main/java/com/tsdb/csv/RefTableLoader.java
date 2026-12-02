package com.tsdb.csv;

import com.tsdb.join.RefTable;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/**
 * Loads a CSV file into a {@link RefTable} for {@code LOAD TABLE <name> FROM '<file>'}.
 *
 * The first line is the header and names the columns. One of them must be
 * {@code ticker} or {@code side}; that column is the key the table is
 * joined on. For example:
 * <pre>
 *   ticker,sector,company
 *   AAPL,Tech,Apple
 *   GOOG,Tech,"Alphabet, Inc."
 * </pre>
 * Every row must have one value per column, and each key may appear only
 * once. The whole table is held in memory, so it is capped at
 * {@link #MAX_ROWS} rows; reference tables are small.
 *
 * Errors are IllegalArgumentException with the line number, e.g.
 * "Line 7: ticker AAPL appears twice; each ticker can have only one row".
 * Nothing is returned unless the whole file is valid.
 */
public final class RefTableLoader {

    /** Largest table that can be loaded. */
    public static final int MAX_ROWS = 100_000;

    private RefTableLoader() {}

    public static RefTable load(String name, Path file) throws IOException {
        try (CsvReader csv = CsvReader.open(file)) {
            return load(name, csv);
        }
    }

    public static RefTable load(String name, CsvReader csv) throws IOException {
        List<String> header = csv.next();
        if (header == null) {
            throw new IllegalArgumentException("The file is empty. Its first line must be a header, e.g. ticker,sector");
        }
        boolean hasTicker = false, hasSide = false;
        for (String h : header) {
            hasTicker |= h.equalsIgnoreCase("ticker");
            hasSide |= h.equalsIgnoreCase("side");
        }
        if (!hasTicker && !hasSide) {
            throw new IllegalArgumentException("Line " + csv.lineNumber() + ": the header needs a ticker or side column"
                    + " to join on, e.g. ticker,sector. Got: " + String.join(",", header));
        }
        // With both, the table is keyed on ticker and the builder rejects the side column as a clash.
        String key = hasTicker ? "ticker" : "side";

        RefTable.Builder table;
        try {
            table = RefTable.builder(name, key, header);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Line " + csv.lineNumber() + " (header): " + e.getMessage(), e);
        }
        for (List<String> row; (row = csv.next()) != null; ) {
            if (table.size() == MAX_ROWS) {
                throw new IllegalArgumentException("Line " + csv.lineNumber() + ": more than " + MAX_ROWS
                        + " rows; a reference table has to fit in memory");
            }
            table.addRow(row, csv.lineNumber()); // its messages already start with "Line N:"
        }
        return table.build();
    }
}
