package com.tsdb.csv;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads a CSV file one record at a time. It holds only the current record
 * in memory, so files of any size can be streamed.
 *
 * Follows RFC 4180, plus what hand-written files need:
 * <ul>
 *   <li>Values are separated by commas; records end at \n, \r\n or \r.</li>
 *   <li>A value in double quotes may contain commas, line breaks and quotes,
 *       written as two quotes: {@code "Alphabet, ""Google"" Inc."}.</li>
 *   <li>Spaces around values are trimmed, and spaces before an opening
 *       quote or after a closing one are ignored. Spaces inside quotes are kept.</li>
 *   <li>Blank lines are skipped. A UTF-8 byte order mark at the start is ignored.</li>
 * </ul>
 * Malformed input throws IllegalArgumentException starting with
 * "Line N:", where N is the line the problem is on.
 *
 * Not thread-safe.
 */
public final class CsvReader implements AutoCloseable {

    private final Reader in;
    private long line = 1;        // line the reader is on
    private long recordLine = 0;  // line the last record returned started on
    private int pushedBack = -2;  // one character of lookahead; -2 = none
    private boolean started;      // past the byte order mark check

    public CsvReader(Reader in) {
        this.in = in instanceof BufferedReader ? in : new BufferedReader(in);
    }

    /** Opens a UTF-8 file. */
    public static CsvReader open(Path file) throws IOException {
        return new CsvReader(Files.newBufferedReader(file, StandardCharsets.UTF_8));
    }

    /** The line the record returned by the last {@link #next} call started on (1-based). */
    public long lineNumber() {
        return recordLine;
    }

    /** The next record's values, or null at the end of the input. */
    public List<String> next() throws IOException {
        while (true) {
            int c = read();
            if (c == -1) return null;
            unread(c);
            long start = line;
            Parsed r = parseRecord();
            if (r.blank) continue;
            recordLine = start;
            return r.cells;
        }
    }

    @Override
    public void close() throws IOException {
        in.close();
    }

    private static final class Parsed {
        final List<String> cells = new ArrayList<>();
        boolean blank = true; // the line had nothing but spaces
    }

    /** Reads one record, through its line break (or the end of the input). */
    private Parsed parseRecord() throws IOException {
        Parsed r = new Parsed();
        while (true) {
            int c = read();
            while (c == ' ' || c == '\t') c = read();

            StringBuilder value = new StringBuilder();
            if (c == '"') {
                r.blank = false;
                long opened = line;
                while (true) {
                    c = read();
                    if (c == -1) throw error(opened, "a quoted value is never closed");
                    if (c == '"') {
                        int d = read();
                        if (d == '"') {
                            value.append('"'); // "" inside quotes is one quote
                            continue;
                        }
                        c = d;
                        break;
                    }
                    if (c == '\r') {
                        int d = read();
                        if (d != '\n') unread(d);
                        c = '\n';
                    }
                    if (c == '\n') line++;
                    value.append((char) c);
                }
                while (c == ' ' || c == '\t') c = read();
                if (c != ',' && c != '\n' && c != '\r' && c != -1) {
                    throw error(line, "unexpected text after a closing quote");
                }
                r.cells.add(value.toString());
            } else {
                while (c != ',' && c != '\n' && c != '\r' && c != -1) {
                    if (c == '"') {
                        throw error(line, "a quote inside an unquoted value; quote the whole value and"
                                + " write the quote twice, e.g. \"5'10\"\"\"");
                    }
                    value.append((char) c);
                    c = read();
                }
                String v = value.toString().trim();
                if (!v.isEmpty() || c == ',') r.blank = false;
                r.cells.add(v);
            }

            if (c == ',') continue;
            if (c == '\r') {
                int d = read();
                if (d != '\n') unread(d);
            }
            if (c == '\n' || c == '\r') line++;
            return r;
        }
    }

    private int read() throws IOException {
        if (pushedBack != -2) {
            int c = pushedBack;
            pushedBack = -2;
            return c;
        }
        int c = in.read();
        if (!started) {
            started = true;
            if (c == '﻿') c = in.read(); // byte order mark
        }
        return c;
    }

    private void unread(int c) {
        pushedBack = c;
    }

    private static IllegalArgumentException error(long line, String problem) {
        return new IllegalArgumentException("Line " + line + ": " + problem);
    }
}
