package com.tsdb.shell;

import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The query language's time literals.
 *
 * Durations: a whole number and a unit, e.g. 500ms, 30s, 10m, 2h, 1d.
 *
 * Times, in the local zone, optionally in single or double quotes (needed
 * when there is a space):
 * <pre>
 *   2026-11-20                     midnight at the start of that day
 *   '2026-11-20 12:05'             also 2026-11-20T12:05, with optional :ss and .SSS
 *   12:05                          that time today, also with optional :ss and .SSS
 *   now                            the current time
 * </pre>
 */
public final class TimeLiterals {

    private static final Pattern DURATION = Pattern.compile("^(\\d{1,12})\\s*(ms|s|m|h|d)$", Pattern.CASE_INSENSITIVE);
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("H:mm[:ss[.SSS]]");
    private static final DateTimeFormatter DATE_TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd[ ]['T']H:mm[:ss[.SSS]]");
    private static final String TIME_FORMS = "Expected e.g. 2026-11-20, '2026-11-20 12:05', 12:05:30 or now";

    private TimeLiterals() {}

    /** "10m" -> 600000. */
    public static long parseDuration(String text) {
        Matcher m = DURATION.matcher(text.trim());
        if (!m.matches()) {
            throw new IllegalArgumentException("Can't read the duration '" + text.trim()
                    + "'. Expected a whole number and ms, s, m, h or d, e.g. 30s or 10m");
        }
        long n = Long.parseLong(m.group(1));
        if (n == 0) throw new IllegalArgumentException("A duration must be more than 0, got '" + text.trim() + "'");
        switch (m.group(2).toLowerCase(Locale.ROOT)) {
            case "ms": return n;
            case "s":  return n * 1000L;
            case "m":  return n * 60_000L;
            case "h":  return n * 3_600_000L;
            default:   return n * 86_400_000L;
        }
    }

    /** 600000 -> "10m": the largest unit that divides it exactly. */
    public static String formatDuration(long millis) {
        long[] sizes = {86_400_000L, 3_600_000L, 60_000L, 1000L};
        String[] units = {"d", "h", "m", "s"};
        for (int i = 0; i < sizes.length; i++) {
            if (millis % sizes[i] == 0) return millis / sizes[i] + units[i];
        }
        return millis + "ms";
    }

    /** A time literal as epoch millis in the local zone; see the class comment for the forms. */
    public static long parseTime(String text) {
        String t = unquote(text.trim());
        if (t.equalsIgnoreCase("now")) return System.currentTimeMillis();
        ZoneId zone = ZoneId.systemDefault();
        try {
            if (t.matches("\\d{4}-\\d{2}-\\d{2}")) {
                return LocalDate.parse(t).atStartOfDay(zone).toInstant().toEpochMilli();
            }
            if (t.matches("\\d{4}-\\d{2}-\\d{2}[ T].*")) {
                return LocalDateTime.parse(t, DATE_TIME).atZone(zone).toInstant().toEpochMilli();
            }
            if (t.matches("\\d{1,2}:\\d{2}.*")) {
                return LocalTime.parse(t, TIME).atDate(LocalDate.now(zone)).atZone(zone).toInstant().toEpochMilli();
            }
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("Can't read the time '" + t + "'. " + TIME_FORMS);
        }
        throw new IllegalArgumentException("Can't read the time '" + t + "'. " + TIME_FORMS);
    }

    static String unquote(String t) {
        if (t.length() >= 2 && (t.charAt(0) == '\'' || t.charAt(0) == '"') && t.charAt(t.length() - 1) == t.charAt(0)) {
            return t.substring(1, t.length() - 1).trim();
        }
        return t;
    }
}
