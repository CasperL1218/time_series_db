package com.tsdb.shell;

import com.tsdb.join.RefTable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The reference tables loaded with LOAD TABLE, by name, so that
 * {@code JOIN sectors} can find the table called "sectors". Names follow the
 * same rules as database names: case-insensitive, kept in lower case.
 *
 * Tables live in memory only: they are gone after EXIT and have to be
 * loaded again.
 *
 * Not thread-safe: the shell calls it from its prompt thread only. The
 * tables it hands out are immutable.
 */
public final class Tables {

    private final Map<String, RefTable> tables = new TreeMap<>();

    /** A valid table name in lower case, or IllegalArgumentException saying why it isn't one. */
    public static String checkName(String name) {
        return Databases.checkName(name, "table");
    }

    /** Keeps a loaded table under its own name. A name already taken is an error: tables never change once loaded. */
    public void add(RefTable table) {
        String n = checkName(table.name());
        if (tables.containsKey(n)) {
            throw new IllegalArgumentException("A table named '" + n + "' is already loaded. DROP TABLE " + n + "; first");
        }
        tables.put(n, table);
    }

    public boolean contains(String name) {
        return tables.containsKey(checkName(name));
    }

    /** The table with this name, or IllegalArgumentException saying how to load one. */
    public RefTable get(String name) {
        String n = checkName(name);
        RefTable t = tables.get(n);
        if (t == null) {
            throw new IllegalArgumentException("No table named '" + n + "'. LOAD TABLE " + n
                    + " FROM '<file.csv>'; loads one, SHOW TABLES; lists them");
        }
        return t;
    }

    /** Forgets the table and returns it. Queries already using it keep their copy. */
    public RefTable drop(String name) {
        RefTable t = get(name);
        tables.remove(checkName(name));
        return t;
    }

    /** Every loaded table, sorted by name. */
    public List<RefTable> all() {
        return new ArrayList<>(tables.values());
    }
}
