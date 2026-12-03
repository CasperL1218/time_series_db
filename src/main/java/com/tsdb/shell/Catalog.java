package com.tsdb.shell;

import com.tsdb.join.RefTable;

/**
 * What a query can refer to by name beyond its own text: the tables loaded
 * with LOAD TABLE, and the tickers stored in a database. The shell supplies
 * the real one; the parser only asks questions, so it never touches the
 * store itself.
 */
public interface Catalog {

    /** The loaded table with this name, or IllegalArgumentException saying how to load one. */
    RefTable table(String name);

    /** True if the database holds at least one trade with this ticker (upper case). */
    boolean hasTicker(String database, String ticker);

    /** Nothing loaded and nothing stored: for parsing text on its own. */
    Catalog NONE = new Catalog() {
        @Override
        public RefTable table(String name) {
            return new Tables().get(name);
        }

        @Override
        public boolean hasTicker(String database, String ticker) {
            return false;
        }
    };
}
