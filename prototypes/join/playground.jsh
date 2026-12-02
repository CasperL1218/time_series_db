// Join playground: try the join engine and CSV loaders before the shell commands exist.
//
// From the repository's top folder:
//   rm -rf out && javac -d out $(find src/main/java src/test/java -name "*.java")
//   jshell --class-path out prototypes/join/playground.jsh
//
// It loads samples/sectors.csv as a table, loads samples/trades.csv into a
// throwaway database, and runs joins over it. At the end you're left at the
// jshell> prompt with everything defined, so you can keep experimenting.

import com.tsdb.csv.*;
import com.tsdb.join.*;
import com.tsdb.storage.*;
import com.tsdb.data.*;
import com.tsdb.filter.*;
import com.tsdb.shell.*;
import java.nio.file.*;
import java.util.*;

// 1. LOAD TABLE sectors FROM 'samples/sectors.csv';
RefTable sectors = RefTableLoader.load("sectors", Path.of("samples/sectors.csv"));
System.out.println("Loaded table: " + sectors);

// 2. LOAD CSV 'samples/trades.csv' INTO history;   (a temporary folder, so ./data is untouched)
Path dir = Files.createTempDirectory("tsdb-play");
DiskStore history = DiskStore.open(dir, DiskStore.Options.defaults());
TradeCsvLoader.Result loaded = TradeCsvLoader.load(Path.of("samples/trades.csv"), history);
System.out.println("Loaded " + loaded.rows + " trades into a database at " + dir);

// 3. ... FROM history JOIN sectors ON ticker GROUP BY sector   (by hand: what DiskQuery will do)
Join join = new Join(sectors, "ticker");
Map<String, Integer> countBySector = new TreeMap<>();
int unmatched = 0;
try (RecordCursor c = history.scanAll()) {
    while (c.hasNext()) {
        DataPoint p = c.next();
        if (!join.matches(p)) { unmatched++; continue; }        // inner join: skip trades with no row
        countBySector.merge(join.column(p, "sector"), 1, Integer::sum);
    }
}
System.out.println("\nCOUNT(*) GROUP BY sector: " + countBySector + "   (" + unmatched + " trades had no row: TSLA)");

// 4. The real query engine, with the join applied as a filter in front of WHERE.
//    This is the stopgap from the ticket (step 6), so the output is a real query result table.
Filter joinFilter = new Filter() {
    public boolean test(DataPoint p) { return join.matches(p); }
    public String describe() { return join.describe(); }
};
void run(String query, Filter extraWhere) {
    // query is what you'd type after SELECT, e.g. "AVG(price), COUNT(*) FROM history GROUP BY ticker"
    QueryParser.Clauses c = QueryParser.parseClauses(query, false);
    List<Filter> parts = new ArrayList<>(List.of(joinFilter));
    if (c.where != null) parts.add(c.where);
    if (extraWhere != null) parts.add(extraWhere);
    DiskQuery q = new DiskQuery(c.database, c.range, new AndFilter(parts), c.select, c.groupBy, c.limit);
    System.out.println("\nSELECT " + query + "   + " + join.describe() + (extraWhere == null ? "" : " WHERE " + extraWhere.describe()));
    q.print(q.run(history), System.out);
}

run("AVG(price), COUNT(*) FROM history GROUP BY ticker", null);              // TSLA is gone: no row in sectors
run("COUNT(*), AVG(price) FROM history", join.columnFilter("sector", "=", "Tech"));
run("* FROM history LIMIT 5", join.columnFilter("sector", "=", "Retail"));

System.out.println("""

    Try your own, e.g.:
      run("MAX(price) FROM history GROUP BY side", join.columnFilter("sector", "!=", "Tech"));
      join.column(new DataPoint(0, "GOOG", 1, 1, DataPoint.Side.BUY), "company");
      RefTableLoader.load("bad", Path.of("some.csv"));   // see the error messages
    Type /exit to quit.
    """);
