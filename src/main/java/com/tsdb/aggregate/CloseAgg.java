package com.tsdb.aggregate;

import com.tsdb.data.DataPoint;
import com.tsdb.filter.FieldFilter;

/**
 * The newest point's value in the window: the "close" of an OHLC bar.
 * Eviction removes the oldest point, so the newest only goes away when the
 * window empties.
 */
public final class CloseAgg extends FieldAggregator {

    private double last = Double.NaN;
    private long n = 0;

    public CloseAgg(FieldFilter.Field field) { super(field); }

    @Override public void onInsert(DataPoint p) { last = value(p); n++; }

    @Override public void onEvict(DataPoint p) {
        if (--n == 0) last = Double.NaN;
    }

    @Override public double result() { return last; }

    @Override protected String name() { return "CLOSE"; }
}
