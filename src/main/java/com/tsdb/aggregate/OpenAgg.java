package com.tsdb.aggregate;

import com.tsdb.data.DataPoint;
import com.tsdb.filter.FieldFilter;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * The oldest point's value in the window: the "open" of an OHLC bar.
 *
 * Over a sliding window the oldest point changes as points are evicted, so
 * this keeps every point's value in arrival order; eviction is FIFO
 * ({@link Aggregator#onEvict}), so the front is always the oldest. Over a
 * disk scan nothing is evicted and only the first value matters.
 */
public final class OpenAgg extends FieldAggregator {

    private final Deque<Double> values = new ArrayDeque<>();

    public OpenAgg(FieldFilter.Field field) { super(field); }

    @Override public void onInsert(DataPoint p) { values.addLast(value(p)); }
    @Override public void onEvict(DataPoint p)  { values.pollFirst(); }

    @Override public double result() { return values.isEmpty() ? Double.NaN : values.peekFirst(); }

    @Override protected String name() { return "OPEN"; }
}
