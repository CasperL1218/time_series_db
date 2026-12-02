package com.tsdb.aggregate;

import com.tsdb.data.DataPoint;
import com.tsdb.filter.FieldFilter;

/**
 * Base for aggregators over one numeric field (price or qty) of each
 * {@link DataPoint}. Subclasses maintain their running state; this class
 * owns the field choice, the value lookup and the "NAME(field)" label.
 */
abstract class FieldAggregator implements Aggregator {

    protected final FieldFilter.Field field;

    protected FieldAggregator(FieldFilter.Field field) {
        if (field == null || !field.numeric) {
            throw new IllegalArgumentException(name() + " needs a numeric field (price or qty), got "
                    + (field == null ? "null" : field.label()));
        }
        this.field = field;
    }

    /** The aggregate's name, as typed in the shell, e.g. "AVG". */
    protected abstract String name();

    /** The numeric value of this aggregator's field for the given point. */
    protected final double value(DataPoint p) {
        switch (field) {
            case PRICE:    return p.getPrice();
            case QUANTITY: return p.getQuantity();
            default: throw new AssertionError(field);
        }
    }

    @Override
    public String describe() {
        return name() + "(" + field.label() + ")";
    }
}
