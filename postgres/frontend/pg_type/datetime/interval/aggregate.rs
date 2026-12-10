//! `sum` and `avg` of intervals: PostgreSQL's `interval_avg_accum`,
//! `interval_sum` and `interval_avg` of timestamp.c.

use super::{interval_divide, interval_out_of_range, interval_plus, Interval};
use turso_core::native_ext::{Aggregate, AggregateFunction};
use turso_core::types::IOResultOr;
use turso_core::{ExternalFunc, IOResult, OpenOptions, Result, Value};

pub(crate) const INTERVAL_SUM: &str = "pg_interval_sum";
pub(crate) const INTERVAL_AVG: &str = "pg_interval_avg";

#[derive(Debug, Clone, Copy)]
struct IntervalAggregate {
    average: bool,
}

/// The state of the aggregate: the sum of the finite values and how many
/// there are, and how many infinite values of each sign.
#[derive(Debug)]
struct IntervalTotal {
    average: bool,
    sum: Interval,
    finite: i64,
    positive_infinite: i64,
    negative_infinite: i64,
}

impl AggregateFunction for IntervalAggregate {
    type Accumulator = IntervalTotal;

    fn create_accumulator(&self) -> Result<IntervalTotal> {
        Ok(IntervalTotal {
            average: self.average,
            sum: Interval {
                month: 0,
                day: 0,
                time: 0,
            },
            finite: 0,
            positive_infinite: 0,
            negative_infinite: 0,
        })
    }
}

impl IntervalTotal {
    fn infinity(&self) -> Result<Option<Interval>> {
        match (self.positive_infinite > 0, self.negative_infinite > 0) {
            (true, true) => Err(interval_out_of_range()),
            (true, false) => Ok(Some(Interval::NOEND)),
            (false, true) => Ok(Some(Interval::NOBEGIN)),
            (false, false) => Ok(None),
        }
    }
}

impl Aggregate for IntervalTotal {
    fn step(&mut self, args: &[Value]) -> IOResultOr<()> {
        let [value] = args else {
            unreachable!("sum and avg take one argument");
        };
        if matches!(value, Value::Null) {
            return Ok(IOResult::Done(()));
        }
        let interval = Interval::from_value(value)?;
        if interval.is_nobegin() {
            self.negative_infinite += 1;
        } else if interval.is_noend() {
            self.positive_infinite += 1;
        } else {
            self.sum = interval_plus(self.sum, interval)?;
            self.finite += 1;
        }
        Ok(IOResult::Done(()))
    }

    fn finalize(&mut self) -> IOResultOr<Value> {
        if self.finite + self.positive_infinite + self.negative_infinite == 0 {
            return Ok(IOResult::Done(Value::Null));
        }
        let result = match self.infinity()? {
            Some(infinity) => infinity,
            None if self.average => interval_divide(self.sum, self.finite as f64)?,
            None => self.sum,
        };
        Ok(IOResult::Done(result.to_value()))
    }
}

pub(crate) fn register_interval_aggregates(mut options: OpenOptions) -> OpenOptions {
    for (name, average) in [(INTERVAL_SUM, false), (INTERVAL_AVG, true)] {
        let function =
            ExternalFunc::new_native_aggregate(name.to_string(), 1, IntervalAggregate { average })
                .expect("sum and avg take one argument");
        options = options.extension_function(function);
    }
    options
}
