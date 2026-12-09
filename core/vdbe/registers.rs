use std::ops::{Deref, DerefMut};
use std::slice::SliceIndex;

use super::{decode_serial_type_into_register, Register, ValueIteratorExt};
use crate::alloc::{TryClone, TryReserveError};
use crate::types::{AggContext, ImmutableRecord, NanPolicy, RecordBuf, Text, ValueIterator};
use crate::{Numeric, Value};

/// Registers visible to SQL instructions. Setters and decoders apply the
/// dialect rule; general mutation uses a guard before another instruction reads it.
pub(crate) struct Registers {
    values: Box<[Register]>,
    nan_policy: NanPolicy,
    /// Text buffers of registers cleared by [Self::clear_keeping_buffers], for
    /// [Self::copy_value] on the next run (SQLite's lookaside plays this part).
    spare_text: Vec<String>,
    /// Record buffers kept the same way, for [Self::take_record_buf].
    spare_records: Vec<RecordBuf>,
}

impl std::fmt::Debug for Registers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registers")
            .field("values", &self.values)
            .field("nan_policy", &self.nan_policy)
            .finish_non_exhaustive()
    }
}

/// How many spare buffers of each kind a register file keeps, and their largest capacity.
const SPARE_BUFFERS: usize = 4;
const SPARE_BUFFER_MAX: usize = 8192;

impl Registers {
    pub(crate) fn new(count: usize, nan_policy: NanPolicy) -> Self {
        Self {
            values: (0..count).map(|_| Register::Value(Value::Null)).collect(),
            nan_policy,
            spare_text: Vec::new(),
            spare_records: Vec::new(),
        }
    }

    pub(crate) fn nan_policy(&self) -> NanPolicy {
        self.nan_policy
    }

    pub(crate) fn resize(&mut self, count: usize) {
        let mut values = std::mem::take(&mut self.values).into_vec();
        values.resize_with(count, || Register::Value(Value::Null));
        self.values = values.into_boxed_slice();
    }

    pub(crate) fn swap(&mut self, left: usize, right: usize) {
        self.values.swap(left, right);
    }

    #[inline]
    pub(crate) fn set_value(&mut self, index: usize, value: Value) {
        self.write(index).set_value(value)
    }

    #[inline]
    pub(crate) fn set_int(&mut self, index: usize, value: i64) {
        self.values[index].set_int(value)
    }

    #[inline]
    pub(crate) fn set_float(&mut self, index: usize, value: crate::Double) {
        self.write(index).set_float(value)
    }

    #[inline]
    pub(crate) fn set_numeric(&mut self, index: usize, value: crate::Numeric) {
        match value {
            crate::Numeric::Integer(value) => self.set_int(index, value),
            crate::Numeric::Float(value) => self.set_float(index, value),
        }
    }

    #[inline]
    pub(crate) fn set_text(
        &mut self,
        index: usize,
        value: crate::types::Text,
    ) -> crate::Result<()> {
        self.values[index].set_text(value)
    }

    #[inline]
    pub(crate) fn set_blob(
        &mut self,
        index: usize,
        value: crate::types::ValueBlob,
    ) -> crate::Result<()> {
        self.values[index].set_blob(value)
    }

    #[inline]
    pub(crate) fn set_null(&mut self, index: usize) {
        self.values[index].set_null();
    }

    pub(crate) fn clear<I>(&mut self, range: I)
    where
        I: SliceIndex<[Register], Output = [Register]>,
    {
        for register in &mut self.values[range] {
            register.set_null();
        }
    }

    /// Decode one column.
    // Column runs this for each row. With only a hint, the compiler kept it
    // out of line, and each call saved and restored six registers.
    #[inline(always)]
    pub(crate) fn decode_column(
        &mut self,
        payload: &[u8],
        column: usize,
        dest: usize,
    ) -> crate::Result<bool> {
        let nan_policy = self.nan_policy;
        Ok(ValueIterator::new(payload)?
            .nth_into_register(column, &mut self.values[dest], nan_policy)
            .transpose()?
            .is_some())
    }

    /// Decode consecutive columns. Registers beyond the returned count are unchanged.
    #[inline]
    pub(crate) fn decode_columns(
        &mut self,
        payload: &[u8],
        column: usize,
        dests: std::ops::Range<usize>,
    ) -> crate::Result<usize> {
        let nan_policy = self.nan_policy;
        ValueIterator::new(payload)?.decode_into_registers_after(
            column,
            &mut self.values[dests],
            nan_policy,
        )
    }

    /// Decode a value whose serial type was read separately from its data.
    #[inline]
    pub(crate) fn decode_serial(
        &mut self,
        serial_type: u64,
        data: &mut &[u8],
        dest: usize,
    ) -> crate::Result<()> {
        let nan_policy = self.nan_policy;
        decode_serial_type_into_register(serial_type, data, &mut self.values[dest], nan_policy)
    }

    /// Decode one column of a record held in a register into a distinct
    /// register. Returns `false`, and leaves `dest` unchanged, when the record
    /// has no such column.
    // Column on a pseudo cursor, such as the rows of a sorter, runs this for
    // each row. The decoder of one column does less work than the decoder of
    // a range, also for a range of one register.
    #[inline(always)]
    pub(crate) fn decode_record_column(
        &mut self,
        source: usize,
        column: usize,
        dest: usize,
    ) -> crate::Result<bool> {
        let nan_policy = self.nan_policy;
        let (source, dests) = self.read_and_write(source, dest..dest + 1);
        let Register::Record(record) = source else {
            crate::bail_parse_error!("non-register register in pseudo-record ({source:?})");
        };
        Ok(ValueIterator::new(record.get_payload())?
            .nth_into_register(column, &mut dests[0], nan_policy)
            .transpose()?
            .is_some())
    }

    /// Decode a record held in a register into a distinct range of registers.
    // Column and ColumnRange on a pseudo cursor, such as the rows of a
    // sorter, run this for each row. See decode_column.
    #[inline(always)]
    pub(crate) fn decode_record_columns(
        &mut self,
        source: usize,
        column: usize,
        dests: std::ops::Range<usize>,
    ) -> crate::Result<usize> {
        let nan_policy = self.nan_policy;
        let (source, dests) = self.read_and_write(source, dests);
        let Register::Record(record) = source else {
            crate::bail_parse_error!("non-register register in pseudo-record ({source:?})");
        };
        ValueIterator::new(record.get_payload())?
            .decode_into_registers_after(column, dests, nan_policy)
    }

    /// Decode a field from a blob register, or write NULL for a missing field.
    // StructField and UnionExtract run this for each row. See decode_column.
    #[inline(always)]
    pub(crate) fn decode_blob_column(
        &mut self,
        source: usize,
        offset: usize,
        column: usize,
        dest: usize,
    ) -> crate::Result<()> {
        let nan_policy = self.nan_policy;
        let (source, dests) = self.read_and_write(source, dest..dest + 1);
        let dest = &mut dests[0];
        let decoded = match source.get_value() {
            Value::Blob(blob) => {
                ValueIterator::new(&blob[offset..])?.nth_into_register(column, dest, nan_policy)
            }
            _ => None,
        };
        match decoded {
            Some(result) => result,
            None => {
                dest.set_null();
                Ok(())
            }
        }
    }

    // Only the decoders above can borrow unguarded outputs. Each gives this
    // register file's rule to the record decoder, which applies it to each
    // REAL as it writes it. A value written before an error follows the rule.
    #[inline(always)]
    fn read_and_write(
        &mut self,
        source: usize,
        range: std::ops::Range<usize>,
    ) -> (&Register, &mut [Register]) {
        assert!(
            !range.contains(&source),
            "input and output registers overlap"
        );
        if source < range.start {
            let (left, right) = self.values.split_at_mut(range.start);
            (&left[source], &mut right[..range.len()])
        } else {
            let (left, right) = self.values.split_at_mut(range.end);
            (&right[source - range.end], &mut left[range])
        }
    }

    /// The registers `lhs` and `rhs` to read, and the text that register
    /// `dest` holds to change in place. Returns `None` when `dest` does not
    /// hold text, or when the three registers are not distinct. A text is
    /// never NaN, and a change to it cannot make the register hold another
    /// type, so this write needs no guard.
    #[inline]
    pub(crate) fn read_two_and_text(
        &mut self,
        lhs: usize,
        rhs: usize,
        dest: usize,
    ) -> Option<(&Register, &Register, &mut Text)> {
        match self.values.get_disjoint_mut([lhs, rhs, dest]) {
            Ok([lhs, rhs, Register::Value(Value::Text(text))]) => Some((lhs, rhs, text)),
            _ => None,
        }
    }

    /// The accumulator of the aggregate in register `index`, or `None` when
    /// the register holds no aggregate. An accumulator is scratch state, and
    /// only the value that the aggregate publishes follows the NaN rule, so
    /// this write needs no guard.
    #[inline]
    pub(crate) fn aggregate_mut(&mut self, index: usize) -> Option<&mut AggContext> {
        match &mut self.values[index] {
            Register::Aggregate(aggregate) => Some(aggregate),
            _ => None,
        }
    }

    /// The register `arg` to read, and the accumulator of the aggregate in
    /// register `acc`. Returns `None` when `acc` holds no aggregate, or when
    /// the two registers are the same. See [Registers::aggregate_mut].
    #[inline]
    pub(crate) fn read_and_aggregate(
        &mut self,
        arg: usize,
        acc: usize,
    ) -> Option<(&Register, &mut AggContext)> {
        match self.values.get_disjoint_mut([arg, acc]) {
            Ok([arg, Register::Aggregate(aggregate)]) => Some((arg, aggregate)),
            _ => None,
        }
    }

    /// Copies register `src` into register `dst`. The value of `src` follows
    /// the NaN rule of this register file, and so does a copy of it, so this
    /// write needs no guard.
    #[inline]
    pub(crate) fn copy(&mut self, src: usize, dst: usize) -> Result<(), TryReserveError> {
        if src == dst {
            return Ok(());
        }
        // A number or NULL holds no heap memory, so the copy writes it over a
        // number or NULL in place, without a call to try_clone_from.
        let heapless = match &self.values[src] {
            Register::Value(Value::Numeric(n)) => Some(Value::Numeric(*n)),
            Register::Value(Value::Null) => Some(Value::Null),
            _ => None,
        };
        if let Some(value) = heapless {
            match &mut self.values[dst] {
                Register::Value(dst @ (Value::Null | Value::Numeric(_))) => *dst = value,
                dst => *dst = Register::Value(value),
            }
            return Ok(());
        }
        let [src, dst] = self
            .values
            .get_disjoint_mut([src, dst])
            .expect("Copy source and destination registers are distinct");
        dst.try_clone_from(src)
    }

    /// The integer that register `index` holds, to change in place. Returns
    /// `None` when the register does not hold an integer. An integer is never
    /// NaN, and a change to it keeps the register an integer, so this write
    /// needs no guard.
    #[inline]
    pub(crate) fn int_mut(&mut self, index: usize) -> Option<&mut i64> {
        match &mut self.values[index] {
            Register::Value(Value::Numeric(Numeric::Integer(value))) => Some(value),
            _ => None,
        }
    }

    /// The texts that the registers in `range` hold, to change in place. The
    /// registers that do not hold text are skipped. See
    /// [Registers::read_two_and_text].
    #[inline]
    pub(crate) fn texts_mut(
        &mut self,
        range: std::ops::Range<usize>,
    ) -> impl Iterator<Item = &mut Text> {
        self.values[range]
            .iter_mut()
            .filter_map(|register| match register {
                Register::Value(Value::Text(text)) => Some(text),
                _ => None,
            })
    }

    /// Moves the value out of register `index`, and leaves NULL in the
    /// register. NULL is never NaN, so this write needs no guard.
    #[inline]
    pub(crate) fn take_value(&mut self, index: usize) -> Value {
        match std::mem::replace(&mut self.values[index], Register::Value(Value::Null)) {
            Register::Value(value) => value,
            Register::Aggregate(_) | Register::Record(_) => {
                unreachable!("register {index} holds an aggregate or a record, not a value")
            }
        }
    }

    /// Takes the record buffer of register `index` for reuse, and leaves NULL
    /// in the register. See [Register::take_buf]. NULL is never NaN, so this
    /// write needs no guard.
    #[inline]
    pub(crate) fn take_record_buf(&mut self, index: usize) -> RecordBuf {
        if !matches!(self.values[index], Register::Record(_)) {
            if let Some(buf) = self.spare_records.pop() {
                self.values[index].set_null();
                return buf;
            }
        }
        self.values[index].take_buf()
    }

    /// Sets register `index` to a copy of `value`, putting text into a spare buffer
    /// when there is one instead of allocating.
    #[inline]
    pub(crate) fn copy_value(&mut self, index: usize, value: &Value) {
        if let Value::Text(text) = value {
            if let Some(mut buf) = self.spare_text.pop() {
                buf.clear();
                buf.push_str(text.as_str());
                self.set_value(
                    index,
                    Value::Text(Text {
                        value: std::borrow::Cow::Owned(buf),
                        subtype: text.subtype,
                    }),
                );
                return;
            }
        }
        self.set_value(index, value.clone());
    }

    /// Sets every register to NULL, as [Self::clear] does, but keeps a few of the
    /// text and record buffers the registers owned for the next run of the program.
    pub(crate) fn clear_keeping_buffers(&mut self) {
        for register in self.values.iter_mut() {
            match register {
                Register::Value(Value::Text(text)) => {
                    if let std::borrow::Cow::Owned(buf) = &mut text.value {
                        if self.spare_text.len() < SPARE_BUFFERS
                            && buf.capacity() > 0
                            && buf.capacity() <= SPARE_BUFFER_MAX
                        {
                            self.spare_text.push(std::mem::take(buf));
                        }
                    }
                }
                Register::Record(record)
                    if self.spare_records.len() < SPARE_BUFFERS
                        && record.get_payload().len() <= SPARE_BUFFER_MAX =>
                {
                    if let Register::Record(record) =
                        std::mem::replace(register, Register::Value(Value::Null))
                    {
                        let buf = record.retire();
                        if buf.capacity() > 0 && buf.capacity() <= SPARE_BUFFER_MAX {
                            self.spare_records.push(buf);
                        } else {
                            drop(buf);
                        }
                    }
                }
                _ => {}
            }
            register.set_null();
        }
    }

    /// Puts `record` into register `index`, which must hold NULL. See
    /// [Register::put_record_into_null_register]. The NaN rule applies to
    /// values, not to records, so this write needs no guard.
    #[inline]
    pub(crate) fn put_record(&mut self, index: usize, record: ImmutableRecord) {
        self.values[index].put_record_into_null_register(record)
    }

    pub(crate) fn write_disjoint<const N: usize>(
        &mut self,
        indices: [usize; N],
    ) -> Result<DisjointWrites<'_, N>, std::slice::GetDisjointMutError> {
        let values = self.values.get_disjoint_mut(indices)?;
        Ok(DisjointWrites {
            values,
            nan_policy: self.nan_policy,
        })
    }

    #[inline]
    pub(crate) fn write<I>(&mut self, index: I) -> RegisterWrite<'_, I::Output>
    where
        I: SliceIndex<[Register]>,
        I::Output: Normalize,
    {
        RegisterWrite {
            value: &mut self.values[index],
            nan_policy: self.nan_policy,
        }
    }
}

impl Deref for Registers {
    type Target = [Register];

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

/// The guard also covers direct numeric mutation and extension callbacks.
/// Aggregate accumulators are scratch state; only their published result is
/// normalized. Dropping the guard applies the rule on I/O yields and errors too.
#[derive(Debug)]
pub(crate) struct RegisterWrite<'a, T: Normalize + ?Sized> {
    value: &'a mut T,
    nan_policy: NanPolicy,
}

impl<T: Normalize + ?Sized> Deref for RegisterWrite<'_, T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &T {
        self.value
    }
}

impl<T: Normalize + ?Sized> DerefMut for RegisterWrite<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        self.value
    }
}

impl<T: Normalize + ?Sized> Drop for RegisterWrite<'_, T> {
    #[inline]
    fn drop(&mut self) {
        self.value.normalize(self.nan_policy);
    }
}

pub(crate) trait Normalize {
    fn normalize(&mut self, policy: NanPolicy);
}

impl Normalize for Register {
    #[inline]
    fn normalize(&mut self, policy: NanPolicy) {
        if let Register::Value(value) = self {
            policy.normalize(value);
        }
    }
}

impl Normalize for [Register] {
    #[inline]
    fn normalize(&mut self, policy: NanPolicy) {
        if policy == NanPolicy::Null {
            for register in self {
                register.normalize(policy);
            }
        }
    }
}

pub(crate) struct DisjointWrites<'a, const N: usize> {
    values: [&'a mut Register; N],
    nan_policy: NanPolicy,
}

impl<'a, const N: usize> Deref for DisjointWrites<'a, N> {
    type Target = [&'a mut Register; N];
    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

impl<const N: usize> DerefMut for DisjointWrites<'_, N> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.values
    }
}

impl<const N: usize> Drop for DisjointWrites<'_, N> {
    fn drop(&mut self) {
        for value in &mut self.values {
            value.normalize(self.nan_policy);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Double, Numeric};

    const NAN_BITS: [u64; 3] = [
        0x7ff8_0000_0000_0000,
        0xfff8_0000_0000_0001,
        0x7ff0_0000_0000_0001,
    ];

    fn record_with_nan(bits: u64) -> crate::types::ImmutableRecord {
        let values = [Value::from_i64(7), Value::from_f64(f64::from_bits(bits))];
        crate::types::ImmutableRecord::from_values(&values, values.len()).unwrap()
    }

    #[test]
    fn decoders_keep_a_stored_nan_where_nan_is_a_value() {
        for bits in NAN_BITS {
            let record = record_with_nan(bits);
            let mut registers = Registers::new(5, NanPolicy::Preserve);
            registers.set_int(3, 99);
            assert!(registers.decode_column(record.get_payload(), 1, 1).unwrap());
            assert_eq!(
                registers
                    .decode_columns(record.get_payload(), 1, 2..4)
                    .unwrap(),
                1
            );
            let stored = Double::new(f64::from_bits(bits)).to_record_bytes();
            registers.decode_serial(7, &mut &stored[..], 4).unwrap();
            for index in [1, 2, 4] {
                assert!(registers[index].get_value().is_nan());
            }
            assert_eq!(registers[3].get_value(), &Value::from_i64(99));
            assert!(!registers.decode_column(record.get_payload(), 2, 3).unwrap());
            assert_eq!(registers[3].get_value(), &Value::from_i64(99));

            // A pseudo record can be on either side of its output range.
            for source in [0, 4] {
                *registers.write(source) = Register::Record(record.clone());
                assert_eq!(registers.decode_record_columns(source, 1, 1..3).unwrap(), 1);
                assert!(registers[1].get_value().is_nan());
            }

            // Struct and union fields arrive inside opaque blobs, not scalar values.
            let mut blob = crate::alloc::vec![42];
            blob.extend_from_slice(record.get_payload());
            registers.set_blob(0, blob).unwrap();
            registers.decode_blob_column(0, 1, 1, 1).unwrap();
            assert!(registers[1].get_value().is_nan());
            registers.decode_blob_column(0, 1, 2, 1).unwrap();
            assert!(registers[1].is_null());
        }
    }

    #[test]
    fn decoders_read_a_stored_nan_as_null_where_nan_is_not_a_value() {
        for bits in NAN_BITS {
            let record = record_with_nan(bits);
            let mut registers = Registers::new(5, NanPolicy::Null);
            registers.set_int(3, 99);
            assert!(registers.decode_column(record.get_payload(), 1, 1).unwrap());
            assert!(registers[1].is_null());
            assert_eq!(
                registers
                    .decode_columns(record.get_payload(), 1, 2..4)
                    .unwrap(),
                1
            );
            assert!(registers[2].is_null());
            assert_eq!(registers[3].get_value(), &Value::from_i64(99));
            let stored = Double::new(f64::from_bits(bits)).to_record_bytes();
            registers.decode_serial(7, &mut &stored[..], 4).unwrap();
            assert!(registers[4].is_null());
            for source in [0, 4] {
                registers.set_int(1, 99);
                *registers.write(source) = Register::Record(record.clone());
                assert_eq!(registers.decode_record_columns(source, 1, 1..3).unwrap(), 1);
                assert!(registers[1].is_null());
            }
            let mut blob = crate::alloc::vec![42];
            blob.extend_from_slice(record.get_payload());
            registers.set_blob(0, blob).unwrap();
            registers.set_int(1, 99);
            registers.decode_blob_column(0, 1, 1, 1).unwrap();
            assert!(registers[1].is_null());
        }
    }

    #[test]
    fn decoders_read_other_nan_bits_as_null() {
        for policy in [NanPolicy::Null, NanPolicy::Preserve] {
            for bits in NAN_BITS {
                let mut registers = Registers::new(1, policy);
                registers
                    .decode_serial(7, &mut &bits.to_be_bytes()[..], 0)
                    .unwrap();
                assert!(registers[0].is_null());
            }
        }
    }

    #[test]
    fn a_decode_error_keeps_completed_values() {
        let values = [Value::from_f64(1.5), Value::from_i64(42)];
        let record = crate::types::ImmutableRecord::from_values(&values, values.len()).unwrap();
        let mut payload = record.into_payload();
        payload.pop();
        let mut registers = Registers::new(3, NanPolicy::Null);
        registers.set_int(2, 99);
        assert!(registers.decode_columns(&payload, 0, 1..3).is_err());
        assert_eq!(registers[1].get_value(), &Value::from_f64(1.5));
        assert_eq!(registers[2].get_value(), &Value::from_i64(99));

        // A truncated REAL must leave its destination untouched too.
        assert!(registers.decode_serial(7, &mut &[0; 7][..], 2).is_err());
        assert_eq!(registers[2].get_value(), &Value::from_i64(99));
    }

    #[test]
    fn a_copy_gives_the_value_of_its_source() {
        for policy in [NanPolicy::Null, NanPolicy::Preserve] {
            let mut registers = Registers::new(4, policy);
            registers.set_float(0, Double::new(f64::NAN));
            registers.set_text(1, Text::new("abc")).unwrap();
            registers.copy(0, 2).unwrap();
            registers.copy(1, 3).unwrap();
            assert_eq!(
                registers[2].get_value().is_nan(),
                policy == NanPolicy::Preserve
            );
            assert_eq!(registers[2].is_null(), policy == NanPolicy::Null);
            assert_eq!(registers[3].get_value(), &Value::build_text("abc"));
            // A number or NULL replaces the text of the destination.
            registers.copy(0, 3).unwrap();
            assert_eq!(registers[3].is_null(), policy == NanPolicy::Null);
            registers.copy(3, 3).unwrap();
            assert_eq!(registers[3].is_null(), policy == NanPolicy::Null);
        }
    }

    #[test]
    fn in_place_access_skips_registers_of_other_types() {
        let mut registers = Registers::new(3, NanPolicy::Null);
        registers.set_int(0, 41);
        registers.set_text(1, Text::json("{}".to_string())).unwrap();
        *registers.int_mut(0).unwrap() += 1;
        assert_eq!(registers[0].get_value(), &Value::from_i64(42));
        assert!(registers.int_mut(1).is_none());
        assert!(registers.int_mut(2).is_none());
        let texts: Vec<_> = registers
            .texts_mut(0..3)
            .map(|text| text.as_str().to_string())
            .collect();
        assert_eq!(texts, ["{}"]);
    }

    #[test]
    fn writes_apply_the_policy_even_on_an_early_return() {
        for policy in [NanPolicy::Null, NanPolicy::Preserve] {
            let mut registers = Registers::new(3, policy);
            let result = write_nan_then_fail(&mut registers);
            assert!(result.is_err());
            for index in [0, 2] {
                assert_eq!(
                    registers[index].get_value().is_nan(),
                    policy == NanPolicy::Preserve
                );
                assert_eq!(registers[index].is_null(), policy == NanPolicy::Null);
            }
        }
    }

    fn write_nan_then_fail(registers: &mut Registers) -> Result<(), ()> {
        let mut writes = registers.write_disjoint([0, 2]).unwrap();
        *writes[0] = Register::Value(Value::from_f64(f64::NAN));
        writes[1].set_numeric(Numeric::Float(Double::new(f64::NAN)));
        Err(())
    }

    #[test]
    fn aggregate_scratch_keeps_nan_until_the_result_is_published() {
        let mut registers = Registers::new(2, NanPolicy::Null);
        *registers.write(0) = Register::Aggregate(crate::types::AggContext::Builtin(
            crate::alloc::try_vec![Value::from_f64(f64::NAN)].unwrap(),
        ));
        let Register::Aggregate(crate::types::AggContext::Builtin(payload)) = &registers[0] else {
            unreachable!()
        };
        assert!(payload[0].is_nan());
        registers.set_value(1, payload[0].clone());
        assert!(registers[1].is_null());
    }

    #[test]
    fn clear_keeping_buffers_sets_null_and_keeps_buffers_for_reuse() {
        let mut registers = Registers::new(3, NanPolicy::Null);
        registers.set_value(0, Value::from_text("first text".to_string()));
        let record = crate::types::ImmutableRecord::from_values(&[Value::from_i64(1)], 1).unwrap();
        registers.put_record(1, record);
        let Value::Text(text) = registers[0].get_value() else {
            panic!("register 0 holds text");
        };
        let text_ptr = text.as_str().as_ptr();

        registers.clear_keeping_buffers();
        for index in 0..3 {
            assert!(registers[index].is_null());
        }

        // The next text copy goes into the kept buffer.
        registers.copy_value(2, &Value::from_text("second"));
        assert_eq!(registers[2].get_value(), &Value::from_text("second"));
        let Value::Text(text) = registers[2].get_value() else {
            panic!("register 2 holds text");
        };
        assert_eq!(text.as_str().as_ptr(), text_ptr);

        // A record built in a NULL register takes the kept record buffer.
        let buf = registers.take_record_buf(0);
        assert!(buf.capacity() > 0);
        drop(buf);
    }
}
