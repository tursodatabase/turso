use super::*;
use crate::types::StrictType;
use crate::vdbe::insn::{ArrayEncodeData, ArrayEncodeTarget};

/// Asserts that the statement has no typer. The engine's array code serves
/// the SQLite dialect, which reaches it with `CAST(x AS T[])` and
/// `ALTER TABLE ... ADD COLUMN a T[]`. A statement with a typer has the
/// array code of its dialect ([crate::dialect::ArrayCode] and the functions
/// of the dialect), so it must not get a value from this code.
pub(crate) fn assert_engine_arrays(resolver: &Resolver) {
    resolver
        .typing
        .assert_untyped("a statement with a typer reached the engine's array code");
}

/// Emit bytecode that turns the array value in `reg` into what an array column
/// `col` stores: parse text input, check each element against the element
/// type, and serialize to a native record-format BLOB.
fn emit_array_encode(
    program: &mut ProgramBuilder,
    reg: usize,
    col: &Column,
    resolver: &Resolver,
    table_name: &str,
) -> Result<()> {
    let target = ArrayEncodeTarget::Column {
        table_name: table_name.into(),
        col_name: col.name.as_str().into(),
    };
    emit_array_encode_as(program, reg, col, resolver, target)
}

/// [emit_array_encode] for elements of the type `col.ty_str`, building an
/// array for `target`.
pub(super) fn emit_array_encode_as(
    program: &mut ProgramBuilder,
    reg: usize,
    col: &Column,
    resolver: &Resolver,
    target: ArrayEncodeTarget,
) -> Result<()> {
    assert_engine_arrays(resolver);
    // ArrayEncode: parse text → convert elements → serialize to record blob.
    let element_type: Arc<str> = col.ty_str.to_uppercase().into();
    // check_array_element_type refuses other names before code is emitted.
    let element_kind = StrictType::named(&element_type).ok_or_else(|| {
        LimboError::InternalError(format!(
            "array elements of {target} have type {element_type}, which is not INTEGER, REAL, TEXT, BLOB or ANY"
        ))
    })?;
    program.emit_insn(Insn::ArrayEncode {
        data: Box::new(ArrayEncodeData {
            reg,
            element_type,
            element_kind,
            target,
        }),
    });
    Ok(())
}

/// Encode the values of array columns in a contiguous register range.
/// Used by INSERT, UPDATE, and UPSERT paths to encode values before TypeCheck.
///
/// If `only_columns` is `Some`, only encode columns whose index is in the set.
/// This is needed for UPDATE/UPSERT where non-SET columns are already encoded
/// (read from disk), and re-encoding them would corrupt data.
pub(crate) fn emit_array_encode_columns(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    columns: &[Column],
    start_reg: usize,
    only_columns: Option<&ColumnMask>,
    table_name: &str,
    layout: &ColumnLayout,
) -> Result<()> {
    for (i, col) in columns.iter().enumerate() {
        if let Some(filter) = only_columns {
            if !filter.get(i) {
                continue;
            }
        }

        let reg = layout.to_register(start_reg, i);

        // Encode array input (text or blob) into a record blob for storage.
        // A plain type has no ENCODE; TypeCheck checks its values.
        if col.is_engine_array() {
            emit_array_encode(program, reg, col, resolver, table_name)?;
        }
    }
    Ok(())
}
