use super::*;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::translate::roles;
use crate::translate::sequence::emit_backing_table_row_insert;
use crate::vdbe::builder::CursorType;
use crate::vdbe::insn::RegisterOrLiteral;

/// The base logic for translating LIKE and GLOB expressions.
/// The logic for handling "NOT LIKE" is different depending on whether the expression
/// is a conditional jump or not. This is why the caller handles the "NOT LIKE" behavior;
/// see [translate_condition_expr] and [translate_expr] for implementations.
pub(super) fn translate_like_base(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    expr: &ast::Expr,
    target_register: usize,
    resolver: &Resolver,
) -> Result<usize> {
    let ast::Expr::Like {
        lhs,
        op,
        rhs,
        escape,
        ..
    } = expr
    else {
        crate::bail_parse_error!("expected Like expression");
    };
    if let Some(result_reg) = emit_custom_type_operator(program, referenced_tables, expr, resolver)?
    {
        if result_reg != target_register {
            program.emit_insn(Insn::Copy {
                src_reg: result_reg,
                dst_reg: target_register,
                extra_amount: 0,
            });
        }
        return Ok(target_register);
    }
    match op {
        ast::LikeOperator::Like | ast::LikeOperator::Glob => {
            let (func, name) = match op {
                ast::LikeOperator::Like => (ScalarFunc::Like, "LIKE"),
                ast::LikeOperator::Glob => (ScalarFunc::Glob, "GLOB"),
                _ => unreachable!(),
            };
            let arg_count = if escape.is_some() { 3 } else { 2 };
            // As in SQLite, `x GLOB y ESCAPE z` is the call glob(y, x, z), so it has
            // the same argument count check as the function.
            if !func.arities().contains(&(arg_count as i32)) {
                crate::bail_parse_error!("wrong number of arguments to function {name}()");
            }
            let start_reg = program.alloc_registers(arg_count);
            translate_expr(program, referenced_tables, lhs, start_reg + 1, resolver)?;
            // translate_expr moves a literal pattern to the init block itself.
            let _ = translate_expr(program, referenced_tables, rhs, start_reg, resolver)?;
            if let Some(escape) = escape {
                translate_expr(program, referenced_tables, escape, start_reg + 2, resolver)?;
            }
            let constant_mask = i32::from(matches!(rhs.as_ref(), ast::Expr::Literal(_)));
            program.emit_insn(Insn::Function {
                constant_mask,
                start_reg: crate::vdbe::insn::to_u32(start_reg),
                dest: crate::vdbe::insn::to_u32(target_register),
                func: FuncCtx::new(Func::Scalar(func), arg_count),
            });
        }
        #[cfg(all(feature = "fts", not(target_family = "wasm")))]
        ast::LikeOperator::Match => {
            crate::bail_parse_error!("MATCH requires an FTS index query")
        }
        #[cfg(any(not(feature = "fts"), target_family = "wasm"))]
        ast::LikeOperator::Match => {
            crate::bail_parse_error!("MATCH requires the 'fts' feature to be enabled")
        }
        ast::LikeOperator::Regexp => {
            if escape.is_some() {
                crate::bail_parse_error!("wrong number of arguments to function regexp()");
            }
            let func = resolver.resolve_function("regexp", 2)?;
            let Some(func) = func else {
                crate::bail_parse_error!("no such function: regexp");
            };
            let arg_count = 2;
            let start_reg = program.alloc_registers(arg_count);
            // regexp(pattern, haystack) — pattern is rhs, haystack is lhs
            translate_expr(program, referenced_tables, rhs, start_reg, resolver)?;
            translate_expr(program, referenced_tables, lhs, start_reg + 1, resolver)?;
            program.emit_insn(Insn::Function {
                constant_mask: 0,
                start_reg: crate::vdbe::insn::to_u32(start_reg),
                dest: crate::vdbe::insn::to_u32(target_register),
                func: FuncCtx::new(func, arg_count),
            });
        }
    }

    Ok(target_register)
}

/// Emits a whole insn for a function call.
/// Assumes the number of parameters is valid for the given function.
/// Returns the target register for the function.
pub(super) fn translate_function(
    program: &mut ProgramBuilder,
    args: &[Box<ast::Expr>],
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
    target_register: usize,
    func_ctx: FuncCtx,
) -> Result<usize> {
    let start_reg = program.alloc_registers(args.len());
    let mut current_reg = start_reg;

    for arg in args.iter() {
        translate_expr(program, referenced_tables, arg, current_reg, resolver)?;
        current_reg += 1;
    }

    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: crate::vdbe::insn::to_u32(start_reg),
        dest: crate::vdbe::insn::to_u32(target_register),
        func: func_ctx,
    });

    Ok(target_register)
}

pub(super) fn wrap_eval_jump_expr(
    program: &mut ProgramBuilder,
    insn: Insn,
    target_register: usize,
    if_true_label: BranchOffset,
) {
    program.emit_insn(Insn::Integer {
        value: 1, // emit True by default
        dest: target_register,
    });
    program.emit_insn(insn);
    program.emit_insn(Insn::Integer {
        value: 0, // emit False if we reach this point (no jump)
        dest: target_register,
    });
    program.preassign_label_to_next_insn(if_true_label);
}

pub(super) fn wrap_eval_jump_expr_zero_or_null(
    program: &mut ProgramBuilder,
    insn: Insn,
    target_register: usize,
    if_true_label: BranchOffset,
    e1_reg: usize,
    e2_reg: usize,
) {
    program.emit_insn(Insn::Integer {
        value: 1, // emit True by default
        dest: target_register,
    });
    program.emit_insn(insn);
    program.emit_insn(Insn::ZeroOrNull {
        rg1: e1_reg,
        rg2: e2_reg,
        dest: target_register,
    });
    program.preassign_label_to_next_insn(if_true_label);
}

/// Translate nextval/setval of a dialect that does not type, which names the
/// sequence in a string literal, with disk-only backing-table state.
///
/// ## Persistence design
///
/// The backing table (`__turso_internal_seq_<name>`) is the sole source of
/// truth for the sequence's runtime state. There is no in-memory atomic.
/// Every nextval/setval reads the current watermark from the table inside
/// the executing transaction, computes the new value, and writes it back.
///
/// **NextVal**: seek to the watermark row (Last for ascending sequences,
/// Rewind for descending), read its (value, is_called); the
/// `SequenceComputeNext` opcode applies start/increment/cycle/exhaustion
/// logic to derive the next value; the standard MakeRecord+Insert pattern
/// writes a new row keyed by that value. The backing table may transiently
/// hold multiple rows (one per nextval in a long transaction); checkpoint
/// compacts to a single watermark row.
///
/// **SetVal**: validate the arguments (Function still runs for type-check
/// and per-connection currval update), DELETE every existing row, INSERT a
/// new single watermark row at the user-supplied value.
///
/// Cross-process correctness: under WAL the write lock serializes the
/// disk read+write; the next holder reads the latest committed watermark.
/// Under MVCC the autonomous-tx wrapper (handled at the opcode dispatch
/// layer) serializes via WriteWriteConflict + bounded retry.
pub(super) fn translate_sequence_function(
    program: &mut ProgramBuilder,
    args: &[Box<ast::Expr>],
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
    target_register: usize,
    func_ctx: FuncCtx,
) -> Result<usize> {
    let is_nextval = matches!(&func_ctx.func, Func::Scalar(ScalarFunc::NextVal));

    let seq_name_raw = extract_string_literal(&args[0])?;
    // FIXME(pg-engine-errors): 42P01 from this text; a typed Refusal replaces it.
    let (namespace, normalized_name) =
        crate::translate::sequence::resolve_sequence_name(&seq_name_raw, resolver).ok_or_else(
            || LimboError::ParseError(format!("sequence \"{seq_name_raw}\" does not exist")),
        )?;
    roles::check_sequence_change(resolver, namespace, &normalized_name, is_nextval)?;
    let runtime_args = qualify_sequence_argument(args, resolver);
    let args = runtime_args.as_deref().unwrap_or(args);
    let sequence = SequenceTarget::find(resolver, namespace, normalized_name, &seq_name_raw)?;

    let start_reg = program.alloc_registers(args.len());
    for (i, arg) in args.iter().enumerate() {
        translate_expr(program, referenced_tables, arg, start_reg + i, resolver)?;
    }
    emit_sequence_function(
        program,
        resolver,
        &sequence,
        func_ctx,
        start_reg,
        false,
        target_register,
    )?;
    Ok(target_register)
}

/// The sequence that a call of nextval or setval changes, with the parts of
/// the schema that the code of the call reads.
pub(crate) struct SequenceTarget {
    namespace: NamespaceRef,
    /// The name of the sequence without its namespace.
    name: String,
    /// The descriptor of the sequence. Start, increment, bounds and cycle are
    /// baked into the bytecode as literal Integers, since they never change
    /// for a given sequence object.
    descriptor: Arc<crate::schema::Sequence>,
    backing_table: Arc<crate::schema::BTreeTable>,
}

impl SequenceTarget {
    /// Sequence `name` of `namespace`. `written` is the name as the
    /// statement wrote it, for the error when there is no such sequence.
    pub(crate) fn find(
        resolver: &Resolver,
        namespace: NamespaceRef,
        name: String,
        written: &str,
    ) -> Result<Self> {
        // FIXME(pg-engine-errors): 42P01 from this text; a typed Refusal replaces it.
        let does_not_exist =
            || LimboError::ParseError(format!("sequence \"{written}\" does not exist"));
        let backing_table_name = crate::translate::sequence::sequence_backing_table_name(
            &resolver.mangle_name(namespace, &name),
        );
        let backing_table = resolver
            .with_schema(namespace.database_id, |s| {
                s.get_btree_table(NamespaceId::ROOT, &backing_table_name)
            })
            .ok_or_else(does_not_exist)?;
        let descriptor = resolver
            .with_schema(namespace.database_id, |s| {
                s.get_sequence(namespace.id, &name).cloned()
            })
            .ok_or_else(does_not_exist)?;
        Ok(Self {
            namespace,
            name,
            descriptor,
            backing_table,
        })
    }
}

/// Emits the code of the call of nextval or setval that `func_ctx` names on
/// `sequence`, with its result in `target_register`. The arguments are in
/// the registers from `start_reg` on. The first one holds the name of the
/// sequence as [Resolver::runtime_sequence_name] writes it, because the
/// handler of setval finds the sequence by it when the statement runs.
///
/// With `postgres_setval`, setval follows do_setval in PostgreSQL: it writes
/// the state of the sequence outside the transaction, as nextval does, and a
/// third argument that is false leaves the current value of the session as
/// it is. Without it, setval writes the state in the transaction of the
/// statement and always sets the current value of the session.
pub(super) fn emit_sequence_function(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    sequence: &SequenceTarget,
    func_ctx: FuncCtx,
    start_reg: usize,
    postgres_setval: bool,
    target_register: usize,
) -> Result<()> {
    let SequenceTarget {
        namespace,
        name: normalized_name,
        descriptor: seq_arc,
        backing_table,
    } = sequence;
    let namespace = *namespace;
    let arg_count = func_ctx.arg_count as usize;
    let is_nextval = matches!(&func_ctx.func, Func::Scalar(ScalarFunc::NextVal));
    let database_id = namespace.database_id;
    let mangled_seq_name = resolver.mangle_name(namespace, normalized_name);

    program.begin_write_on_database(database_id, resolver)?;

    if is_nextval {
        // nextval() can fail at runtime with SequenceExhausted. It emits
        // SequenceComputeNext instead of Insn::Function, so mark the program
        // as may-abort here so multi-write statements open a statement journal.
        program.mark_may_abort();
        crate::translate::sequence::emit_disk_read_nextval(
            program,
            resolver,
            namespace,
            normalized_name,
            seq_arc,
            target_register,
        )?;
    } else if postgres_setval {
        // The Function instruction checks the value and writes the result
        // into target_register.
        program.emit_insn(Insn::Function {
            constant_mask: 0,
            start_reg: crate::vdbe::insn::to_u32(start_reg),
            dest: crate::vdbe::insn::to_u32(target_register),
            func: func_ctx,
        });
        let is_called_reg = (arg_count > 2).then_some(start_reg + 2);
        crate::translate::sequence::emit_autonomous_setval(
            program,
            resolver,
            namespace,
            normalized_name,
            seq_arc,
            start_reg + 1,
            is_called_reg,
        )?;
        let after_currval = is_called_reg.map(|reg| {
            let label = program.allocate_label();
            program.emit_insn(Insn::IfNot {
                reg,
                target_pc: label,
                jump_if_null: false,
            });
            label
        });
        program.emit_insn(Insn::SetSequenceCurrval {
            db: database_id,
            namespace: namespace.id,
            seq_name: normalized_name.clone(),
            value_reg: start_reg + 1,
        });
        if let Some(label) = after_currval {
            program.preassign_label_to_next_insn(label);
        }
    } else {
        // setval keeps its own cursor lifecycle: open the backing table,
        // validate the user-supplied value via the Function handler,
        // DELETE every existing row, then INSERT one at the requested
        // value with the descriptor suffix.
        let root_page = backing_table.root_page;
        let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(backing_table.clone()));
        program.emit_insn(Insn::OpenWrite {
            cursor_id,
            root_page: RegisterOrLiteral::Literal(root_page),
            db: database_id,
        });

        // Function instruction performs argument validation and writes the
        // user-visible result into target_register. The handler no longer
        // mutates any in-memory atomic.
        program.emit_insn(Insn::Function {
            constant_mask: 0,
            start_reg: crate::vdbe::insn::to_u32(start_reg),
            dest: crate::vdbe::insn::to_u32(target_register),
            func: func_ctx,
        });

        let empty_label = program.allocate_label();
        let loop_label = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id,
            pc_if_empty: empty_label,
        });
        program.preassign_label_to_next_insn(loop_label);
        program.emit_insn(Insn::Delete {
            cursor_id,
            table_name: normalized_name.clone(),
            // Sequence storage is internal bookkeeping, not a SQL row change.
            is_part_of_update: true,
        });
        program.emit_insn(Insn::Next {
            cursor_id,
            pc_if_next: loop_label,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(empty_label);

        let col_base = program.alloc_registers(7);
        program.emit_insn(Insn::Copy {
            src_reg: start_reg + 1,
            dst_reg: col_base,
            extra_amount: 0,
        });
        if arg_count > 2 {
            program.emit_insn(Insn::Copy {
                src_reg: start_reg + 2,
                dst_reg: col_base + 1,
                extra_amount: 0,
            });
        } else {
            program.emit_insn(Insn::Integer {
                dest: col_base + 1,
                value: 1,
            });
        }
        emit_backing_table_row_insert(
            program,
            cursor_id,
            seq_arc,
            col_base,
            start_reg + 1,
            normalized_name,
        );
        program.emit_insn(Insn::SetSequenceCurrval {
            db: database_id,
            namespace: namespace.id,
            seq_name: normalized_name.clone(),
            value_reg: start_reg + 1,
        });
        program.emit_insn(Insn::Close { cursor_id });
        // For AUTOINCREMENT-backing sequences, also mirror the new
        // watermark into `sqlite_sequence` so the SQLite-compat row
        // tracks `setval()` without waiting for a checkpoint. Matches
        // the inline sync the nextval / advance_past paths emit; see
        // `emit_autoincrement_sqlite_sequence_sync` for the rationale.
        crate::translate::sequence::emit_autoincrement_sqlite_sequence_sync(
            program,
            resolver,
            database_id,
            &mangled_seq_name,
            start_reg + 1,
        );
    }
    Ok(())
}

/// `args` of nextval, currval or setval with the sequence name in the first
/// argument qualified with the database it resolves to. The handlers look
/// the sequence up again by that string when the statement runs, and the
/// currval session value is keyed by it. None when the name keeps its
/// spelling: it has a schema, it is not a string literal, or the search
/// order is empty.
/// Whether the sequence argument of `args` is the mangled name of a
/// sequence of a namespace, which names the namespace by its id.
pub(crate) fn names_mangled_sequence(args: &[Box<ast::Expr>], resolver: &Resolver) -> bool {
    let Some(name) = args
        .first()
        .and_then(|arg| extract_string_literal(arg).ok())
    else {
        return false;
    };
    resolver.with_schema(crate::MAIN_DB_ID, |schema| {
        !schema
            .demangle_name(&normalize_ident(resolver.schema().ident_rules(), &name))
            .0
            .is_root()
    })
}

pub(crate) fn qualify_sequence_argument(
    args: &[Box<ast::Expr>],
    resolver: &Resolver,
) -> Option<Box<[Box<ast::Expr>]>> {
    let seq_name_raw = extract_string_literal(args.first()?).ok()?;
    if seq_name_raw.contains('.') && !seq_name_raw.contains('"') {
        return None;
    }
    let (namespace, name) =
        crate::translate::sequence::resolve_sequence_name(&seq_name_raw, resolver)?;
    let runtime_name = resolver.runtime_sequence_name(namespace, &name);
    let mut args = args.to_vec();
    args[0] = Box::new(ast::Expr::Literal(ast::Literal::String(format!(
        "'{}'",
        runtime_name.replace('\'', "''")
    ))));
    Some(args.into_boxed_slice())
}
