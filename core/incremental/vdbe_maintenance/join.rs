use super::binding::{make_joined_table, remap_bound_expr, BindingRemap};
use super::output::{DeltaSource, EmittedNodeOutput, MaintenanceNode, NodeOutput};
use super::stream::{
    emit_ephemeral_delta_row, scratch_table, ArrangementHandle, ArrangementIdentityColumn,
    DeltaIdentity,
};
use super::MaintenanceInput;
use crate::ast;
use crate::incremental::dag;
use crate::namespace::NamespaceId;
use crate::schema::Schema;
use crate::sync::Arc;
use crate::translate::collate::CollationSeq;
use crate::translate::emitter::Resolver;
use crate::translate::expr::{translate_condition_expr, ConditionMetadata};
use crate::translate::plan::TableReferences;
use crate::turso_assert;
use crate::vdbe::builder::{CursorType, ProgramBuilder};
use crate::vdbe::insn::{to_u32, CmpInsFlags, InsertFlags, Insn, RegisterOrLiteral};
use crate::{LimboError, Result};

const JOIN_ARITY: usize = 2;

/// One physical input edge of a binary join.
///
/// Keeping the delta, logical schema, and maintained arrangement together
/// prevents emitters from accidentally combining parallel slices belonging
/// to different inputs.
struct JoinInputContract {
    delta: DeltaSource,
    schema: Arc<dag::StreamSchema>,
    arrangement: ArrangementHandle,
}

/// The complete physical contract of one binary join node.
pub(super) struct JoinContract {
    inputs: [JoinInputContract; JOIN_ARITY],
    on: Vec<ast::Expr>,
}

impl JoinContract {
    pub(super) fn from_outputs(
        outputs: [&NodeOutput; JOIN_ARITY],
        on: &[ast::Expr],
    ) -> Result<Self> {
        let input = |position: usize| -> Result<JoinInputContract> {
            let output = outputs[position];
            let schema = output.contract().schema.clone();
            let arrangement = output.arrangement().cloned().ok_or_else(|| {
                LimboError::InternalError("join input has no materialized arrangement".to_string())
            })?;
            Ok(JoinInputContract {
                delta: output.delta().clone(),
                schema,
                arrangement,
            })
        };
        Ok(Self {
            inputs: [input(0)?, input(1)?],
            on: on.to_vec(),
        })
    }
}

/// Which relation a join phase reads for one side of the join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JoinSide {
    /// The transaction's captured delta for the table.
    Delta,
    /// The table's btree, which at maintenance time holds the post-change
    /// state.
    Btree,
}

/// A read cursor on one input of a join: on the delta of the input or on
/// its arrangement, as `side` selects. The delta and the arrangement keep
/// the identity, the binding rowids, the values and the multiplicity of a
/// row in different columns, so the methods read them from the layout of
/// the relation that the cursor reads.
struct JoinInputCursor<'a> {
    /// The input of the join that the cursor reads.
    input: &'a JoinInputContract,
    /// The relation of the input that the cursor reads.
    side: JoinSide,
    /// The cursor. On an ephemeral delta, it is the cursor of the stream.
    cursor_id: usize,
}

/// The bilinear delta decomposition for one binary join:
/// `d(L ⋈ R) = dL ⋈ R_new + L_new ⋈ dR − dL ⋈ dR`.
///
/// Population is one all-arrangement phase with weight +1. Unlike the deleted
/// n-ary subset expansion, this has constant code size per join node.
fn binary_join_phases(input: MaintenanceInput) -> &'static [([JoinSide; JOIN_ARITY], bool)] {
    const POPULATION: &[([JoinSide; JOIN_ARITY], bool)] =
        &[([JoinSide::Btree, JoinSide::Btree], false)];
    const MAINTENANCE: &[([JoinSide; JOIN_ARITY], bool)] = &[
        ([JoinSide::Delta, JoinSide::Btree], false),
        ([JoinSide::Btree, JoinSide::Delta], false),
        ([JoinSide::Delta, JoinSide::Delta], true),
    ];
    match input {
        MaintenanceInput::BaseTable => POPULATION,
        MaintenanceInput::TransactionDelta => MAINTENANCE,
    }
}

/// Per-match emission hook for [`emit_join_phase`]: receives the program,
/// and the cursor of each input, on the row of the match.
type JoinPhaseSink<'a> =
    dyn FnMut(&mut ProgramBuilder, &[JoinInputCursor<'_>; JOIN_ARITY]) -> Result<()> + 'a;

/// Emit one join delta phase: nested loops over every joined table — reading
/// the transaction delta for tables in the phase's subset and the post-state
/// btree for the rest — with the delta tables outermost so the probe scans
/// run on the btree side. At the innermost level the ON predicates and WHERE
/// are evaluated, the signed weight product lands in `w_reg`, and `sink`
/// emits the per-match work with all cursors positioned (its array holds
/// the cursor of each input, by position).
#[expect(clippy::too_many_arguments)]
fn emit_join_phase(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    view_name: &str,
    contract: &JoinContract,
    sides: &[JoinSide; JOIN_ARITY],
    negate: bool,
    w_reg: usize,
    sink: &mut JoinPhaseSink<'_>,
) -> Result<()> {
    // A physical input may carry several SQL bindings after a previous binary
    // join. Bound expressions are retargeted to fresh phase ids and every
    // column is seeded from the one physical cursor declared by that edge.
    let mut binding_remap = BindingRemap::default();
    let mut phase_bindings = Vec::new();
    for input in &contract.inputs {
        for binding in &input.schema.bindings {
            let phase_id = program.table_reference_counter.next();
            let previous = binding_remap.insert(binding.logical_id, phase_id);
            turso_assert!(
                previous.is_none(),
                "a join phase must expose each logical binding exactly once"
            );
            phase_bindings.push((binding, phase_id));
        }
    }
    let table_references = TableReferences::new(
        phase_bindings
            .iter()
            .map(|(binding, phase_id)| {
                make_joined_table(&binding.table, &binding.identifier, *phase_id)
            })
            .collect(),
        vec![],
    );

    let cursors = std::array::from_fn::<_, JOIN_ARITY, _>(|position| {
        contract.inputs[position].open(program, view_name, sides[position])
    });

    // Nest delta tables outermost.
    let mut order = [0, 1];
    order.sort_by_key(|&i| sides[i] == JoinSide::Btree);

    let phase_done_label = program.allocate_label();
    let loop_labels = std::array::from_fn::<_, JOIN_ARITY, _>(|_| program.allocate_label());
    let next_labels = std::array::from_fn::<_, JOIN_ARITY, _>(|_| program.allocate_label());
    // For each loop depth: the column that holds the multiplicity of the row
    // and the register that gets it. A row without such a column counts once.
    let multiplicity_regs = order.map(|pos| {
        cursors[pos]
            .multiplicity_column()
            .map(|column| (column, program.alloc_register()))
    });

    for (depth, &pos) in order.iter().enumerate() {
        program.emit_insn(Insn::Rewind {
            cursor_id: cursors[pos].cursor_id,
            pc_if_empty: if depth == 0 {
                phase_done_label
            } else {
                next_labels[depth - 1]
            },
        });
        program.preassign_label_to_next_insn(loop_labels[depth]);
        if let Some((column, dest)) = multiplicity_regs[depth] {
            program.emit_insn(Insn::Column {
                cursor_id: cursors[pos].cursor_id,
                column,
                dest,
                default: None,
            });
        }
    }

    // Bind every logical column to the physical arrangement/delta slot used
    // in this phase. This keeps expression translation independent of record
    // layout (aggregate arrangements can project away accumulator payloads,
    // while ephemeral deltas carry identity before their values).
    resolver.enable_expr_to_reg_cache();
    for cursor in &cursors {
        let schema = &cursor.input.schema;
        for (logical_column, column) in schema.columns.iter().enumerate() {
            let Some(expr) = column else {
                continue;
            };
            let value_reg = program.alloc_register();
            cursor.emit_value(program, logical_column, value_reg);
            let bound = remap_bound_expr(expr, &binding_remap)?;
            resolver.cache_expr_reg(std::borrow::Cow::Owned(bound), value_reg);
        }
        for (binding_index, binding) in schema.bindings.iter().enumerate() {
            let rowid_reg = program.alloc_register();
            if !cursor.emit_binding_rowid(program, binding_index, rowid_reg) {
                continue;
            }
            let phase_id = *binding_remap.get(&binding.logical_id).ok_or_else(|| {
                LimboError::InternalError(
                    "join binding rowid has no phase-local binding".to_string(),
                )
            })?;
            resolver.cache_expr_reg(
                std::borrow::Cow::Owned(ast::Expr::RowId {
                    database: None,
                    table: phase_id,
                }),
                rowid_reg,
            );
        }
    }

    // ON predicates and WHERE: a FALSE or NULL result means this combination
    // is not a join output.
    let innermost_next = next_labels[JOIN_ARITY - 1];
    for condition in &contract.on {
        let bound = remap_bound_expr(condition, &binding_remap)?;
        let pred_true = program.allocate_label();
        translate_condition_expr(
            program,
            &table_references,
            &bound,
            ConditionMetadata {
                jump_if_condition_is_true: false,
                jump_target_when_true: pred_true,
                jump_target_when_false: innermost_next,
                jump_target_when_null: innermost_next,
            },
            resolver,
        )?;
        program.preassign_label_to_next_insn(pred_true);
    }

    // Signed weight: the phase sign times the multiplicity of each input row.
    program.emit_int(if negate { -1 } else { 1 }, w_reg);
    for (_, multiplicity_reg) in multiplicity_regs.iter().flatten() {
        program.emit_insn(Insn::Multiply {
            lhs: w_reg,
            rhs: *multiplicity_reg,
            dest: w_reg,
        });
    }

    sink(program, &cursors)?;

    for depth in (0..JOIN_ARITY).rev() {
        program.preassign_label_to_next_insn(next_labels[depth]);
        program.emit_insn(Insn::Next {
            cursor_id: cursors[order[depth]].cursor_id,
            pc_if_next: loop_labels[depth],
            fullscan: false,
            is_index: false,
        });
    }
    program.preassign_label_to_next_insn(phase_done_label);
    Ok(())
}

/// Emit a join's natural delta row into a typed ephemeral stream. The join
/// knows only its declared inputs and predicates; downstream group keys,
/// aggregate arguments, filters, and projections are evaluated by their own
/// operators from this stream.
///
/// The returned emitted output is validated against the node's planned
/// identity and binding namespace before the dispatcher can publish it.
pub(super) fn emit_inner_join(
    program: &mut ProgramBuilder,
    node: MaintenanceNode,
    contract: &JoinContract,
    input: MaintenanceInput,
    resolver: &mut Resolver<'_>,
) -> Result<EmittedNodeOutput> {
    let width = node.output().schema.len();
    let natural_width = contract
        .inputs
        .iter()
        .map(|input| input.schema.len())
        .sum::<usize>();
    turso_assert!(
        width == natural_width,
        "join physical inputs must match the planned output schema"
    );

    let channel = node.open_emitted_delta(program, "join")?;

    // [transport identity..., binding rowids..., natural join row..., weight].
    let eph_rec_start = program.alloc_registers(channel.record_width());
    let eph_value_start = eph_rec_start + channel.value_start;
    let eph_weight_reg = eph_rec_start + channel.weight_column;

    for &(sides, negate) in binary_join_phases(input) {
        emit_join_phase(
            program,
            resolver,
            node.view_name,
            contract,
            &sides,
            negate,
            eph_weight_reg,
            &mut |program, cursors| {
                match channel.identity {
                    DeltaIdentity::BindingRowids(expected_width) => {
                        let mut destination = eph_rec_start;
                        for cursor in cursors {
                            turso_assert!(
                                matches!(cursor.identity(), DeltaIdentity::BindingRowids(_)),
                                "binding-rowid join output requires binding-rowid inputs"
                            );
                            destination += cursor.emit_identity(program, destination);
                        }
                        turso_assert!(
                            destination == eph_rec_start + expected_width,
                            "join binding-rowid output width must equal its input identities"
                        );
                    }
                    DeltaIdentity::OperatorKey(2) => {
                        for (position, cursor) in cursors.iter().enumerate() {
                            let source_start = program.alloc_registers(cursor.identity().width());
                            let width = cursor.emit_identity(program, source_start);
                            program.emit_insn(Insn::MakeRecord {
                                start_reg: to_u32(source_start),
                                count: to_u32(width),
                                dest_reg: to_u32(eph_rec_start + position),
                                index_name: None,
                                affinity_str: None,
                            });
                        }
                    }
                    DeltaIdentity::OperatorRowid | DeltaIdentity::OperatorKey(_) => {
                        return Err(LimboError::InternalError(
                            "binary inner join has an invalid planned identity".to_string(),
                        ));
                    }
                }
                let mut output_binding = 0;
                for cursor in cursors {
                    for input_binding in 0..cursor.input.schema.bindings.len() {
                        if let Some(output_column) = channel.binding_rowid_columns[output_binding] {
                            if output_column < channel.identity_width() {
                                turso_assert!(
                                    channel.identity
                                        == DeltaIdentity::BindingRowids(
                                            channel.schema.bindings.len()
                                        )
                                        && output_column == output_binding,
                                    "binding-rowid transport slots must follow binding order"
                                );
                            } else {
                                turso_assert!(
                                    cursor.emit_binding_rowid(
                                        program,
                                        input_binding,
                                        eph_rec_start + output_column,
                                    ),
                                    "planned join rowid provenance is unavailable from its input"
                                );
                            }
                        }
                        output_binding += 1;
                    }
                }
                turso_assert!(
                    output_binding == channel.schema.bindings.len(),
                    "join input bindings must match its output provenance contract"
                );
                let mut destination = eph_value_start;
                for cursor in cursors {
                    for column in 0..cursor.input.schema.len() {
                        cursor.emit_value(program, column, destination);
                        destination += 1;
                    }
                }
                turso_assert!(
                    destination == eph_value_start + width,
                    "join stream row does not match its declared schema"
                );
                channel.emit_append(program, eph_rec_start);
                Ok(())
            },
        )?;
    }

    node.emitted(channel)
}

/// Emit a semi or anti join: the rows of the first input that some (semi) or
/// no (anti) row of the second input matches under the ON predicates.
///
/// For each row of the first input, a hidden table stored under the row's
/// rowid keeps:
///
/// - `present`: the row's multiplicity, the integral of the first input's
///   delta;
/// - `matches`: its number of ON matches, the integral of the bilinear join
///   delta `dA ⋈ B + A ⋈ dB − dA ⋈ dB`;
/// - `published`: the weight the row has in the output, which is `present`
///   when the match test passes (`matches > 0` for semi, `matches == 0` for
///   anti) and zero otherwise, and the image published with it.
///
/// One run first sums the changes to both counts per row in a scratch table
/// (the consolidated delta), then visits each changed row once: it adds the
/// sums to the stored counts and emits the change of the row's output
/// weight. Summing first makes the result independent of the order of the
/// delta rows, and visiting each row once means every decision reads the
/// row's final counts. A row inserted and deleted by the same statement
/// therefore never reaches the output.
pub(super) fn emit_semi_or_anti_join(
    program: &mut ProgramBuilder,
    node: MaintenanceNode,
    kind: dag::JoinKind,
    contract: &JoinContract,
    input: MaintenanceInput,
    schema: &Schema,
    resolver: &mut Resolver<'_>,
) -> Result<EmittedNodeOutput> {
    let view_name = node.view_name;
    let keeps_matched_rows = match kind {
        dag::JoinKind::Semi => true,
        dag::JoinKind::Anti => false,
        dag::JoinKind::Inner => {
            return Err(LimboError::InternalError(
                "an inner join has no per-row match state".to_string(),
            ))
        }
    };
    let rows = &contract.inputs[0];
    let output = node.open_emitted_delta(program, "semi_join")?;
    if output.width != rows.schema.len()
        || output.identity_width() != 1
        || !matches!(
            rows.arrangement.identity_columns(),
            [ArrangementIdentityColumn::RowId]
        )
    {
        return Err(LimboError::InternalError(
            "semi or anti join rows must be identified by the rowid of their arrangement"
                .to_string(),
        ));
    }

    let state_name = node.state.match_counts_table_name()?.to_string();
    let state_table = schema
        .get_btree_table(NamespaceId::ROOT, &state_name)
        .ok_or_else(|| {
            LimboError::InternalError(format!(
                "semi or anti join state {state_name} of materialized view {view_name} not found"
            ))
        })?;

    let state_cursor = program.alloc_cursor_id(CursorType::BTreeTable(state_table.clone()));
    program.emit_insn(Insn::OpenWrite {
        cursor_id: state_cursor,
        root_page: RegisterOrLiteral::Literal(state_table.root_page),
        db: 0,
    });
    let rows_cursor = rows.open(program, view_name, JoinSide::Btree);
    // Per changed row, keyed by its rowid: (present change, matches change,
    // whether the row's own delta was non-empty).
    let changes_table = Arc::new(scratch_table(&format!("{state_name}_changes"), 3)?);
    let changes_cursor = program.alloc_cursor_id(CursorType::BTreeTable(changes_table));
    program.emit_insn(Insn::OpenEphemeral {
        cursor_id: changes_cursor,
        is_table: true,
    });

    let zero_reg = program.alloc_register();
    program.emit_int(0, zero_reg);
    let row_reg = program.alloc_register();
    let present_change_reg = program.alloc_register();
    let matches_change_reg = program.alloc_register();
    let return_reg = program.alloc_register();
    let sums_start = program.alloc_registers(3);
    let sums_record_reg = program.alloc_register();
    let add_change_label = program.allocate_label();
    let corrupt_label = program.allocate_label();
    let start_label = program.allocate_label();
    let end_label = program.allocate_label();

    program.emit_insn(Insn::Goto {
        target_pc: start_label,
    });
    emit_add_change_subroutine(
        program,
        add_change_label,
        changes_cursor,
        row_reg,
        present_change_reg,
        matches_change_reg,
        sums_start,
        sums_record_reg,
        zero_reg,
        return_reg,
    );
    program.preassign_label_to_next_insn(start_label);

    // The first input's own delta changes `present`. Population reads the
    // whole arrangement instead.
    let presence = rows.open(
        program,
        view_name,
        match input {
            MaintenanceInput::TransactionDelta => JoinSide::Delta,
            MaintenanceInput::BaseTable => JoinSide::Btree,
        },
    );
    let presence_done = program.allocate_label();
    let presence_loop = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id: presence.cursor_id,
        pc_if_empty: presence_done,
    });
    program.preassign_label_to_next_insn(presence_loop);
    match presence.multiplicity_column() {
        Some(column) => program.emit_insn(Insn::Column {
            cursor_id: presence.cursor_id,
            column,
            dest: present_change_reg,
            default: None,
        }),
        None => program.emit_int(1, present_change_reg),
    }
    presence.emit_identity(program, row_reg);
    program.emit_int(0, matches_change_reg);
    program.emit_insn(Insn::Gosub {
        target_pc: add_change_label,
        return_reg,
    });
    program.emit_insn(Insn::Next {
        cursor_id: presence.cursor_id,
        pc_if_next: presence_loop,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(presence_done);

    // Each changed ON match changes `matches` of its first-input row.
    let match_weight_reg = program.alloc_register();
    for &(sides, negate) in binary_join_phases(input) {
        emit_join_phase(
            program,
            resolver,
            view_name,
            contract,
            &sides,
            negate,
            match_weight_reg,
            &mut |program, cursors| {
                cursors[0].emit_identity(program, row_reg);
                program.emit_int(0, present_change_reg);
                program.emit_insn(Insn::Copy {
                    src_reg: match_weight_reg,
                    dst_reg: matches_change_reg,
                    extra_amount: 0,
                });
                program.emit_insn(Insn::Gosub {
                    target_pc: add_change_label,
                    return_reg,
                });
                Ok(())
            },
        )?;
    }

    // Visit each changed row once.
    // State record: [present, matches, published, output image...], where the
    // image is the row's values followed by its available binding rowids.
    let image_width = output.width
        + output
            .binding_rowid_columns
            .iter()
            .filter(|column| column.is_some())
            .count();
    let state_width = 3 + image_width;
    let state_start = program.alloc_registers(state_width);
    let present_reg = state_start;
    let matches_reg = state_start + 1;
    let published_reg = state_start + 2;
    let image_start = state_start + 3;
    let image_binding_rowid_regs = {
        let mut next = image_start + output.width;
        output
            .binding_rowid_columns
            .iter()
            .map(|column| {
                column.map(|_| {
                    next += 1;
                    next - 1
                })
            })
            .collect::<Vec<_>>()
    };
    let own_delta_reg = sums_start + 2;
    let new_weight_reg = program.alloc_register();
    let retract_weight_reg = program.alloc_register();
    let state_record_reg = program.alloc_register();

    let visit_loop = program.allocate_label();
    let visit_next = program.allocate_label();
    let visit_done = program.allocate_label();
    let new_row = program.allocate_label();
    let counted = program.allocate_label();
    let has_rows = program.allocate_label();
    let decided = program.allocate_label();
    let publish = program.allocate_label();
    let add_new_image = program.allocate_label();
    let store = program.allocate_label();
    let delete_state = program.allocate_label();

    program.emit_insn(Insn::Rewind {
        cursor_id: changes_cursor,
        pc_if_empty: visit_done,
    });
    program.preassign_label_to_next_insn(visit_loop);
    program.emit_insn(Insn::RowId {
        cursor_id: changes_cursor,
        dest: row_reg,
    });
    for column in 0..3 {
        program.emit_insn(Insn::Column {
            cursor_id: changes_cursor,
            column,
            dest: sums_start + column,
            default: None,
        });
    }
    program.emit_insn(Insn::NotExists {
        cursor: state_cursor,
        rowid_reg: row_reg,
        target_pc: new_row,
    });
    for column in 0..state_width {
        program.emit_insn(Insn::Column {
            cursor_id: state_cursor,
            column,
            dest: state_start + column,
            default: None,
        });
    }
    program.emit_insn(Insn::Goto { target_pc: counted });
    program.preassign_label_to_next_insn(new_row);
    for reg in [present_reg, matches_reg, published_reg] {
        program.emit_int(0, reg);
    }
    if image_width > 0 {
        program.emit_insn(Insn::Null {
            dest: image_start,
            dest_end: Some(image_start + image_width - 1),
        });
    }
    program.preassign_label_to_next_insn(counted);
    program.emit_insn(Insn::Add {
        lhs: present_reg,
        rhs: sums_start,
        dest: present_reg,
    });
    program.emit_insn(Insn::Add {
        lhs: matches_reg,
        rhs: sums_start + 1,
        dest: matches_reg,
    });
    // Counts are integrals of z-sets that can only hold existing rows and
    // pairs: neither is negative, and a row that is gone has no matches.
    for reg in [present_reg, matches_reg] {
        program.emit_insn(Insn::Lt {
            lhs: reg,
            rhs: zero_reg,
            target_pc: corrupt_label,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
    }
    program.emit_insn(Insn::If {
        reg: present_reg,
        target_pc: has_rows,
        jump_if_null: false,
    });
    program.emit_insn(Insn::If {
        reg: matches_reg,
        target_pc: corrupt_label,
        jump_if_null: false,
    });
    program.preassign_label_to_next_insn(has_rows);
    program.emit_int(0, new_weight_reg);
    if keeps_matched_rows {
        program.emit_insn(Insn::IfNot {
            reg: matches_reg,
            target_pc: decided,
            jump_if_null: false,
        });
    } else {
        program.emit_insn(Insn::If {
            reg: matches_reg,
            target_pc: decided,
            jump_if_null: false,
        });
    }
    program.emit_insn(Insn::Copy {
        src_reg: present_reg,
        dst_reg: new_weight_reg,
        extra_amount: 0,
    });
    program.preassign_label_to_next_insn(decided);
    // Republish when the weight changes, or when the row's own delta may have
    // changed its values while it stays in the output.
    program.emit_insn(Insn::Ne {
        lhs: new_weight_reg,
        rhs: published_reg,
        target_pc: publish,
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });
    program.emit_insn(Insn::IfNot {
        reg: own_delta_reg,
        target_pc: store,
        jump_if_null: false,
    });
    program.emit_insn(Insn::IfNot {
        reg: new_weight_reg,
        target_pc: store,
        jump_if_null: false,
    });
    program.preassign_label_to_next_insn(publish);
    program.emit_insn(Insn::IfNot {
        reg: published_reg,
        target_pc: add_new_image,
        jump_if_null: false,
    });
    program.emit_insn(Insn::Subtract {
        lhs: zero_reg,
        rhs: published_reg,
        dest: retract_weight_reg,
    });
    emit_ephemeral_delta_row(
        program,
        &output,
        row_reg,
        &image_binding_rowid_regs,
        image_start,
        retract_weight_reg,
    );
    program.preassign_label_to_next_insn(add_new_image);
    program.emit_insn(Insn::IfNot {
        reg: new_weight_reg,
        target_pc: store,
        jump_if_null: false,
    });
    // The arrangement is already in its post-statement state.
    program.emit_insn(Insn::SeekRowid {
        cursor_id: rows_cursor.cursor_id,
        src_reg: row_reg,
        target_pc: corrupt_label,
    });
    for column in 0..rows.schema.len() {
        rows_cursor.emit_value(program, column, image_start + column);
    }
    for (binding, reg) in image_binding_rowid_regs.iter().enumerate() {
        if let Some(reg) = reg {
            turso_assert!(
                rows_cursor.emit_binding_rowid(program, binding, *reg),
                "semi or anti join output rowid provenance is unavailable from its input"
            );
        }
    }
    emit_ephemeral_delta_row(
        program,
        &output,
        row_reg,
        &image_binding_rowid_regs,
        image_start,
        new_weight_reg,
    );
    program.preassign_label_to_next_insn(store);
    program.emit_insn(Insn::Copy {
        src_reg: new_weight_reg,
        dst_reg: published_reg,
        extra_amount: 0,
    });
    // `present` is zero only when `matches` is zero too (checked above).
    program.emit_insn(Insn::IfNot {
        reg: present_reg,
        target_pc: delete_state,
        jump_if_null: false,
    });
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(state_start),
        count: to_u32(state_width),
        dest_reg: to_u32(state_record_reg),
        index_name: None,
        affinity_str: None,
    });
    program.emit_insn(Insn::Insert {
        cursor: state_cursor,
        key_reg: row_reg,
        record_reg: state_record_reg,
        flag: InsertFlags(InsertFlags::REQUIRE_SEEK | InsertFlags::SKIP_STATEMENT_CHANGE_COUNT),
        table_name: state_name.clone(),
    });
    program.emit_insn(Insn::Goto {
        target_pc: visit_next,
    });
    program.preassign_label_to_next_insn(delete_state);
    program.emit_insn(Insn::NotExists {
        cursor: state_cursor,
        rowid_reg: row_reg,
        target_pc: visit_next,
    });
    program.emit_insn(Insn::Delete {
        cursor_id: state_cursor,
        table_name: state_name,
        is_part_of_update: true,
    });
    program.preassign_label_to_next_insn(visit_next);
    program.emit_insn(Insn::Next {
        cursor_id: changes_cursor,
        pc_if_next: visit_loop,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(visit_done);

    program.emit_insn(Insn::Goto {
        target_pc: end_label,
    });
    program.preassign_label_to_next_insn(corrupt_label);
    program.emit_insn(Insn::Halt {
        constraint_info: None,
        err_code: crate::error::SQLITE_ERROR,
        description: format!("materialized view {view_name} semi or anti join state is corrupted"),
        on_error: None,
        description_reg: None,
    });
    program.preassign_label_to_next_insn(end_label);
    node.emitted(output)
}

/// Emit the subroutine that adds one change to a row's sums in the scratch
/// table: `(row_reg, present_change_reg, matches_change_reg)` in, sums
/// `(present change, matches change, own delta seen)` stored under `row_reg`.
#[expect(clippy::too_many_arguments)]
fn emit_add_change_subroutine(
    program: &mut ProgramBuilder,
    label: crate::vdbe::BranchOffset,
    changes_cursor: usize,
    row_reg: usize,
    present_change_reg: usize,
    matches_change_reg: usize,
    sums_start: usize,
    sums_record_reg: usize,
    zero_reg: usize,
    return_reg: usize,
) {
    let first_change = program.allocate_label();
    let add = program.allocate_label();
    let write = program.allocate_label();
    program.preassign_label_to_next_insn(label);
    program.emit_insn(Insn::NotExists {
        cursor: changes_cursor,
        rowid_reg: row_reg,
        target_pc: first_change,
    });
    for column in 0..3 {
        program.emit_insn(Insn::Column {
            cursor_id: changes_cursor,
            column,
            dest: sums_start + column,
            default: None,
        });
    }
    program.emit_insn(Insn::Goto { target_pc: add });
    program.preassign_label_to_next_insn(first_change);
    for column in 0..3 {
        program.emit_int(0, sums_start + column);
    }
    program.preassign_label_to_next_insn(add);
    program.emit_insn(Insn::Add {
        lhs: sums_start,
        rhs: present_change_reg,
        dest: sums_start,
    });
    program.emit_insn(Insn::Add {
        lhs: sums_start + 1,
        rhs: matches_change_reg,
        dest: sums_start + 1,
    });
    program.emit_insn(Insn::Eq {
        lhs: present_change_reg,
        rhs: zero_reg,
        target_pc: write,
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });
    program.emit_int(1, sums_start + 2);
    program.preassign_label_to_next_insn(write);
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(sums_start),
        count: 3,
        dest_reg: to_u32(sums_record_reg),
        index_name: None,
        affinity_str: None,
    });
    program.emit_insn(Insn::Insert {
        cursor: changes_cursor,
        key_reg: row_reg,
        record_reg: sums_record_reg,
        flag: InsertFlags::new()
            .require_seek()
            .is_ephemeral_table_insert(),
        table_name: String::new(),
    });
    program.emit_insn(Insn::Return {
        return_reg,
        can_fallthrough: false,
    });
}

impl JoinInputContract {
    /// Opens a read cursor on the delta of the input or on its arrangement,
    /// as `side` selects. An ephemeral delta is open already, so a cursor on
    /// it is the cursor of the stream.
    fn open(
        &self,
        program: &mut ProgramBuilder,
        view_name: &str,
        side: JoinSide,
    ) -> JoinInputCursor<'_> {
        let storage = self.arrangement.table();
        let cursor_id = match (side, &self.delta) {
            (
                JoinSide::Delta,
                DeltaSource::BaseTable {
                    table: delta_table, ..
                },
            ) => {
                turso_assert!(
                    self.schema.len() == delta_table.columns().len()
                        && (Arc::ptr_eq(storage, delta_table)
                            || storage.root_page == delta_table.root_page),
                    "join delta and arrangement must describe the same relation"
                );
                let cursor_id = program.alloc_cursor_id(CursorType::ViewDelta {
                    view_name: view_name.to_string(),
                    table: delta_table.clone(),
                });
                program.emit_insn(Insn::OpenRead {
                    cursor_id,
                    root_page: 0,
                    db: 0,
                });
                cursor_id
            }
            (JoinSide::Delta, DeltaSource::Ephemeral(channel)) => channel.cursor_id,
            (JoinSide::Btree, _) => {
                let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(storage.clone()));
                program.emit_insn(Insn::OpenRead {
                    cursor_id,
                    root_page: storage.root_page,
                    db: 0,
                });
                cursor_id
            }
        };
        JoinInputCursor {
            input: self,
            side,
            cursor_id,
        }
    }
}

impl JoinInputCursor<'_> {
    /// Emits the identity of the current row into the registers that start
    /// at `dest`, and returns the width of the identity.
    fn emit_identity(&self, program: &mut ProgramBuilder, dest: usize) -> usize {
        let identity = self.identity();
        match (self.side, &self.input.delta) {
            (JoinSide::Delta, DeltaSource::BaseTable { .. }) => {
                turso_assert!(
                    identity == DeltaIdentity::BindingRowids(1),
                    "base-table delta identity must be its rowid"
                );
                program.emit_insn(Insn::RowId {
                    cursor_id: self.cursor_id,
                    dest,
                });
            }
            (JoinSide::Delta, DeltaSource::Ephemeral(_)) => {
                for column in 0..identity.width() {
                    program.emit_insn(Insn::Column {
                        cursor_id: self.cursor_id,
                        column,
                        dest: dest + column,
                        default: None,
                    });
                }
            }
            (JoinSide::Btree, _) => {
                let columns = self.input.arrangement.identity_columns();
                for (offset, column) in columns.iter().enumerate() {
                    self.emit_arrangement_column(program, *column, dest + offset);
                }
            }
        }
        identity.width()
    }

    /// The identity of the rows that the cursor reads.
    fn identity(&self) -> DeltaIdentity {
        match self.side {
            JoinSide::Delta => self.input.delta.identity(),
            JoinSide::Btree => self.input.arrangement.identity(),
        }
    }

    /// Emits the SQL rowid of binding `binding` of the current row into
    /// `dest`. Returns false, and emits nothing, when the input does not keep
    /// that rowid.
    fn emit_binding_rowid(
        &self,
        program: &mut ProgramBuilder,
        binding: usize,
        dest: usize,
    ) -> bool {
        match (self.side, &self.input.delta) {
            (JoinSide::Delta, DeltaSource::BaseTable { table, .. }) => {
                turso_assert!(
                    binding == 0,
                    "a base-table delta exposes exactly one logical binding"
                );
                if !table.has_rowid {
                    return false;
                }
                program.emit_insn(Insn::RowId {
                    cursor_id: self.cursor_id,
                    dest,
                });
                true
            }
            (JoinSide::Delta, DeltaSource::Ephemeral(channel)) => {
                let Some(column) = channel
                    .binding_rowid_columns
                    .get(binding)
                    .copied()
                    .flatten()
                else {
                    return false;
                };
                program.emit_insn(Insn::Column {
                    cursor_id: self.cursor_id,
                    column,
                    dest,
                    default: None,
                });
                true
            }
            (JoinSide::Btree, _) => {
                let Some(column) = self
                    .input
                    .arrangement
                    .binding_rowid_columns()
                    .get(binding)
                    .copied()
                    .flatten()
                else {
                    return false;
                };
                self.emit_arrangement_column(program, column, dest);
                true
            }
        }
    }

    /// Emits the value of logical column `column` of the current row into
    /// `dest`.
    fn emit_value(&self, program: &mut ProgramBuilder, column: usize, dest: usize) {
        match (self.side, &self.input.delta) {
            (JoinSide::Delta, DeltaSource::Ephemeral(channel)) => {
                program.emit_insn(Insn::Column {
                    cursor_id: self.cursor_id,
                    column: channel.value_start + column,
                    dest,
                    default: None,
                });
            }
            (JoinSide::Delta, DeltaSource::BaseTable { .. }) => {
                program.emit_column_or_rowid(self.cursor_id, column, dest);
            }
            (JoinSide::Btree, _) => program.emit_column_or_rowid(
                self.cursor_id,
                self.input.arrangement.value_columns()[column],
                dest,
            ),
        }
    }

    /// The column that holds the signed multiplicity of the current row: the
    /// weight of a delta row, or the count of an arrangement row. `None` when
    /// each row of the arrangement counts once.
    fn multiplicity_column(&self) -> Option<usize> {
        match (self.side, &self.input.delta) {
            // A transaction-delta cursor keeps the weight after the logical
            // columns.
            (JoinSide::Delta, DeltaSource::BaseTable { .. }) => Some(self.input.schema.len()),
            (JoinSide::Delta, DeltaSource::Ephemeral(channel)) => Some(channel.weight_column),
            (JoinSide::Btree, _) => self.input.arrangement.count_column(),
        }
    }

    /// Emits the arrangement location `column` of the current row into
    /// `dest`.
    fn emit_arrangement_column(
        &self,
        program: &mut ProgramBuilder,
        column: ArrangementIdentityColumn,
        dest: usize,
    ) {
        match column {
            ArrangementIdentityColumn::RowId => {
                program.emit_insn(Insn::RowId {
                    cursor_id: self.cursor_id,
                    dest,
                });
            }
            ArrangementIdentityColumn::Column(column) => {
                program.emit_insn(Insn::Column {
                    cursor_id: self.cursor_id,
                    column,
                    dest,
                    default: None,
                });
            }
        }
    }
}
