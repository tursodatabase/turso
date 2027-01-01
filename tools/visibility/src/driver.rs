//! The driver. Cargo runs it in place of `rustc` for the crates of the
//! workspace. It compiles a crate as `rustc` does. It also writes the facts of
//! the crate next to the `.rmeta` file: the modules, the items, the structs,
//! the uses of items, the bounds that the signatures of items give, and the
//! names in the code of the crate that the build does not compile.

use std::path::{Path, PathBuf};

use rustc_data_structures::fx::{FxHashMap, FxHashSet};
use rustc_hir::def::{CtorOf, DefKind, Res};
use rustc_hir::def_id::{CrateNum, DefId, LocalDefId, CRATE_DEF_ID, CRATE_DEF_INDEX, LOCAL_CRATE};
use rustc_hir::{self as hir, HirId};
use rustc_lint::{LateContext, LateLintPass};
use rustc_middle::middle::codegen_fn_attrs::CodegenFnAttrFlags;
use rustc_middle::middle::privacy::Level;
use rustc_middle::ty::adjustment::Adjust;
use rustc_middle::ty::{self, Ty, TyCtxt};
use rustc_session::config::{CrateType, OutFileName, OutputType};
use rustc_session::lint::builtin::DEAD_CODE;
use rustc_session::lint::Level as LintLevel;
use rustc_span::{sym, FileName, Span};

use crate::facts::{Bound, Crate, Facts, Item, Key, Marker, Module, Struct, Use, Vis};

/// The command sets this variable to the workspace root. Without it, the
/// driver only compiles.
pub(crate) const ROOT_ENV: &str = "TURSO_VISIBILITY_ROOT";

/// Compiles a crate. `args` are the arguments of `rustc`, after the path of
/// `rustc` itself.
pub(crate) fn run(args: Vec<String>) -> i32 {
    let root = std::env::var_os(ROOT_ENV).map(PathBuf::from);
    let mut callbacks = Callbacks { root };
    rustc_driver::catch_with_exit_code(|| rustc_driver::run_compiler(&args, &mut callbacks))
}

struct Callbacks {
    root: Option<PathBuf>,
}

impl rustc_driver::Callbacks for Callbacks {
    fn config(&mut self, config: &mut rustc_interface::interface::Config) {
        let Some(root) = self.root.clone() else {
            return;
        };
        config.register_lints = Some(Box::new(move |_, store| {
            let root = root.clone();
            store.register_late_pass(move |_| Box::new(Collector::new(root.clone())));
        }));
    }
}

/// A lint pass that reports nothing. It visits the whole crate, and records
/// the facts.
struct Collector {
    root: PathBuf,
    /// Each item, field and associated item, with the span of its `pub...`.
    /// The span is empty for a private item.
    items: Vec<(LocalDefId, Span)>,
    /// The variants, the fields of variants, and the methods of traits. They
    /// have the visibility of their container.
    members: Vec<LocalDefId>,
    /// A definition, a module that uses it, and how the use counts.
    uses: FxHashSet<(DefId, LocalDefId, Access)>,
    /// Each pair is a definition and a `use` item that re-exports it.
    reexports: Vec<(DefId, LocalDefId)>,
    modules: Vec<LocalDefId>,
    /// The trait `impl` blocks.
    trait_impls: Vec<LocalDefId>,
    structs: Vec<LocalDefId>,
    /// The structs that have methods.
    with_methods: FxHashSet<LocalDefId>,
}

/// How a use counts for the `dead_code` lint of `rustc`.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Access {
    /// False if the use only writes a field.
    reads: bool,
    /// False if the lint does not count the use.
    counts: bool,
}

rustc_session::impl_lint_pass!(Collector => []);

impl Collector {
    fn new(root: PathBuf) -> Self {
        let (items, members, uses, reexports, modules, trait_impls) = Default::default();
        let (structs, with_methods) = Default::default();
        Collector {
            root,
            items,
            members,
            uses,
            reexports,
            modules,
            trait_impls,
            structs,
            with_methods,
        }
    }
}

impl<'tcx> LateLintPass<'tcx> for Collector {
    fn check_path(&mut self, cx: &LateContext<'tcx>, path: &hir::Path<'tcx>, hir_id: HirId) {
        // Each module in the path must be visible too.
        for segment in path.segments {
            self.add_res(cx, segment.res, hir_id);
        }
        self.add_res(cx, path.res, hir_id);
    }

    fn check_expr(&mut self, cx: &LateContext<'tcx>, expr: &'tcx hir::Expr<'tcx>) {
        let typeck = cx.typeck_results();
        match &expr.kind {
            hir::ExprKind::MethodCall(..) => {
                if let Some(def_id) = typeck.type_dependent_def_id(expr.hir_id) {
                    self.add_use(cx, def_id, expr.hir_id, true, true);
                }
            }
            hir::ExprKind::Path(qpath @ hir::QPath::TypeRelative(..)) => {
                let res = cx.qpath_res(qpath, expr.hir_id);
                self.add_res(cx, res, expr.hir_id);
            }
            hir::ExprKind::Field(base, _) => {
                if let ty::Adt(adt, _) = typeck.expr_ty_adjusted(base).kind() {
                    let index = typeck.field_index(expr.hir_id);
                    let field = adt.non_enum_variant().fields[index].did;
                    self.add_use(cx, field, expr.hir_id, !is_written(cx, expr), true);
                }
            }
            hir::ExprKind::OffsetOf(..) => {
                let offsets = typeck.offset_of_data();
                let Some((container, fields)) = offsets.get(expr.hir_id) else {
                    return;
                };
                // Each field in the path of `offset_of!` must be visible.
                let mut ty = *container;
                for &(variant, index) in fields {
                    match ty.kind() {
                        ty::Adt(adt, args) => {
                            let field = &adt.variant(variant).fields[index];
                            self.add_use(cx, field.did, expr.hir_id, true, true);
                            let field_ty = field.ty(cx.tcx, args);
                            ty = cx.tcx.normalize_erasing_regions(cx.typing_env(), field_ty);
                        }
                        ty::Tuple(types) => ty = types[index.as_usize()],
                        _ => break,
                    }
                }
            }
            hir::ExprKind::Struct(qpath, fields, tail) => {
                let ty::Adt(adt, _) = typeck.expr_ty(expr).kind() else {
                    return;
                };
                let res = cx.qpath_res(qpath, expr.hir_id);
                // `check_path` does not see the variant in `Self::Variant {..}`.
                if let hir::QPath::TypeRelative(..) = qpath {
                    self.add_res(cx, res, expr.hir_id);
                }
                let variant = adt.variant_of_res(res);
                // A struct expression only writes the fields, except in a
                // union.
                let reads = adt.is_union();
                // `..base` moves the other fields, so all fields must be
                // visible.
                if let hir::StructTailExpr::Base(_) = tail {
                    for field in &variant.fields {
                        self.add_use(cx, field.did, expr.hir_id, reads, true);
                    }
                }
                for field in *fields {
                    let did = variant.fields[typeck.field_index(field.hir_id)].did;
                    self.add_use(cx, did, expr.hir_id, reads, true);
                }
            }
            _ => {}
        }
    }

    fn check_pat(&mut self, cx: &LateContext<'tcx>, pat: &'tcx hir::Pat<'tcx>) {
        let typeck = cx.typeck_results();
        match &pat.kind {
            hir::PatKind::Struct(qpath, fields, ..) => {
                let ty::Adt(adt, _) = typeck.pat_ty(pat).kind() else {
                    return;
                };
                let variant = adt.variant_of_res(cx.qpath_res(qpath, pat.hir_id));
                for field in *fields {
                    let did = variant.fields[typeck.field_index(field.hir_id)].did;
                    let reads = !matches!(field.pat.kind, hir::PatKind::Wild);
                    self.add_use(cx, did, pat.hir_id, reads, true);
                }
            }
            // The path of the pattern makes a use of each field. A field with
            // a pattern other than `_` is also read.
            hir::PatKind::TupleStruct(qpath, pats, dotdot) => {
                let ty::Adt(adt, _) = typeck.pat_ty(pat).kind() else {
                    return;
                };
                let variant = adt.variant_of_res(cx.qpath_res(qpath, pat.hir_id));
                let dotdot = dotdot.as_opt_usize().unwrap_or(pats.len());
                let missing = variant.fields.len() - pats.len();
                for (position, field_pat) in pats.iter().enumerate() {
                    if matches!(field_pat.kind, hir::PatKind::Wild) {
                        continue;
                    }
                    let index = if position < dotdot {
                        position
                    } else {
                        position + missing
                    };
                    let did = variant
                        .fields
                        .iter()
                        .nth(index)
                        .expect("a field of the pattern")
                        .did;
                    self.add_use(cx, did, pat.hir_id, true, true);
                }
            }
            hir::PatKind::Expr(hir::PatExpr {
                kind: hir::PatExprKind::Path(qpath @ hir::QPath::TypeRelative(..)),
                hir_id,
                ..
            }) => {
                let res = cx.qpath_res(qpath, *hir_id);
                self.add_res(cx, res, *hir_id);
            }
            _ => {}
        }
    }

    fn check_mod(&mut self, _: &LateContext<'tcx>, _: &'tcx hir::Mod<'tcx>, hir_id: HirId) {
        self.modules.push(hir_id.owner.def_id);
    }

    fn check_item(&mut self, cx: &LateContext<'tcx>, item: &'tcx hir::Item<'tcx>) {
        let def_id = item.owner_id.def_id;
        match item.kind {
            hir::ItemKind::Use(path, hir::UseKind::Single(_)) => {
                if !item.vis_span.is_empty() {
                    for &res in path.res.iter() {
                        if let Res::Def(_, did) = res {
                            self.reexports.push((did, def_id));
                        }
                    }
                }
            }
            hir::ItemKind::Impl(impl_) => {
                if impl_.of_trait.is_some() {
                    self.trait_impls.push(def_id);
                }
                self.with_methods
                    .extend(struct_with_methods(cx.tcx, def_id));
            }
            hir::ItemKind::Struct(..) => {
                self.structs.push(def_id);
                self.items.push((def_id, item.vis_span));
            }
            hir::ItemKind::Use(..)
            | hir::ItemKind::ExternCrate(..)
            | hir::ItemKind::Macro(..)
            | hir::ItemKind::ForeignMod { .. }
            | hir::ItemKind::GlobalAsm { .. } => {}
            _ => self.items.push((def_id, item.vis_span)),
        }
    }

    fn check_impl_item(&mut self, _: &LateContext<'tcx>, item: &'tcx hir::ImplItem<'tcx>) {
        self.items.push((item.owner_id.def_id, item.vis_span));
    }

    fn check_trait_item(&mut self, _: &LateContext<'tcx>, item: &'tcx hir::TraitItem<'tcx>) {
        // `rustc` reports the methods of a trait, but not its other items.
        if let hir::TraitItemKind::Fn(..) = item.kind {
            self.members.push(item.owner_id.def_id);
        }
    }

    fn check_foreign_item(&mut self, _: &LateContext<'tcx>, item: &'tcx hir::ForeignItem<'tcx>) {
        self.items.push((item.owner_id.def_id, item.vis_span));
    }

    fn check_variant(&mut self, _: &LateContext<'tcx>, variant: &'tcx hir::Variant<'tcx>) {
        self.members.push(variant.def_id);
    }

    fn check_field_def(&mut self, cx: &LateContext<'tcx>, field: &'tcx hir::FieldDef<'tcx>) {
        // A field of a variant cannot have `pub`.
        if cx.tcx.def_kind(cx.tcx.local_parent(field.def_id)) == DefKind::Variant {
            self.members.push(field.def_id);
        } else {
            self.items.push((field.def_id, field.vis_span));
        }
    }

    fn check_crate_post(&mut self, cx: &LateContext<'tcx>) {
        let tcx = cx.tcx;
        // Cargo also runs the driver for build scripts.
        if tcx.crate_name(LOCAL_CRATE).as_str() == "build_script_build" {
            return;
        }
        let OutFileName::Real(rmeta) = tcx.output_filenames(()).path(OutputType::Metadata) else {
            return;
        };
        let facts = Writer::new(tcx, &self.root).facts(self);
        let path = rmeta.with_extension("facts");
        if let Err(error) = facts.write(&path) {
            tcx.dcx()
                .fatal(format!("cannot write {}: {error}", path.display()));
        }
    }
}

impl Collector {
    /// Adds the use of a path. The `dead_code` lint of `rustc` does not count
    /// a path in a pattern, except a path of a constant or of a type alias. It
    /// also does not count a variant in an arm of a `match` that needs this
    /// variant. These are the rules of `handle_res` in
    /// `compiler/rustc_passes/src/dead.rs`. After a toolchain update, compare
    /// the two.
    fn add_res(&mut self, cx: &LateContext<'_>, res: Res, hir_id: HirId) {
        let tcx = cx.tcx;
        let counts = match res {
            Res::Def(DefKind::Const | DefKind::AssocConst | DefKind::TyAlias, _) => true,
            Res::Def(DefKind::Variant | DefKind::Ctor(CtorOf::Variant, _), def_id) => {
                !in_pattern(tcx, hir_id) && !in_arm_of(tcx, def_id, hir_id)
            }
            _ => !in_pattern(tcx, hir_id),
        };
        match res {
            Res::Def(_, def_id) => self.add_use(cx, def_id, hir_id, true, counts),
            // `Self(..)` in an `impl` block of a tuple struct.
            Res::SelfCtor(impl_id) => {
                if let ty::Adt(adt, _) = tcx.type_of(impl_id).instantiate_identity().kind() {
                    if let Some(ctor) = adt.non_enum_variant().ctor_def_id() {
                        self.add_use(cx, ctor, hir_id, true, counts);
                    }
                }
            }
            _ => {}
        }
    }

    /// `reads` is false if the use only writes a field. `counts` is false if
    /// the `dead_code` lint of `rustc` does not count the use.
    fn add_use(
        &mut self,
        cx: &LateContext<'_>,
        def_id: DefId,
        hir_id: HirId,
        reads: bool,
        counts: bool,
    ) {
        let tcx = cx.tcx;
        let module = tcx.parent_module(hir_id).to_local_def_id();
        let mut add = |def_id: DefId, reads: bool| {
            let counts = counts && counts_in_owner(tcx, def_id, hir_id);
            self.uses.insert((def_id, module, Access { reads, counts }));
        };
        match tcx.def_kind(def_id) {
            // A tuple struct constructor is only as visible as the least
            // visible field. The constructor does not read the fields.
            DefKind::Ctor(CtorOf::Struct, _) => {
                let adt = tcx.parent(def_id);
                for field in tcx.adt_def(adt).all_fields() {
                    add(field.did, false);
                }
                add(adt, true);
            }
            // The facts have the variant, not its constructor.
            DefKind::Ctor(CtorOf::Variant, _) => add(tcx.parent(def_id), reads),
            _ => {
                // A method call or a type-relative path finds a trait item
                // only if the trait is in scope, so the trait must be visible
                // in the module.
                if let Some(trait_id) = tcx.trait_of_item(def_id) {
                    add(trait_id, true);
                }
                add(def_id, reads);
            }
        }
    }
}

/// The struct of this crate that gets a method from the `impl` block. A method
/// is a function of the block, with or without `self`. A trait `impl` block
/// that a derive wrote gives no methods: the author of the struct did not
/// write its functions.
fn struct_with_methods(tcx: TyCtxt<'_>, impl_id: LocalDefId) -> Option<LocalDefId> {
    let ty::Adt(adt, _) = tcx.type_of(impl_id).instantiate_identity().kind() else {
        return None;
    };
    if !adt.is_struct() {
        return None;
    }
    let derived = tcx.impl_trait_ref(impl_id).is_some()
        && (tcx.is_automatically_derived(impl_id.to_def_id())
            || tcx.def_span(impl_id).in_derive_expansion());
    let has_function = tcx
        .associated_items(impl_id)
        .in_definition_order()
        .any(|item| matches!(item.kind, ty::AssocKind::Fn { .. }));
    if derived || !has_function {
        return None;
    }
    adt.did().as_local()
}

/// Returns true if the path at `hir_id` is in a pattern. The types in the
/// path are in the pattern too.
fn in_pattern(tcx: TyCtxt<'_>, hir_id: HirId) -> bool {
    let parents = tcx.hir_parent_iter(hir_id).map(|(_, node)| node);
    for node in std::iter::once(tcx.hir_node(hir_id)).chain(parents) {
        match node {
            hir::Node::Pat(_) | hir::Node::PatField(_) | hir::Node::PatExpr(_) => return true,
            // The parts of a path or of a type.
            hir::Node::Ty(_)
            | hir::Node::PathSegment(_)
            | hir::Node::ConstArg(_)
            | hir::Node::AssocItemConstraint(_)
            | hir::Node::TraitRef(_)
            | hir::Node::OpaqueTy(_)
            | hir::Node::GenericParam(_)
            | hir::Node::Lifetime(_) => {}
            _ => return false,
        }
    }
    false
}

/// Returns true if an arm of a `match` around `hir_id` needs the variant
/// `def_id` to match. The code of the arm runs only if other code makes the
/// variant, so `rustc` does not count a use there.
fn in_arm_of(tcx: TyCtxt<'_>, def_id: DefId, hir_id: HirId) -> bool {
    for (_, node) in tcx.hir_parent_iter(hir_id) {
        match node {
            hir::Node::Arm(arm) if arm.pat.necessary_variants().contains(&def_id) => {
                return true;
            }
            hir::Node::Item(_)
            | hir::Node::TraitItem(_)
            | hir::Node::ImplItem(_)
            | hir::Node::ForeignItem(_) => return false,
            _ => {}
        }
    }
    false
}

/// Returns false if the `dead_code` lint of `rustc` does not count a use of
/// `def_id` in the item that contains `hir_id`. These are rules of
/// `compiler/rustc_passes/src/dead.rs`. After a toolchain update, compare the
/// two.
///
/// - The lint visits an `impl` block and most of its items only if other code
///   uses the self type, so their uses of the self type do not count. The
///   exceptions are the items of a trait `impl` block that the lint always
///   visits: a method without `self` of a `pub` trait, and an item that is not
///   a method.
/// - The header of an `impl` block does not use its trait.
/// - The lint ignores the methods that `#[derive(Debug)]` and
///   `#[derive(Clone)]` make, because these traits have
///   `rustc_trivial_field_reads`. The methods of these traits take `self`, so
///   the exception of `rustc` for a method without `self` does not apply.
fn counts_in_owner(tcx: TyCtxt<'_>, def_id: DefId, hir_id: HirId) -> bool {
    let owner = hir_id.owner.def_id;
    let (impl_id, item) = match tcx.def_kind(owner) {
        DefKind::Impl { .. } => (owner, None),
        DefKind::AssocFn | DefKind::AssocConst | DefKind::AssocTy => {
            let parent = tcx.local_parent(owner);
            if !matches!(tcx.def_kind(parent), DefKind::Impl { .. }) {
                return true;
            }
            (parent, Some(owner))
        }
        _ => return true,
    };
    let trait_id = tcx.trait_id_of_impl(impl_id.to_def_id());
    if item.is_none() && trait_id == Some(def_id) {
        return false;
    }
    let self_ty = tcx.type_of(impl_id).instantiate_identity();
    let is_self_ty = matches!(self_ty.kind(), ty::Adt(adt, _) if adt.did() == def_id);
    let is_method = item.is_some_and(|item| tcx.def_kind(item) == DefKind::AssocFn);
    let always_visited = trait_id.is_some()
        && item.is_some_and(|item| {
            !is_method || tcx.visibility(item).is_public() && !tcx.associated_item(item).is_method()
        });
    if is_self_ty && !always_visited {
        return false;
    }
    let ignored_derive = is_method
        && tcx.is_automatically_derived(impl_id.to_def_id())
        && trait_id.is_some_and(|id| tcx.has_attr(id, sym::rustc_trivial_field_reads));
    !ignored_derive
}

/// Returns true if the field access only writes the field: it is the left
/// side of `=`, or the base of such a field access. As in the `dead_code` lint
/// of `rustc`, a field access through a dereference is a read.
fn is_written(cx: &LateContext<'_>, expr: &hir::Expr<'_>) -> bool {
    let adjustments = cx.typeck_results().expr_adjustments(expr);
    if adjustments
        .iter()
        .any(|adjustment| matches!(adjustment.kind, Adjust::Deref(_)))
    {
        return false;
    }
    match cx.tcx.parent_hir_node(expr.hir_id) {
        hir::Node::Expr(parent) => match parent.kind {
            hir::ExprKind::Assign(lhs, ..) => lhs.hir_id == expr.hir_id,
            hir::ExprKind::Field(base, _) => base.hir_id == expr.hir_id && is_written(cx, parent),
            _ => false,
        },
        _ => false,
    }
}

/// Turns the records of a `Collector` into facts.
struct Writer<'tcx, 'a> {
    tcx: TyCtxt<'tcx>,
    root: &'a Path,
    /// The current directory of the compiler: relative paths in spans start
    /// there.
    cwd: PathBuf,
    keys: FxHashMap<DefId, Option<Key>>,
    /// Whether the sources of a crate are in the workspace.
    in_workspace: FxHashMap<CrateNum, bool>,
}

impl<'tcx, 'a> Writer<'tcx, 'a> {
    fn new(tcx: TyCtxt<'tcx>, root: &'a Path) -> Self {
        let cwd = std::env::current_dir().expect("the current directory");
        let (keys, in_workspace) = Default::default();
        Writer {
            tcx,
            root,
            cwd,
            keys,
            in_workspace,
        }
    }

    fn facts(&mut self, collector: &Collector) -> Facts {
        let tcx = self.tcx;
        let mut facts = Facts::default();
        for &module in &collector.modules {
            let Some(key) = self.key(module.to_def_id()) else {
                continue;
            };
            let parent = (module != CRATE_DEF_ID)
                .then(|| self.key(tcx.parent_module_from_def_id(module).to_def_id()))
                .flatten();
            let name = if module == CRATE_DEF_ID {
                "crate".to_string()
            } else {
                tcx.item_name(module.to_def_id()).to_string()
            };
            facts.modules.insert(key, Module { parent, name });
        }

        // Other crates can use a library, and expand its exported macros.
        // Rustdoc tests the doc comments of a library.
        let library = tcx.crate_types().iter().any(|crate_type| {
            matches!(
                crate_type,
                CrateType::Rlib | CrateType::Dylib | CrateType::ProcMacro
            )
        });
        let scan = crate::scan::scan(tcx, library);
        let effective = tcx.effective_visibilities(());
        let in_test_build = tcx.sess.is_test_crate();
        for &(def_id, vis_span) in &collector.items {
            let did = def_id.to_def_id();
            let Some(key) = self.key(did) else { continue };
            let container = container(tcx, def_id);
            if let Some(reach) = effective.effective_vis(def_id) {
                let at_least = self.vis(reach.at_level(Level::Reachable).to_def_id());
                // The predicates of a trait have `Self: Trait`, which gives
                // no bound.
                for used in interface(tcx, def_id) {
                    if !used.is_local() || used == did || Some(used) == container {
                        continue;
                    }
                    let (Some(item), Some(at_least)) = (self.key(used), at_least.clone()) else {
                        continue;
                    };
                    facts.bounds.insert(Bound {
                        item,
                        at_least,
                        from: Some(key.clone()),
                    });
                }
            }
            // The struct rule also checks the private fields of a struct.
            let is_struct_field = tcx.def_kind(def_id) == DefKind::Field
                && container.is_some_and(|container| tcx.def_kind(container) == DefKind::Struct);
            // Rust requires `pub` on a proc macro function.
            if vis_span.is_empty() && !is_struct_field
                || vis_span.from_expansion()
                || is_proc_macro(tcx, def_id)
            {
                continue;
            }
            let (Some(home), Some(vis)) = (
                self.key(tcx.parent_module_from_def_id(def_id).to_def_id()),
                self.vis(tcx.visibility(did)),
            ) else {
                continue;
            };
            let Some((file, lo, hi)) = self.place(vis_span) else {
                continue;
            };
            let head = tcx.def_span(did);
            let marker = scan.markers.get(&vis_span.lo()).map(|&span| {
                let (_, lo, hi) = self.place(span).expect("a marker is in the same file");
                Marker {
                    bytes: (lo, hi),
                    lines: lines(tcx, span),
                }
            });
            let desc = format!("{} `{}`", tcx.def_descr(did), tcx.def_path_str(did));
            let mut names: Vec<String> = tcx
                .opt_item_name(did)
                .iter()
                .map(|name| name.to_string())
                .collect();
            if tcx.def_kind(did) == DefKind::Trait {
                // The type of `impl Trait` in the return type of a method has
                // no name.
                let items = tcx.associated_items(did).in_definition_order();
                names.extend(
                    items
                        .filter_map(|item| item.opt_name())
                        .map(|name| name.to_string()),
                );
            }
            let head_lines = lines(tcx, head);
            let container = container.and_then(|container| self.key(container));
            let reachable = effective
                .effective_vis(def_id)
                .is_some_and(|vis| vis.is_public_at_level(Level::Reachable));
            let in_normal_build = !in_test_build;
            let always_used = is_always_used(tcx, def_id);
            let item = Item {
                desc,
                names,
                home,
                vis,
                file,
                vis_bytes: (lo, hi),
                head_lines,
                marker,
                container,
                reachable,
                in_normal_build,
                always_used,
                inherited: false,
            };
            facts.items.insert(key, item);
        }

        // The signature of the container has the types of its members, so
        // the members give no bounds.
        for &def_id in &collector.members {
            let did = def_id.to_def_id();
            let head = tcx.def_span(did);
            if head.from_expansion() {
                continue;
            }
            let (Some(key), Some(home), Some(vis)) = (
                self.key(did),
                self.key(tcx.parent_module_from_def_id(def_id).to_def_id()),
                self.vis(tcx.visibility(did)),
            ) else {
                continue;
            };
            let Some((file, lo, _)) = self.place(head) else {
                continue;
            };
            let container = container(tcx, def_id).and_then(|container| self.key(container));
            let reachable = effective
                .effective_vis(def_id)
                .is_some_and(|vis| vis.is_public_at_level(Level::Reachable));
            let item = Item {
                desc: format!("{} `{}`", tcx.def_descr(did), tcx.def_path_str(did)),
                // If only code that the builds do not compile uses a member,
                // the member has no use, so it keeps the reach of its
                // container. Thus the member needs no names.
                names: Vec::new(),
                home,
                vis,
                file,
                vis_bytes: (lo, lo),
                head_lines: lines(tcx, head),
                marker: None,
                container,
                reachable,
                in_normal_build: !in_test_build,
                always_used: is_always_used(tcx, def_id),
                inherited: true,
            };
            facts.items.insert(key, item);
        }

        for &def_id in &collector.structs {
            let did = def_id.to_def_id();
            let head = tcx.def_span(did);
            let fields = &tcx.adt_def(did).non_enum_variant().fields;
            if head.from_expansion() || fields.is_empty() {
                continue;
            }
            let (Some(key), Some(vis)) = (self.key(did), self.vis(tcx.visibility(did))) else {
                continue;
            };
            // A field with the visibility of the struct has the reach of the
            // struct. `rustc` warns if a type of the field has less visibility
            // than this reach: the `private_interfaces` lint.
            let reach = effective
                .effective_vis(def_id)
                .map_or(tcx.visibility(did), |vis| {
                    vis.at_level(Level::Reachable).to_def_id()
                });
            let is_hidden =
                |used: DefId| used.is_local() && !tcx.visibility(used).is_at_least(reach, tcx);
            let mut strukt = Struct {
                vis,
                head_lines: lines(tcx, head),
                has_methods: collector.with_methods.contains(&def_id),
                fields: Default::default(),
                hidden_types: Default::default(),
            };
            for field in fields {
                let Some(field_key) = self.key(field.did) else {
                    continue;
                };
                let types = interface(tcx, field.did.expect_local());
                if types.into_iter().any(is_hidden) {
                    strukt.hidden_types.insert(field_key.clone());
                }
                strukt.fields.insert(field_key);
            }
            facts.structs.insert(key, strukt);
        }

        for &impl_id in &collector.trait_impls {
            self.impl_bounds(impl_id, &mut facts);
        }

        for &(item, reexport) in &collector.reexports {
            let (Some(key), Some(at_least)) = (self.key(item), self.vis(tcx.visibility(reexport)))
            else {
                continue;
            };
            facts.bounds.insert(Bound {
                item: key,
                at_least,
                from: None,
            });
        }

        for &(def_id, module, access) in &collector.uses {
            if let (Some(item), Some(module)) = (self.key(def_id), self.key(module.to_def_id())) {
                facts.uses.insert(Use {
                    item,
                    module,
                    reads: access.reads,
                    counts: access.counts,
                    in_test_build,
                });
            }
        }

        if let Some(root) = self.key(CRATE_DEF_ID.to_def_id()) {
            let krate = Crate {
                dir: self.package_dir().unwrap_or_default(),
                library,
                unseen: scan.unseen,
                external: scan.external,
            };
            facts.crates.insert(root, krate);
        }
        for file in tcx.sess.source_map().files().iter() {
            if file.cnum == LOCAL_CRATE {
                facts.files.extend(self.relative(&file.name));
            }
        }
        facts
    }

    /// The directory of the package of the crate, relative to the workspace
    /// root.
    fn package_dir(&self) -> Option<String> {
        let dir = PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR")?);
        Some(dir.strip_prefix(self.root).ok()?.to_str()?.to_string())
    }

    /// Adds the bounds that a trait `impl` block gives. The value of an
    /// associated type must be as visible as the `impl` block, or `rustc` gives
    /// error E0446. The `impl` block is as visible as the least visible
    /// definition of this crate in its header.
    fn impl_bounds(&mut self, impl_id: LocalDefId, facts: &mut Facts) {
        let tcx = self.tcx;
        let Some(trait_ref) = tcx.impl_trait_ref(impl_id) else {
            return;
        };
        let trait_ref = trait_ref.instantiate_identity();
        let mut header = vec![trait_ref.def_id];
        for arg in trait_ref.args {
            if let Some(ty) = arg.as_type() {
                walk_ty(tcx, ty, &mut header, 0);
            }
        }
        let mut impl_vis = ty::Visibility::Public;
        for def_id in header.into_iter().filter(|def_id| def_id.is_local()) {
            let vis = tcx.visibility(def_id);
            if impl_vis.is_at_least(vis, tcx) {
                impl_vis = vis;
            }
        }
        let Some(at_least) = self.vis(impl_vis) else {
            return;
        };
        // A lower visibility of the self type makes the bound lower.
        let from = match trait_ref.self_ty().kind() {
            ty::Adt(adt, _) => self.key(adt.did()),
            _ => None,
        };
        for item in tcx.associated_items(impl_id).in_definition_order() {
            if !matches!(item.kind, ty::AssocKind::Type { .. }) {
                continue;
            }
            let mut used = Vec::new();
            walk_ty(
                tcx,
                tcx.type_of(item.def_id).instantiate_identity(),
                &mut used,
                0,
            );
            for def_id in used.into_iter().filter(|def_id| def_id.is_local()) {
                if let Some(key) = self.key(def_id) {
                    facts.bounds.insert(Bound {
                        item: key,
                        at_least: at_least.clone(),
                        from: from.clone(),
                    });
                }
            }
        }
    }

    fn vis(&mut self, vis: ty::Visibility<DefId>) -> Option<Vis> {
        match vis {
            ty::Visibility::Public => Some(Vis::Public),
            ty::Visibility::Restricted(module) => self.key(module).map(Vis::In),
        }
    }

    /// The key of a definition in the workspace, or `None` for a definition
    /// outside the workspace.
    fn key(&mut self, def_id: DefId) -> Option<Key> {
        if let Some(key) = self.keys.get(&def_id) {
            return key.clone();
        }
        let key = if !self.crate_in_workspace(def_id.krate) {
            None
        } else if def_id.index == CRATE_DEF_INDEX {
            let span = self.tcx.def_span(def_id);
            self.place(span).map(|(file, _, _)| format!("{file}:crate"))
        } else {
            // A module and its first item can start at the same place, but
            // their names cannot. A tuple field has no name.
            let span = self
                .tcx
                .def_ident_span(def_id)
                .unwrap_or_else(|| self.tcx.def_span(def_id));
            self.place(span).map(|(file, lo, _)| format!("{file}:{lo}"))
        };
        self.keys.insert(def_id, key.clone());
        key
    }

    fn crate_in_workspace(&mut self, krate: CrateNum) -> bool {
        if let Some(&known) = self.in_workspace.get(&krate) {
            return known;
        }
        let root = DefId {
            krate,
            index: CRATE_DEF_INDEX,
        };
        let known = self.place(self.tcx.def_span(root)).is_some();
        self.in_workspace.insert(krate, known);
        known
    }

    /// The file of a span, relative to the workspace root, and its byte range
    /// in the file. `None` for a file outside the workspace.
    fn place(&self, span: Span) -> Option<(String, usize, usize)> {
        let source_map = self.tcx.sess.source_map();
        let lo = source_map.lookup_byte_offset(span.lo());
        let hi = source_map.lookup_byte_offset(span.hi());
        if !lo.sf.start_pos.eq(&hi.sf.start_pos) {
            return None;
        }
        let file = self.relative(&lo.sf.name)?;
        Some((file, lo.pos.0 as usize, hi.pos.0 as usize))
    }

    /// The path of a source file, relative to the workspace root. `None` for a
    /// file outside the workspace.
    fn relative(&self, name: &FileName) -> Option<String> {
        let FileName::Real(name) = name else {
            return None;
        };
        let path = self.cwd.join(name.local_path()?);
        let file = path.strip_prefix(self.root).ok()?;
        if file.starts_with("target") {
            return None;
        }
        Some(file.to_str()?.to_string())
    }
}

fn is_proc_macro(tcx: TyCtxt<'_>, def_id: LocalDefId) -> bool {
    [
        sym::proc_macro,
        sym::proc_macro_attribute,
        sym::proc_macro_derive,
    ]
    .into_iter()
    .any(|attr| tcx.has_attr(def_id, attr))
}

/// Returns true if `rustc` counts the item as used even if no code uses it.
/// These are the rules of `has_allow_dead_code_or_lang_attr` in
/// `compiler/rustc_passes/src/dead.rs`. After a toolchain update, compare the
/// two.
fn is_always_used(tcx: TyCtxt<'_>, def_id: LocalDefId) -> bool {
    let hir_id = tcx.local_def_id_to_hir_id(def_id);
    let level = tcx.lint_level_at_node(DEAD_CODE, hir_id).level;
    if matches!(level, LintLevel::Allow | LintLevel::Expect) {
        return true;
    }
    if tcx.def_kind(def_id).has_codegen_attrs() {
        let attrs = tcx.codegen_fn_attrs(def_id);
        if attrs.contains_extern_indicator()
            || attrs
                .flags
                .intersects(CodegenFnAttrFlags::USED | CodegenFnAttrFlags::USED_LINKER)
        {
            return true;
        }
    }
    tcx.has_attr(def_id, sym::lang) || tcx.has_attr(def_id, sym::panic_handler)
}

/// The first and the last line of a span, from 1.
fn lines(tcx: TyCtxt<'_>, span: Span) -> (usize, usize) {
    let source_map = tcx.sess.source_map();
    let first = source_map.lookup_char_pos(span.lo()).line;
    let last = source_map.lookup_char_pos(span.hi()).line;
    (first, last)
}

/// The struct, union or enum of a field, the enum of a variant, the trait of a
/// trait item, or the self type of an associated item of an `impl` block. The
/// visibility of the container limits the visibility of the item, so its
/// signature gives no bound to the container.
fn container(tcx: TyCtxt<'_>, def_id: LocalDefId) -> Option<DefId> {
    match tcx.def_kind(def_id) {
        DefKind::Field => {
            let parent = tcx.parent(def_id.to_def_id());
            match tcx.def_kind(parent) {
                DefKind::Variant => Some(tcx.parent(parent)),
                _ => Some(parent),
            }
        }
        DefKind::Variant => Some(tcx.parent(def_id.to_def_id())),
        DefKind::AssocFn | DefKind::AssocConst | DefKind::AssocTy => {
            let parent = tcx.parent(def_id.to_def_id());
            if tcx.def_kind(parent) == DefKind::Trait {
                return Some(parent);
            }
            match tcx.type_of(parent).instantiate_identity().kind() {
                ty::Adt(adt, _) => Some(adt.did()),
                _ => None,
            }
        }
        _ => None,
    }
}

/// The definitions that the signature of an item uses: the types, traits and
/// bounds that `rustc` checks for the `private_interfaces` and
/// `private_bounds` lints.
fn interface(tcx: TyCtxt<'_>, def_id: LocalDefId) -> Vec<DefId> {
    let mut out = Vec::new();
    let did = def_id.to_def_id();
    match tcx.def_kind(def_id) {
        DefKind::Fn | DefKind::AssocFn => {
            let sig = tcx.fn_sig(did).instantiate_identity().skip_binder();
            for ty in sig.inputs_and_output {
                walk_ty(tcx, ty, &mut out, 0);
            }
            predicates(tcx, did, &mut out);
        }
        DefKind::Const
        | DefKind::Static { .. }
        | DefKind::AssocConst
        | DefKind::Field
        | DefKind::TyAlias => {
            walk_ty(tcx, tcx.type_of(did).instantiate_identity(), &mut out, 0);
        }
        DefKind::Struct | DefKind::Union => predicates(tcx, did, &mut out),
        DefKind::Enum => {
            predicates(tcx, did, &mut out);
            for field in tcx.adt_def(did).all_fields() {
                walk_ty(
                    tcx,
                    tcx.type_of(field.did).instantiate_identity(),
                    &mut out,
                    0,
                );
            }
        }
        DefKind::Trait => {
            predicates(tcx, did, &mut out);
            for item in tcx.associated_items(did).in_definition_order() {
                match tcx.def_kind(item.def_id) {
                    DefKind::AssocFn => {
                        let sig = tcx.fn_sig(item.def_id).instantiate_identity().skip_binder();
                        for ty in sig.inputs_and_output {
                            walk_ty(tcx, ty, &mut out, 0);
                        }
                        predicates(tcx, item.def_id, &mut out);
                    }
                    DefKind::AssocConst => {
                        walk_ty(
                            tcx,
                            tcx.type_of(item.def_id).instantiate_identity(),
                            &mut out,
                            0,
                        );
                    }
                    DefKind::AssocTy => {
                        for &(clause, _) in tcx.explicit_item_bounds(item.def_id).skip_binder() {
                            clause_defs(tcx, clause, &mut out, 0);
                        }
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
    out
}

fn predicates(tcx: TyCtxt<'_>, def_id: DefId, out: &mut Vec<DefId>) {
    for &(clause, _) in tcx.predicates_of(def_id).predicates {
        clause_defs(tcx, clause, out, 0);
    }
}

/// Deeper nesting of `impl Trait` types than this is not followed.
const MAX_DEPTH: usize = 8;

fn clause_defs<'tcx>(
    tcx: TyCtxt<'tcx>,
    clause: ty::Clause<'tcx>,
    out: &mut Vec<DefId>,
    depth: usize,
) {
    match clause.kind().skip_binder() {
        ty::ClauseKind::Trait(pred) => {
            out.push(pred.def_id());
            for arg in pred.trait_ref.args {
                if let Some(ty) = arg.as_type() {
                    walk_ty(tcx, ty, out, depth);
                }
            }
        }
        ty::ClauseKind::Projection(pred) => {
            out.push(tcx.parent(pred.projection_term.def_id));
            for arg in pred.projection_term.args {
                if let Some(ty) = arg.as_type() {
                    walk_ty(tcx, ty, out, depth);
                }
            }
            if let Some(ty) = pred.term.as_type() {
                walk_ty(tcx, ty, out, depth);
            }
        }
        _ => {}
    }
}

fn walk_ty<'tcx>(tcx: TyCtxt<'tcx>, ty: Ty<'tcx>, out: &mut Vec<DefId>, depth: usize) {
    for arg in ty.walk() {
        let Some(ty) = arg.as_type() else { continue };
        match *ty.kind() {
            ty::Adt(adt, _) => out.push(adt.did()),
            ty::Foreign(def_id) => out.push(def_id),
            ty::Dynamic(preds, ..) => {
                for pred in preds {
                    match pred.skip_binder() {
                        ty::ExistentialPredicate::Trait(trait_ref) => out.push(trait_ref.def_id),
                        ty::ExistentialPredicate::Projection(proj) => {
                            out.push(tcx.parent(proj.def_id))
                        }
                        ty::ExistentialPredicate::AutoTrait(def_id) => out.push(def_id),
                    }
                }
            }
            ty::Alias(ty::Projection, alias) => out.push(tcx.parent(alias.def_id)),
            ty::Alias(ty::Opaque, alias) if depth < MAX_DEPTH => {
                for &(clause, _) in tcx.explicit_item_bounds(alias.def_id).skip_binder() {
                    clause_defs(tcx, clause, out, depth + 1);
                }
            }
            _ => {}
        }
    }
}
