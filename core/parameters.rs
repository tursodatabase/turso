use crate::alloc::TryReserveError;
use crate::translate::plan::BitSet;
use rustc_hash::FxHashMap as HashMap;
use std::num::NonZero;

#[derive(Clone, Debug)]
pub enum Parameter {
    Indexed(NonZero<usize>),
    Named(String, NonZero<usize>),
}

impl PartialEq for Parameter {
    fn eq(&self, other: &Self) -> bool {
        self.index() == other.index()
    }
}

impl Parameter {
    pub fn index(&self) -> NonZero<usize> {
        match self {
            Parameter::Indexed(index) => *index,
            Parameter::Named(_, index) => *index,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Parameters {
    next_index: NonZero<usize>,
    pub list: Vec<Parameter>,
    /// Every index currently present in `list`. The set keeps `has_index`
    /// O(1) instead of scanning `list`, which otherwise makes preparing a
    /// statement with N parameters O(N^2) (e.g. a large multi-row
    /// `INSERT ... VALUES` with bound parameters). Parameter indices are
    /// small, so the set keeps the indices below 64 inline, with no
    /// allocation.
    present: BitSet,
    /// The names of the named parameters, and the indices of the explicit
    /// `?N` markers. None until the first of them, because most statements
    /// have none, and the two maps take 64 bytes.
    names: Option<Box<ParameterNames>>,
}

/// The names of the parameters of a statement that have a name.
#[derive(Debug, Clone, Default)]
struct ParameterNames {
    /// Named-parameter name -> index, for O(1) name dedup/lookup.
    name_to_index: HashMap<String, NonZero<usize>>,
    /// Index -> name for indices whose slot is a `Named` parameter. Lets us
    /// distinguish `Named` from `Indexed` slots (and recover the name) in O(1).
    index_to_name: HashMap<NonZero<usize>, String>,
    /// The indices written as an explicit `?N` marker. Their "?N" name is
    /// derived from the index on demand.
    numbered: BitSet,
}

impl Default for Parameters {
    fn default() -> Self {
        Self::new()
    }
}

impl Parameters {
    /// Register an `crate::ast::Parameter` in the parameter list. Returns the
    /// `NonZeroUsize` index for use in `Insn::Variable`.
    // Translation registers each parameter of a statement two times, and a
    // multirow INSERT can have thousands of parameters.
    #[inline]
    pub(crate) fn register_parameter(
        &mut self,
        parameter: &crate::ast::Parameter,
    ) -> Result<NonZero<usize>, TryReserveError> {
        let index = usize::try_from(parameter.index.get())
            .expect("u32 parameter index must fit into usize")
            .try_into()
            .expect("parameter index must be non-zero");
        match &parameter.kind {
            crate::ast::ParameterKind::Named(name) => {
                self.push_named_at(name.as_ref(), index)?;
            }
            crate::ast::ParameterKind::Numbered => {
                self.push_numbered(index)?;
            }
            crate::ast::ParameterKind::Anonymous | crate::ast::ParameterKind::Declared(_) => {
                self.push_index(index)?;
            }
            crate::ast::ParameterKind::CallerColumn { .. } => {
                unreachable!(
                    "a statement does not bind a column of its caller: the Param opcode reads it"
                )
            }
        }
        Ok(index)
    }

    pub fn new() -> Self {
        Self {
            next_index: 1.try_into().unwrap(),
            list: vec![],
            present: BitSet::default(),
            names: None,
        }
    }

    pub fn count(&self) -> usize {
        self.next_index.get() - 1
    }

    pub fn has_slot(&self, index: NonZero<usize>) -> bool {
        index < self.next_index
    }

    pub fn has_index(&self, index: NonZero<usize>) -> bool {
        self.present.get(index.get())
    }

    pub fn is_indexed(&self, index: NonZero<usize>) -> bool {
        self.has_index(index) && self.name_at(index).is_none()
    }

    /// The name of the parameter at `index`: the ":name"/"@name"/"$name"
    /// text for named parameters, "?N" for explicit numbered ones, and None
    /// for anonymous `?` slots, matching sqlite3_bind_parameter_name.
    pub fn name(&self, index: NonZero<usize>) -> Option<String> {
        if let Some(name) = self.name_at(index) {
            Some(name.clone())
        } else if self.is_numbered(index) {
            Some(format!("?{index}"))
        } else {
            None
        }
    }

    pub fn index(&self, name: impl AsRef<str>) -> Option<NonZero<usize>> {
        let name = name.as_ref();
        if let Some(index) = self.index_named(name) {
            return Some(index);
        }
        // "?N" resolves to N when that numbered marker exists, as
        // sqlite3_bind_parameter_index does.
        let index: NonZero<usize> = name.strip_prefix('?')?.parse().ok()?;
        self.is_numbered(index).then_some(index)
    }

    pub fn next_index(&self) -> NonZero<usize> {
        self.next_index
    }

    #[cfg(test)]
    fn allocate_new_index(&mut self) -> NonZero<usize> {
        let index = self.next_index;
        self.next_index = self.next_index.checked_add(1).unwrap();
        index
    }

    /// Register an explicit `?N` marker: the same single insert as
    /// push_index, carrying the numbered bit; the "?N" name is derived on
    /// demand by `name`/`index`.
    fn push_numbered(&mut self, index: NonZero<usize>) -> Result<NonZero<usize>, TryReserveError> {
        self.push_positional(index, true)
    }

    fn push_index(&mut self, index: NonZero<usize>) -> Result<NonZero<usize>, TryReserveError> {
        self.push_positional(index, false)
    }

    fn push_positional(
        &mut self,
        index: NonZero<usize>,
        numbered: bool,
    ) -> Result<NonZero<usize>, TryReserveError> {
        if index >= self.next_index {
            self.next_index = index.checked_add(1).unwrap();
        }
        // First spelling wins, as SQLite assigns variable names: a Named
        // slot keeps its name — a later ?N spelling of the same index
        // neither renames it nor makes "?N" resolvable — and a numbered
        // slot keeps "?N" across later bare-? occurrences.
        let numbered = numbered && self.name_at(index).is_none();
        // A statement registers each of its parameters two times. An index
        // that is present only gets its numbered bit.
        if !self.has_index(index) {
            self.present.set(index.get())?;
            self.list.push(Parameter::Indexed(index));
        }
        if numbered {
            self.names
                .get_or_insert_with(Box::default)
                .numbered
                .set(index.get())?;
        }
        tracing::trace!("indexed parameter at {index}");
        Ok(index)
    }

    fn push_named_at(
        &mut self,
        name: impl Into<String>,
        index: NonZero<usize>,
    ) -> Result<NonZero<usize>, TryReserveError> {
        let name = name.into();
        if index >= self.next_index {
            self.next_index = index.checked_add(1).unwrap();
        }

        // A `Named` slot already exists at this index: keep it (matching the
        // first name encountered), as the original list-scan did.
        if let Some(existing_name) = self.name_at(index) {
            if existing_name != &name {
                tracing::trace!(
                    "named parameter alias at {index} as {name}; keeping existing name {existing_name}"
                );
            }
            return Ok(index);
        }

        // An `Indexed` slot occupies this index: replace it with the named one.
        if self.has_index(index) {
            self.list.retain(|parameter| parameter.index() != index);
        }

        tracing::trace!("named parameter at {index} as {name}");
        self.present.set(index.get())?;
        let names = self.names.get_or_insert_with(Box::default);
        names.numbered.clear(index.get());
        names.name_to_index.entry(name.clone()).or_insert(index);
        names.index_to_name.insert(index, name.clone());
        self.list.push(Parameter::Named(name, index));
        Ok(index)
    }

    #[cfg(test)]
    fn push(&mut self, name: impl AsRef<str>) -> Result<NonZero<usize>, TryReserveError> {
        match name.as_ref() {
            name if name.starts_with(['$', ':', '@', '#']) => match self.index_named(name) {
                Some(index) => {
                    tracing::trace!("named parameter at {index} as {name}");
                    Ok(index)
                }
                None => {
                    let index = self.allocate_new_index();
                    self.push_named_at(name, index)
                }
            },
            index => {
                // SAFETY: Guaranteed from parser that the index is bigger than 0.
                let index: NonZero<usize> = index.parse().unwrap();
                self.push_index(index)
            }
        }
    }

    /// The name of the `Named` parameter at `index`.
    fn name_at(&self, index: NonZero<usize>) -> Option<&String> {
        self.names.as_ref()?.index_to_name.get(&index)
    }

    /// Whether the parameter at `index` was written as an explicit `?N`
    /// marker.
    fn is_numbered(&self, index: NonZero<usize>) -> bool {
        self.names
            .as_ref()
            .is_some_and(|names| names.numbered.get(index.get()))
    }

    /// The index of the named parameter `name`.
    fn index_named(&self, name: &str) -> Option<NonZero<usize>> {
        self.names.as_ref()?.name_to_index.get(name).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::Parameters;
    use std::num::NonZero;

    #[test]
    fn count_and_name_are_stable_with_reused_parameters() {
        let mut parameters = Parameters::new();

        parameters.push(":a").unwrap();
        parameters.push(":a").unwrap();
        parameters.push("1").unwrap();
        parameters.push("1").unwrap();
        parameters.push(":b").unwrap();
        parameters.push("2").unwrap();

        assert_eq!(parameters.count(), 2);

        let idx1 = 1usize.try_into().unwrap();
        let idx2 = 2usize.try_into().unwrap();
        let idx3 = 3usize.try_into().unwrap();

        assert!(parameters.has_index(idx1));
        assert!(parameters.has_index(idx2));
        assert!(!parameters.has_index(idx3));
        assert!(!parameters.is_indexed(idx1));
        assert!(!parameters.is_indexed(idx2));

        assert_eq!(parameters.name(idx1).as_deref(), Some(":a"));
        assert_eq!(parameters.name(idx2).as_deref(), Some(":b"));
    }

    #[test]
    fn is_indexed_is_true_only_for_indexed_parameters() {
        let mut parameters = Parameters::new();
        parameters.push("1").unwrap();
        parameters.push(":b").unwrap();

        let idx1 = 1usize.try_into().unwrap();
        let idx2 = 2usize.try_into().unwrap();

        assert!(parameters.is_indexed(idx1));
        assert!(!parameters.is_indexed(idx2));
    }

    #[test]
    fn many_distinct_named_params_lookup_round_trips() {
        // Exercises the O(1) name<->index maps with many distinct names,
        // the case that was previously O(n^2) via a linear list scan.
        let mut parameters = Parameters::new();
        let n = 1000usize;
        for i in 0..n {
            let idx = parameters.push(format!(":p{i}")).unwrap();
            // Distinct names get consecutive indices in encounter order.
            assert_eq!(idx.get(), i + 1);
        }
        assert_eq!(parameters.count(), n);
        for i in 0..n {
            let expected: NonZero<usize> = (i + 1).try_into().unwrap();
            assert_eq!(parameters.index(format!(":p{i}")), Some(expected));
            assert_eq!(
                parameters.name(expected).as_deref(),
                Some(format!(":p{i}").as_str())
            );
            assert!(parameters.has_index(expected));
            assert!(!parameters.is_indexed(expected));
        }
        assert_eq!(parameters.list.len(), n, "no duplicate slots");
    }

    #[test]
    fn reused_named_param_returns_same_index() {
        let mut parameters = Parameters::new();
        let a1 = parameters.push(":a").unwrap();
        let b = parameters.push(":b").unwrap();
        let a2 = parameters.push(":a").unwrap();
        assert_eq!(a1, a2);
        assert_ne!(a1, b);
        assert_eq!(parameters.count(), 2);
        assert_eq!(parameters.list.len(), 2);
    }

    #[test]
    fn push_named_at_replaces_existing_indexed_slot() {
        // push_index then push_named_at at the same index: the slot becomes Named.
        let mut parameters = Parameters::new();
        let idx: NonZero<usize> = 1.try_into().unwrap();
        parameters.push_index(idx).unwrap();
        assert!(parameters.is_indexed(idx));
        parameters.push_named_at(":x", idx).unwrap();
        assert!(parameters.has_index(idx));
        assert!(!parameters.is_indexed(idx));
        assert_eq!(parameters.name(idx).as_deref(), Some(":x"));
        assert_eq!(parameters.index(":x"), Some(idx));
        assert_eq!(
            parameters.list.len(),
            1,
            "indexed slot replaced, not duplicated"
        );
    }

    #[test]
    fn numbered_spelling_does_not_rename_a_named_slot() {
        // SELECT :v, ?1 — one variable; its name stays :v and "?1" does
        // not resolve, as in SQLite (first spelling wins).
        let mut parameters = Parameters::new();
        let idx: NonZero<usize> = 1.try_into().unwrap();
        parameters.push_named_at(":v", idx).unwrap();
        parameters.push_numbered(idx).unwrap();
        assert_eq!(parameters.count(), 1);
        assert_eq!(parameters.name(idx).as_deref(), Some(":v"));
        assert_eq!(parameters.index("?1"), None);
        assert_eq!(parameters.index(":v"), Some(idx));
    }

    #[test]
    fn numbered_slot_keeps_its_name_across_bare_occurrences() {
        let mut parameters = Parameters::new();
        let idx: NonZero<usize> = 1.try_into().unwrap();
        parameters.push_numbered(idx).unwrap();
        parameters.push_index(idx).unwrap();
        assert_eq!(parameters.name(idx).as_deref(), Some("?1"));
        assert_eq!(parameters.index("?1"), Some(idx));
    }

    #[test]
    fn repeated_indexed_param_dedups_to_single_slot() {
        let mut parameters = Parameters::new();
        let idx: NonZero<usize> = 5.try_into().unwrap();
        for _ in 0..100 {
            assert_eq!(parameters.push_index(idx).unwrap(), idx);
        }
        assert_eq!(parameters.list.len(), 1);
        assert_eq!(parameters.count(), 5);
        assert!(parameters.has_index(idx));
    }

    #[test]
    fn count_tracks_highest_index_for_sparse_parameters() {
        let mut parameters = Parameters::new();
        parameters.push("3").unwrap();

        let idx1 = 1usize.try_into().unwrap();
        let idx2 = 2usize.try_into().unwrap();
        let idx3 = 3usize.try_into().unwrap();
        let idx4 = 4usize.try_into().unwrap();

        assert_eq!(parameters.count(), 3);
        assert!(parameters.has_slot(idx1));
        assert!(parameters.has_slot(idx2));
        assert!(parameters.has_slot(idx3));
        assert!(!parameters.has_slot(idx4));

        assert!(!parameters.has_index(idx1));
        assert!(!parameters.has_index(idx2));
        assert!(parameters.has_index(idx3));
    }
}
