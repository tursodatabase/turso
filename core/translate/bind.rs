//! State shared by the scopes of a statement during name and type resolution.
use crate::schema::ident::IdentRules;
use crate::vdbe::builder::TableRefIdCounter;

/// Binding can reserve identities for nested queries, but cannot emit instructions.
pub(crate) struct BindContext<'a> {
    pub(super) in_trigger: bool,
    pub(super) rules: &'static dyn IdentRules,
    pub(super) table_reference_counter: &'a mut TableRefIdCounter,
    next_cte_id: &'a mut usize,
    views_being_expanded: Vec<(usize, String)>,
}

impl<'a> BindContext<'a> {
    pub(crate) fn new(
        rules: &'static dyn IdentRules,
        table_reference_counter: &'a mut TableRefIdCounter,
        next_cte_id: &'a mut usize,
        in_trigger: bool,
    ) -> Self {
        Self {
            in_trigger,
            rules,
            table_reference_counter,
            next_cte_id,
            views_being_expanded: Vec::new(),
        }
    }

    /// The ID that [Self::alloc_cte_id] gives next.
    pub(super) fn next_cte_id(&self) -> usize {
        *self.next_cte_id
    }

    pub(super) fn alloc_cte_id(&mut self) -> usize {
        let id = *self.next_cte_id;
        *self.next_cte_id += 1;
        id
    }

    /// Expand a view with circular-reference tracking. Restore the stack even
    /// when expansion returns an error.
    pub(super) fn with_view_expansion<T>(
        &mut self,
        database_id: usize,
        name: &str,
        expand: impl FnOnce(&mut Self) -> crate::Result<T>,
    ) -> crate::Result<T> {
        if self
            .views_being_expanded
            .iter()
            .any(|(db, n)| *db == database_id && n == name)
        {
            crate::bail_parse_error!("view {} is circularly defined", name);
        }

        self.views_being_expanded
            .push((database_id, name.to_owned()));

        let result = expand(self);

        self.views_being_expanded.pop();

        result
    }
}
