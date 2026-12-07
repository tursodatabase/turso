use turso_ast as ast;

/// The type of join between two tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    LeftOuter,
    RightOuter,
    FullOuter,
    /// Semi-join: keep outer row if inner match found (EXISTS).
    Semi,
    /// Anti-join: keep outer row if NO inner match found (NOT EXISTS).
    Anti,
}

impl JoinType {
    /// Convert parser join flags into the join type used after name binding.
    ///
    /// The parser keeps SQLite's accepted spellings as flags. For example,
    /// `LEFT RIGHT JOIN` means FULL JOIN.
    pub fn from_join_operator(operator: &ast::JoinOperator) -> Self {
        let ast::JoinOperator::TypedJoin(Some(join_type)) = operator else {
            return Self::Inner;
        };
        let has_left = join_type.contains(ast::JoinType::LEFT);
        let has_right = join_type.contains(ast::JoinType::RIGHT);
        if has_left && has_right {
            Self::FullOuter
        } else if has_right {
            Self::RightOuter
        } else if has_left {
            Self::LeftOuter
        } else {
            Self::Inner
        }
    }

    /// Return true when this join keeps unmatched rows from its right side.
    pub fn keeps_right_rows(self) -> bool {
        matches!(self, Self::RightOuter | Self::FullOuter)
    }
}

/// Join information for a table reference.
#[derive(Debug, Clone)]
pub struct JoinInfo {
    /// The type of join.
    pub join_type: JoinType,
    /// The USING clause for the join, if any. NATURAL JOIN is transformed into USING (col1, col2, ...).
    pub using: Vec<ast::Name>,
    /// When true, the optimizer must not reorder this table relative to its
    /// neighbors. Set for CROSS JOIN to match SQLite semantics.
    pub no_reorder: bool,
    pub lateral: bool,
}

impl JoinInfo {
    pub fn merges_column(&self, column_name: &str) -> bool {
        self.using
            .iter()
            .any(|name| name.as_str().eq_ignore_ascii_case(column_name))
    }

    /// Whether this is an OUTER JOIN (LEFT, RIGHT or FULL).
    pub fn is_outer(&self) -> bool {
        matches!(
            self.join_type,
            JoinType::LeftOuter | JoinType::RightOuter | JoinType::FullOuter
        )
    }

    /// Whether this join keeps unmatched rows from the left side.
    pub fn keeps_left_rows(&self) -> bool {
        matches!(self.join_type, JoinType::LeftOuter | JoinType::FullOuter)
    }

    /// Whether this join keeps unmatched rows from the right side.
    pub fn keeps_right_rows(&self) -> bool {
        self.join_type.keeps_right_rows()
    }

    /// Whether this is a FULL OUTER JOIN.
    pub fn is_full_outer(&self) -> bool {
        self.join_type == JoinType::FullOuter
    }

    /// Whether this is a semi-join (EXISTS).
    pub fn is_semi(&self) -> bool {
        self.join_type == JoinType::Semi
    }

    /// Whether this is an anti-join (NOT EXISTS).
    pub fn is_anti(&self) -> bool {
        self.join_type == JoinType::Anti
    }

    /// Whether this is a semi-join or anti-join (EXISTS/NOT EXISTS).
    pub fn is_semi_or_anti(&self) -> bool {
        matches!(self.join_type, JoinType::Semi | JoinType::Anti)
    }

    /// Whether the optimizer must preserve this table's position in the join order.
    pub fn is_ordering_constrained(&self) -> bool {
        self.is_outer() || self.is_semi_or_anti() || self.no_reorder || self.lateral
    }
}
