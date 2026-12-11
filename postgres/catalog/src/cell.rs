use crate::RowSink;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Cell {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
}

impl Cell {
    pub(crate) fn text(text: &str) -> Self {
        Cell::Text(text.to_string())
    }

    pub(crate) fn as_int(&self) -> Option<i64> {
        match self {
            Cell::Integer(integer) => Some(*integer),
            _ => None,
        }
    }
}

impl RowSink for Vec<Cell> {
    fn null(&mut self) {
        self.push(Cell::Null);
    }

    fn integer(&mut self, value: i64) {
        self.push(Cell::Integer(value));
    }

    fn real(&mut self, value: f64) {
        self.push(Cell::Real(value));
    }

    fn text(&mut self, value: &'static str) {
        self.push(Cell::text(value));
    }

    fn text_owned(&mut self, value: String) {
        self.push(Cell::Text(value));
    }
}
