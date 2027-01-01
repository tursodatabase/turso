//! Stack-aware decoding of the direct links in a compound SELECT.

use crate::pg_query::protobuf::SelectStmt;
use prost::bytes::{Buf, BufMut};
use prost::encoding::{DecodeContext, WireType};
use prost::{DecodeError, Message};
use std::ops::{Deref, DerefMut};

/// A SELECT in the `larg` or `rarg` chain of another SELECT.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
#[serde(transparent)]
#[turso_macros::keep_visibility("generated PostgreSQL protobuf fields expose this type")]
pub struct SelectStmtLink(SelectStmt);

impl Deref for SelectStmtLink {
    type Target = SelectStmt;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for SelectStmtLink {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Message for SelectStmtLink {
    fn encode_raw(&self, buf: &mut impl BufMut) {
        self.0.encode_raw(buf);
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        // A chain of SelectStmt.larg messages has no Node at which the
        // decoder can renew Prost's count budget. Check the actual stack at
        // each link. The later translation flattens this chain, so it does
        // not need extra reserve for each link.
        if tag == 19 || tag == 20 {
            let guard = turso_ast::stack::Guard::enter().map_err(DecodeError::new)?;
            let ctx = if guard.measured() {
                DecodeContext::default()
            } else {
                ctx
            };
            self.0.merge_field(tag, wire_type, buf, ctx)
        } else {
            self.0.merge_field(tag, wire_type, buf, ctx)
        }
    }

    fn encoded_len(&self) -> usize {
        self.0.encoded_len()
    }

    fn clear(&mut self) {
        self.0.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compound_link_keeps_the_select_stmt_wire_format() {
        let nested = SelectStmt {
            all: true,
            ..Default::default()
        };
        let select = SelectStmt {
            larg: Some(Box::new(SelectStmtLink(nested))),
            ..Default::default()
        };
        let bytes = select.encode_to_vec();
        assert_eq!(SelectStmt::decode(bytes.as_slice()).unwrap(), select);

        let mut merged = SelectStmt::default();
        merged.merge(bytes.as_slice()).unwrap();
        assert_eq!(merged, select);
    }
}
