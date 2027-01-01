//! Decoding a PostgreSQL parse tree on the stack of a server worker.

// A single function for 271 variants reserves space for the temporary
// values of all its arms in debug builds. Give each arm its own frame.
macro_rules! define_node {
    ($(#[prost(message, tag = $tag:literal)] $variant:ident($ty:ty $(,)?),)*) => {
        use ::prost::encoding::{message, DecodeContext, WireType};
        use ::prost::bytes::{Buf, BufMut};
        use ::prost::DecodeError;

        #[derive(Debug, PartialEq, serde::Serialize)]
        pub enum Node {
            $($variant($ty),)*
        }

        impl Clone for Node {
            fn clone(&self) -> Self {
                #[inline(never)]
                fn clone_variant<T: Clone>(value: &T, variant: fn(T) -> Node) -> Node {
                    variant(value.clone())
                }
                match self {
                    $(Self::$variant(value) => clone_variant(value, Self::$variant),)*
                }
            }
        }

        impl Node {
            pub fn encode(&self, buf: &mut impl BufMut) {
                match self {
                    $(Self::$variant(value) => message::encode(const { tag($tag) }, value, buf),)*
                }
            }

            pub fn encoded_len(&self) -> usize {
                match self {
                    $(Self::$variant(value) => message::encoded_len(const { tag($tag) }, value),)*
                }
            }

            #[allow(non_upper_case_globals)]
            pub fn merge(
                field: &mut Option<Self>,
                number: u32,
                wire: WireType,
                buf: &mut impl Buf,
                ctx: DecodeContext,
            ) -> Result<(), DecodeError> {
                // One scalar subquery contains three Nodes and six nested
                // messages. Renew Prost's budget only where we can check the
                // stack. Otherwise keep its recursion limit of 100 messages.
                // In release, cloning a policy can use about 2 KiB more
                // per Node than decoding it. Leave room for that pass.
                let guard = turso_ast::stack::Guard::reserve(2 * 1024).map_err(DecodeError::new)?;
                let ctx = if guard.measured() {
                    DecodeContext::default()
                } else {
                    ctx
                };
                $(
                    const $variant: u32 = tag($tag);
                )*
                match number {
                    $($variant => {
                        #[inline(never)]
                        fn merge(
                            field: &mut Option<Node>,
                            wire: WireType,
                            buf: &mut impl Buf,
                            ctx: DecodeContext,
                        ) -> Result<(), DecodeError> {
                            if let Some(Node::$variant(value)) = field {
                                return message::merge(wire, value, buf, ctx);
                            }
                            let mut value = <$ty>::default();
                            message::merge(wire, &mut value, buf, ctx)?;
                            *field = Some(Node::$variant(value));
                            Ok(())
                        }
                        merge(field, wire, buf, ctx)
                    },)*
                    _ => unreachable!("unknown Node tag {number}"),
                }
            }
        }

        const fn tag(number: &str) -> u32 {
            match u32::from_str_radix(number, 10) {
                Ok(n) => n,
                Err(_) => panic!("invalid Protobuf tag"),
            }
        }
    }
}

pub(crate) use define_node;

#[cfg(test)]
mod tests {
    use crate::pg_query::{protobuf, Node, NodeEnum};
    use prost::Message;

    #[test]
    fn merging_the_same_variant_keeps_previous_fields() {
        // Node.range_var.relname = "t", then Node.range_var.schemaname = "s".
        let mut node = Node::decode(&[0x12, 3, 0x1a, 1, b't'][..]).unwrap();
        node.merge(&[0x12, 3, 0x12, 1, b's'][..]).unwrap();
        let expected = Node {
            node: Some(NodeEnum::RangeVar(protobuf::RangeVar {
                schemaname: "s".into(),
                relname: "t".into(),
                ..Default::default()
            })),
        };
        assert_eq!(node, expected);
        let bytes = node.encode_to_vec();
        assert_eq!(bytes, [0x12, 6, 0x12, 1, b's', 0x1a, 1, b't']);
        assert_eq!(node.encoded_len(), bytes.len());
    }

    #[test]
    fn only_a_valid_new_variant_replaces_the_old_one() {
        let mut node = Node::decode(&[0x12, 3, 0x1a, 1, b't'][..]).unwrap();
        let saved = node.clone();
        // Field 1000 is unknown. The Alias that follows has no string length.
        node.merge(&[0xc2, 0x3e, 0][..]).unwrap();
        assert_eq!(node, saved);
        assert!(node.merge(&[0x0a, 1, 0x0a][..]).is_err());
        assert_eq!(node, saved);
        node.merge(&[0x0a, 3, 0x0a, 1, b'x'][..]).unwrap();
        assert!(matches!(node.node, Some(NodeEnum::Alias(a)) if a.aliasname == "x"));
    }
}
