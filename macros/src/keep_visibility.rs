//! `#[keep_visibility]` and `#[derive(KeepVisibility)]`.
//!
//! They do not change the code. They only check the reasons and the items, so
//! that a mistake fails the build.

use proc_macro2::{Span, TokenStream};
use syn::parse::{Parse, ParseStream};
use syn::{Attribute, Data, DeriveInput, Field, LitStr, Token, Visibility};

/// Checks the reason and the item, and returns `item` unchanged.
pub(crate) fn expand(attr: TokenStream, item: TokenStream) -> TokenStream {
    match check_item(attr, item.clone()) {
        Ok(()) => item,
        Err(error) => {
            let mut out = error.to_compile_error();
            out.extend(item);
            out
        }
    }
}

fn check_item(attr: TokenStream, item: TokenStream) -> syn::Result<()> {
    syn::parse2::<Reason>(attr)?;
    let head = syn::parse2::<ItemHead>(item)?;
    match head.kind {
        ItemKind::Mod => {
            return Err(syn::Error::new(
                Span::call_site(),
                "put `keep_visibility` on the items in the module: \
                 a module needs the visibility that its items need",
            ));
        }
        ItemKind::Import => {
            return Err(syn::Error::new(
                Span::call_site(),
                "remove `keep_visibility`: \
                 the visibility check does not check `use` and `extern crate` items",
            ));
        }
        ItemKind::Other => {}
    }
    if is_private(&head.vis) {
        return Err(syn::Error::new(Span::call_site(), NO_PUB));
    }
    Ok(())
}

const NO_PUB: &str =
    "remove `keep_visibility`: without `pub`, the visibility is already the lowest";

/// The start of an item: its visibility, and the kind of item.
struct ItemHead {
    vis: Visibility,
    kind: ItemKind,
}

enum ItemKind {
    Mod,
    /// A `use` item or an `extern crate` item.
    Import,
    Other,
}

impl Parse for ItemHead {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        input.call(Attribute::parse_outer)?;
        let vis = input.parse::<Visibility>()?;
        let kind = if input.peek(Token![mod]) {
            ItemKind::Mod
        } else if input.peek(Token![use])
            || input.peek(Token![extern]) && input.peek2(Token![crate])
        {
            ItemKind::Import
        } else {
            ItemKind::Other
        };
        input.parse::<TokenStream>()?;
        Ok(ItemHead { vis, kind })
    }
}

/// Checks the `#[keep_visibility]` helper attributes of a struct or a union,
/// and returns no code.
pub(crate) fn derive(item: TokenStream) -> TokenStream {
    match check_derive(item) {
        Ok(()) => TokenStream::new(),
        Err(error) => error.to_compile_error(),
    }
}

fn check_derive(item: TokenStream) -> syn::Result<()> {
    let input = syn::parse2::<DeriveInput>(item)?;
    // The fields of a struct without methods have the visibility of the
    // struct. There the attribute keeps a field private.
    let (fields, private_fields) = match &input.data {
        Data::Struct(data) => (data.fields.iter(), true),
        Data::Union(data) => (data.fields.named.iter(), false),
        Data::Enum(_) => {
            return Err(syn::Error::new(
                Span::call_site(),
                "use `KeepVisibility` only on a struct or a union",
            ));
        }
    };
    // Below the derive, a bare `#[keep_visibility]` on the struct or the union is
    // the helper attribute. Then the attribute macro does not check it.
    check_marks(&input.attrs, &input.vis, false)?;
    let mut marked = false;
    for Field { attrs, vis, .. } in fields {
        marked |= check_marks(attrs, vis, private_fields)?;
    }
    if !marked {
        return Err(syn::Error::new(
            Span::call_site(),
            "remove `KeepVisibility` from the derive: \
             no field has `#[keep_visibility(\"reason\")]`",
        ));
    }
    Ok(())
}

/// Checks the `#[keep_visibility]` attributes of a struct, a union or a field.
/// Returns true if there is one. `private` says if an item without `pub` can
/// have the attribute.
fn check_marks(attrs: &[Attribute], vis: &Visibility, private: bool) -> syn::Result<bool> {
    let mut marks = attrs
        .iter()
        .filter(|attr| attr.path().is_ident("keep_visibility"));
    let Some(mark) = marks.next() else {
        return Ok(false);
    };
    if let Some(extra) = marks.next() {
        return Err(syn::Error::new_spanned(
            extra,
            "remove the second `keep_visibility`",
        ));
    }
    mark.parse_args::<Reason>()?;
    if !private && is_private(vis) {
        return Err(syn::Error::new_spanned(mark, NO_PUB));
    }
    Ok(true)
}

/// The argument of `keep_visibility`: the reason, as a string.
struct Reason;

impl Parse for Reason {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        if input.is_empty() {
            return Err(input.error(
                "write the reason as a string, for example \
                 `#[keep_visibility(\"the C API uses this\")]`",
            ));
        }
        let reason = input.parse::<LitStr>()?;
        if reason.value().trim().is_empty() {
            return Err(syn::Error::new_spanned(reason, "write the reason"));
        }
        input.parse::<Option<Token![,]>>()?;
        if !input.is_empty() {
            return Err(input.error("remove the arguments after the reason"));
        }
        Ok(Reason)
    }
}

/// Returns true if `vis` is the lowest visibility. `pub(self)` is the same as
/// no `pub`.
fn is_private(vis: &Visibility) -> bool {
    match vis {
        Visibility::Inherited => true,
        Visibility::Restricted(restricted) => restricted.path.is_ident("self"),
        Visibility::Public(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quote::quote;

    #[test]
    fn returns_the_item_unchanged() {
        let item = quote! {
            /// Doc.
            #[inline]
            pub(crate) fn f(&self) -> u32 { 1 }
        };
        let out = expand(quote!("the C API uses this"), item.clone());
        assert_eq!(out.to_string(), item.to_string());
    }

    #[test]
    fn accepts_items_with_pub() {
        let reason = quote!("r");
        for item in [
            quote!(
                pub fn f() {}
            ),
            quote!(
                pub(crate) struct S;
            ),
            quote!(
                pub(super) enum E {
                    A,
                }
            ),
            quote!(
                pub(in crate::a) trait T {}
            ),
            quote!(
                pub type A = u32;
            ),
            quote!(
                pub const C: u32 = 1;
            ),
            quote!(
                pub static S: u32 = 1;
            ),
            quote!(
                pub fn f(x: i32) -> i32;
            ),
            quote!(
                pub extern "C" fn f() {}
            ),
        ] {
            check_item(reason.clone(), item.clone())
                .unwrap_or_else(|error| panic!("`{item}`: {error}"));
        }
        check_item(
            quote!("r",),
            quote!(
                pub fn f() {}
            ),
        )
        .unwrap();
    }

    #[test]
    fn rejects_bad_reasons() {
        let item = quote!(
            pub fn f() {}
        );
        for (attr, expected) in [
            (quote!(), "write the reason as a string"),
            (quote!(""), "write the reason"),
            (quote!("  "), "write the reason"),
            (quote!(reason = "r"), "expected string literal"),
            (quote!(1), "expected string literal"),
            (quote!("r", "s"), "remove the arguments after the reason"),
        ] {
            let got = item_error(attr.clone(), item.clone());
            assert!(got.contains(expected), "`{attr}`: got {got:?}");
        }
    }

    #[test]
    fn rejects_items_without_pub_modules_and_imports() {
        let reason = quote!("r");
        for (item, expected) in [
            (
                quote!(
                    fn f() {}
                ),
                "remove `keep_visibility`",
            ),
            (
                quote!(
                    pub(self) fn f() {}
                ),
                "remove `keep_visibility`",
            ),
            (quote!(impl S {}), "remove `keep_visibility`"),
            (
                quote!(
                    pub mod m {}
                ),
                "put `keep_visibility` on the items",
            ),
            (
                quote!(
                    mod m;
                ),
                "put `keep_visibility` on the items",
            ),
            (
                quote!(
                    pub use crate::a::B;
                ),
                "does not check `use` and `extern crate` items",
            ),
            (
                quote!(
                    pub(crate) extern crate alloc;
                ),
                "does not check `use` and `extern crate` items",
            ),
        ] {
            let got = item_error(reason.clone(), item.clone());
            assert!(got.contains(expected), "`{item}`: got {got:?}");
        }
    }

    #[test]
    fn derive_accepts_marked_fields_and_adds_no_code() {
        let item = quote! {
            pub struct S {
                #[keep_visibility("the CLI reads this field")]
                pub a: u32,
                #[keep_visibility("the sync engine writes this field")]
                pub(crate) b: u32,
                c: u32,
            }
        };
        assert!(derive(item).is_empty());
        check_derive(quote!(
            pub struct T(u32, #[keep_visibility("r")] pub u32);
        ))
        .unwrap();
        // The struct has no methods, so `b` is private only with the attribute.
        check_derive(quote!(
            pub struct P {
                pub a: u32,
                #[keep_visibility("r")]
                b: u32,
            }
        ))
        .unwrap();
        check_derive(quote!(
            pub union U {
                #[keep_visibility("r")]
                pub a: u32,
                b: f32,
            }
        ))
        .unwrap();
        check_derive(quote! {
            #[keep_visibility("the struct")]
            pub struct U { #[keep_visibility("a field")] pub a: u32 }
        })
        .unwrap();
    }

    #[test]
    fn derive_rejects_mistakes() {
        for (item, expected) in [
            (
                quote!(
                    pub struct S {
                        pub a: u32,
                    }
                ),
                "remove `KeepVisibility` from the derive",
            ),
            (
                quote!(
                    #[keep_visibility("r")]
                    pub struct S {
                        pub a: u32,
                    }
                ),
                "remove `KeepVisibility` from the derive",
            ),
            (
                quote!(
                    pub union U {
                        #[keep_visibility("r")]
                        a: u32,
                    }
                ),
                "remove `keep_visibility`",
            ),
            (
                quote!(
                    pub struct S {
                        #[keep_visibility("")]
                        pub a: u32,
                    }
                ),
                "write the reason",
            ),
            (
                quote!(
                    pub struct S {
                        #[keep_visibility]
                        pub a: u32,
                    }
                ),
                "expected attribute arguments in parentheses",
            ),
            (
                quote!(
                    pub struct S {
                        #[keep_visibility("r")]
                        #[keep_visibility("s")]
                        pub a: u32,
                    }
                ),
                "remove the second `keep_visibility`",
            ),
            (
                quote!(
                    #[keep_visibility("r")]
                    struct S {
                        #[keep_visibility("r")]
                        pub a: u32,
                    }
                ),
                "remove `keep_visibility`",
            ),
            (
                quote!(
                    pub enum E {
                        A {
                            #[keep_visibility("r")]
                            a: u32,
                        },
                    }
                ),
                "only on a struct or a union",
            ),
            (
                quote!(
                    pub union U {
                        #[keep_visibility("r")]
                        a: u32,
                    }
                ),
                "remove `keep_visibility`",
            ),
        ] {
            let got = derive_error(item.clone());
            assert!(got.contains(expected), "`{item}`: got {got:?}");
        }
    }

    fn item_error(attr: TokenStream, item: TokenStream) -> String {
        match check_item(attr.clone(), item.clone()) {
            Ok(()) => panic!("`{attr}` on `{item}` was accepted, but an error was expected"),
            Err(error) => error.to_string(),
        }
    }

    fn derive_error(item: TokenStream) -> String {
        match check_derive(item.clone()) {
            Ok(()) => panic!("`{item}` was accepted, but an error was expected"),
            Err(error) => error.to_string(),
        }
    }
}
