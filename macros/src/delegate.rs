//! `#[delegatable]` and `#[delegate]`. A decorator holds an inner value and
//! implements a trait with the methods that it writes. `#[delegate]` adds the
//! other methods of the trait, and each added method calls the same method on
//! the inner value.

use proc_macro2::{Span, TokenStream, TokenTree};
use quote::{format_ident, quote, ToTokens};
use std::collections::HashSet;
use syn::parse::{Parse, ParseStream};
use syn::visit_mut::{self, VisitMut};
use syn::{
    braced, Expr, FnArg, GenericParam, Ident, ImplItem, ItemImpl, ItemTrait, Lifetime, LitStr,
    Path, ReturnType, Signature, Token, TraitItem, TraitItemFn, Type,
};

pub(crate) fn delegatable(attr: TokenStream, item: TokenStream) -> TokenStream {
    let result = expand_delegatable(attr, item.clone());
    item_or_error(item, result)
}

pub(crate) fn delegate(attr: TokenStream, item: TokenStream) -> TokenStream {
    let result = expand_delegate(attr, item.clone());
    item_or_error(item, result)
}

pub(crate) fn delegate_impl(input: TokenStream) -> TokenStream {
    match syn::parse2::<DelegateImplInput>(input) {
        Ok(input) => expand_delegate_impl(input),
        Err(error) => error.to_compile_error(),
    }
}

/// On an error, keeps the item, so that the compiler does not also report
/// errors at each use of the item.
fn item_or_error(item: TokenStream, result: syn::Result<TokenStream>) -> TokenStream {
    match result {
        Ok(tokens) => tokens,
        Err(error) => {
            let error = error.to_compile_error();
            quote!(#item #error)
        }
    }
}

/// Keeps the trait and adds a `macro_rules!` macro with the name of the trait.
/// The macro gives the signatures of the forwarding methods to
/// `__delegate_impl!`. A `use` of the trait also imports the macro, because a
/// `use` imports a name in all namespaces.
///
/// A name in a signature resolves where the macro expands, not in the module
/// of the trait. Thus each type that names an item goes through a type alias
/// in a hidden module next to the trait. The module imports all the names of
/// the module of the trait.
fn expand_delegatable(attr: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    let DelegatableArgs { module } = syn::parse2(attr)?;
    let trait_item: ItemTrait = syn::parse2(item)?;
    if !trait_item.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(
            &trait_item.generics,
            "`#[delegatable]` does not support a generic trait",
        ));
    }
    let vis = &trait_item.vis;
    let name = &trait_item.ident;
    let alias_module = format_ident!("__delegate_{}", name);
    let module_segments: Vec<&Ident> = module.segments.iter().skip(1).map(|s| &s.ident).collect();
    // A `#[macro_export]` macro is in the root of the crate, so its name
    // includes the module path to be unique.
    let macro_name = format_ident!(
        "__delegate_{}{}",
        module_segments
            .iter()
            .map(|segment| format!("{segment}_"))
            .collect::<String>(),
        name
    );
    let alias_path = quote!($crate #(:: #module_segments)* :: #alias_module);
    let mut aliases = Vec::new();
    let mut methods = Vec::new();
    let mut cannot = Vec::new();
    for item in &trait_item.items {
        let TraitItem::Fn(method) = item else {
            continue;
        };
        // The forwarding method is in the crate of the impl, where a `cfg` can
        // have a different value.
        if let Some(attr) = method
            .attrs
            .iter()
            .find(|a| a.path().is_ident("cfg") || a.path().is_ident("cfg_attr"))
        {
            return Err(syn::Error::new_spanned(
                attr,
                "`#[delegatable]` does not support `cfg` on a method",
            ));
        }
        match forwarding_signature(&method.sig, &alias_path, &mut aliases) {
            Ok(signature) => methods.push(signature),
            Err(reason) => {
                let ident = &method.sig.ident;
                cannot.push(quote!(#ident: #reason;));
            }
        }
    }
    Ok(quote! {
        #trait_item

        #[doc(hidden)]
        #[allow(non_camel_case_types, non_snake_case, unused_imports)]
        #vis mod #alias_module {
            use super::*;
            #(#aliases)*
        }

        // Does not compile if `module` is not the module of the trait.
        const _: () = {
            #[allow(unused_imports)]
            use #module::#alias_module;
        };

        #[doc(hidden)]
        #[macro_export]
        macro_rules! #macro_name {
            ($($input:tt)*) => {
                ::turso_macros::__delegate_impl! {
                    methods { #(#methods)* }
                    cannot { #(#cannot)* }
                    $($input)*
                }
            };
        }

        #[doc(hidden)]
        #vis use #macro_name as #name;
    })
}

/// The arguments of `#[delegatable(module = crate::path::of::the::module)]`.
struct DelegatableArgs {
    module: Path,
}

impl Parse for DelegatableArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let expected = |span| {
            syn::Error::new(
                span,
                "expected `module = crate::<path of the module of this trait>`",
            )
        };
        let key: Ident = input.parse().map_err(|error| expected(error.span()))?;
        if key != "module" {
            return Err(expected(key.span()));
        }
        input.parse::<Token![=]>()?;
        let module: Path = input.parse()?;
        let starts_at_crate = module.leading_colon.is_none()
            && module.segments.first().is_some_and(|s| s.ident == "crate");
        if !starts_at_crate {
            return Err(syn::Error::new_spanned(
                &module,
                "the module path must start with `crate`",
            ));
        }
        Ok(Self { module })
    }
}

/// Returns the signature of the method that forwards a call of `sig`, and adds
/// the aliases that the signature names to `aliases`. If no method can forward
/// a call of `sig`, returns the reason as the error.
fn forwarding_signature(
    sig: &Signature,
    alias_path: &TokenStream,
    aliases: &mut Vec<TokenStream>,
) -> Result<TokenStream, String> {
    if sig.asyncness.is_some() {
        return Err("it is `async`".into());
    }
    if sig.abi.is_some() || sig.variadic.is_some() {
        return Err("it has an ABI or a variadic parameter".into());
    }
    let Some(receiver) = sig.receiver() else {
        return Err("it has no `self` parameter".into());
    };
    let receiver = match &*receiver.ty {
        Type::Reference(reference) if is_self(&reference.elem) => {
            let lifetime = &reference.lifetime;
            let mutability = &reference.mutability;
            quote!(& #lifetime #mutability self)
        }
        ty if is_self(ty) => quote!(self),
        _ => return Err("it does not take `self`, `&self` or `&mut self`".into()),
    };
    // A method that uses `Self` gives or takes the decorator, and the inner
    // value cannot do that.
    let uses_self = sig.inputs.iter().skip(1).any(|input| match input {
        FnArg::Typed(input) => mentions(input.ty.to_token_stream(), "Self"),
        FnArg::Receiver(_) => unreachable!("only the first parameter can be `self`"),
    });
    let returns_self = match &sig.output {
        ReturnType::Default => false,
        ReturnType::Type(_, ty) => mentions(ty.to_token_stream(), "Self"),
    };
    if uses_self || returns_self {
        return Err("its signature uses `Self`".into());
    }
    let mut params = Vec::new();
    for (index, input) in sig.inputs.iter().skip(1).enumerate() {
        let FnArg::Typed(input) = input else {
            unreachable!("only the first parameter can be `self`");
        };
        let alias = format_ident!("{}_{}", sig.ident, index);
        let ty = alias_type(&input.ty, alias, sig, alias_path, aliases);
        let param = format_ident!("arg{}", index);
        params.push(quote!(#param: #ty));
    }
    let output = match &sig.output {
        ReturnType::Default => quote!(),
        ReturnType::Type(arrow, ty) => {
            let alias = format_ident!("{}_ret", sig.ident);
            let ty = alias_type(ty, alias, sig, alias_path, aliases);
            quote!(#arrow #ty)
        }
    };
    let unsafety = &sig.unsafety;
    let ident = &sig.ident;
    let generics = &sig.generics;
    let where_clause = &sig.generics.where_clause;
    Ok(quote! {
        #unsafety fn #ident #generics (#receiver #(, #params)*) #output #where_clause;
    })
}

fn is_self(ty: &Type) -> bool {
    matches!(ty, Type::Path(path) if path.qself.is_none() && path.path.is_ident("Self"))
}

/// Returns the type to write in place of `ty` in a forwarding signature. If
/// `ty` names an item, adds an alias of `ty` with the name `alias` to
/// `aliases`, and returns the path of the alias.
fn alias_type(
    ty: &Type,
    alias: Ident,
    sig: &Signature,
    alias_path: &TokenStream,
    aliases: &mut Vec<TokenStream>,
) -> TokenStream {
    // An alias cannot hold `impl Trait`, so the names in an `impl Trait` type
    // must resolve where the impl is.
    if !names_items(ty) || mentions(ty.to_token_stream(), "impl") {
        return ty.to_token_stream();
    }
    let mut params = AliasParams::new(sig);
    let mut body = ty.clone();
    params.visit_type_mut(&mut body);
    let AliasParams {
        elided,
        lifetimes,
        types,
        consts,
        ..
    } = params;
    if elided.is_empty() && lifetimes.is_empty() && types.is_empty() && consts.is_empty() {
        aliases.push(quote!(pub type #alias = #body;));
        return quote!(#alias_path::#alias);
    }
    let const_idents: Vec<&Ident> = consts.iter().map(|(ident, _)| ident).collect();
    let const_types: Vec<&Type> = consts.iter().map(|(_, ty)| ty).collect();
    aliases.push(quote! {
        pub type #alias<
            #(#elided,)* #(#lifetimes,)* #(#types,)* #(const #const_idents: #const_types,)*
        > = #body;
    });
    let anonymous = elided.iter().map(|_| quote!('_));
    quote!(#alias_path::#alias<#(#anonymous,)* #(#lifetimes,)* #(#types,)* #(#const_idents,)*>)
}

/// Returns true if `ty` names an item. A type of primitive types resolves in
/// all modules, so it does not need an alias.
fn names_items(ty: &Type) -> bool {
    const PRIMITIVES: &[&str] = &[
        "bool", "char", "str", "u8", "u16", "u32", "u64", "u128", "usize", "i8", "i16", "i32",
        "i64", "i128", "isize", "f32", "f64",
    ];
    match ty {
        Type::Path(path) => {
            path.qself.is_some()
                || !path
                    .path
                    .get_ident()
                    .is_some_and(|ident| PRIMITIVES.iter().any(|primitive| ident == primitive))
        }
        Type::Reference(reference) => names_items(&reference.elem),
        Type::Slice(slice) => names_items(&slice.elem),
        Type::Array(array) => !matches!(array.len, Expr::Lit(_)) || names_items(&array.elem),
        Type::Ptr(pointer) => names_items(&pointer.elem),
        Type::Tuple(tuple) => tuple.elems.iter().any(names_items),
        Type::Paren(paren) => names_items(&paren.elem),
        Type::Group(group) => names_items(&group.elem),
        Type::Never(_) => false,
        _ => true,
    }
}

/// Changes a type of a signature into the body of an alias, and collects the
/// generic parameters that the alias needs.
struct AliasParams {
    declared_lifetimes: HashSet<String>,
    declared_types: HashSet<String>,
    declared_consts: Vec<(Ident, Type)>,
    /// A named lifetime for each elided lifetime. The forwarding signature
    /// gives `'_` for each, so that the elision rules apply as in the trait.
    elided: Vec<Lifetime>,
    lifetimes: Vec<Lifetime>,
    types: Vec<Ident>,
    consts: Vec<(Ident, Type)>,
    /// The depth in function pointer types and `Fn(..)` bounds. An elided
    /// lifetime in them belongs to them, so the alias keeps it.
    fn_type_depth: usize,
}

impl AliasParams {
    fn new(sig: &Signature) -> Self {
        let mut declared_lifetimes = HashSet::new();
        let mut declared_types = HashSet::new();
        let mut declared_consts = Vec::new();
        for param in &sig.generics.params {
            match param {
                GenericParam::Lifetime(param) => {
                    declared_lifetimes.insert(param.lifetime.ident.to_string());
                }
                GenericParam::Type(param) => {
                    declared_types.insert(param.ident.to_string());
                }
                GenericParam::Const(param) => {
                    declared_consts.push((param.ident.clone(), param.ty.clone()));
                }
            }
        }
        Self {
            declared_lifetimes,
            declared_types,
            declared_consts,
            elided: Vec::new(),
            lifetimes: Vec::new(),
            types: Vec::new(),
            consts: Vec::new(),
            fn_type_depth: 0,
        }
    }

    fn name_elided_lifetime(&mut self) -> Lifetime {
        let lifetime = Lifetime::new(
            &format!("'__delegate{}", self.elided.len()),
            Span::call_site(),
        );
        self.elided.push(lifetime.clone());
        lifetime
    }
}

impl VisitMut for AliasParams {
    fn visit_type_reference_mut(&mut self, reference: &mut syn::TypeReference) {
        if reference.lifetime.is_none() && self.fn_type_depth == 0 {
            reference.lifetime = Some(self.name_elided_lifetime());
        }
        visit_mut::visit_type_reference_mut(self, reference);
    }

    fn visit_lifetime_mut(&mut self, lifetime: &mut Lifetime) {
        if lifetime.ident == "_" {
            if self.fn_type_depth == 0 {
                *lifetime = self.name_elided_lifetime();
            }
        } else if self
            .declared_lifetimes
            .contains(&lifetime.ident.to_string())
            && !self.lifetimes.contains(lifetime)
        {
            self.lifetimes.push(lifetime.clone());
        }
    }

    fn visit_type_bare_fn_mut(&mut self, bare_fn: &mut syn::TypeBareFn) {
        self.fn_type_depth += 1;
        visit_mut::visit_type_bare_fn_mut(self, bare_fn);
        self.fn_type_depth -= 1;
    }

    fn visit_parenthesized_generic_arguments_mut(
        &mut self,
        arguments: &mut syn::ParenthesizedGenericArguments,
    ) {
        self.fn_type_depth += 1;
        visit_mut::visit_parenthesized_generic_arguments_mut(self, arguments);
        self.fn_type_depth -= 1;
    }

    fn visit_path_mut(&mut self, path: &mut Path) {
        // The alias module is a child of the module of the trait.
        if path.leading_colon.is_none() {
            if let Some(first) = path.segments.first_mut() {
                if first.ident == "self" {
                    first.ident = Ident::new("super", first.ident.span());
                } else if first.ident == "super" {
                    let span = first.ident.span();
                    path.segments.insert(0, Ident::new("super", span).into());
                }
            }
        }
        if let Some(ident) = path.get_ident() {
            if self.declared_types.contains(&ident.to_string()) && !self.types.contains(ident) {
                self.types.push(ident.clone());
            }
            let declared = self.declared_consts.iter().find(|(c, _)| c == ident);
            if let Some(declared) = declared {
                if !self.consts.iter().any(|(c, _)| c == ident) {
                    self.consts.push(declared.clone());
                }
            }
        }
        visit_mut::visit_path_mut(self, path);
    }
}

/// Calls the macro that `#[delegatable]` adds next to the trait. The macro has
/// the name of the trait, so the path of the trait in the impl also names the
/// macro.
fn expand_delegate(attr: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    let DelegateArgs { to } = syn::parse2(attr)?;
    let item: ItemImpl = syn::parse2(item)?;
    let Some((None, trait_path, _)) = &item.trait_ else {
        return Err(syn::Error::new_spanned(
            &item.self_ty,
            "`#[delegate]` needs an impl of a trait",
        ));
    };
    if trait_path
        .segments
        .iter()
        .any(|segment| !segment.arguments.is_none())
    {
        return Err(syn::Error::new_spanned(
            trait_path,
            "`#[delegate]` does not support a generic trait",
        ));
    }
    // The `self` parameter of a forwarding method must have the hygiene of the
    // `self` in `to`. Both have the span of this attribute.
    let self_token = quote!(self);
    Ok(quote! {
        #trait_path! {
            to { #to }
            self_token { #self_token }
            item { #item }
        }
    })
}

/// The arguments of `#[delegate(to = <place of the inner value>)]`.
struct DelegateArgs {
    to: Expr,
}

impl Parse for DelegateArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let expected = |span| syn::Error::new(span, "expected `to = <place of the inner value>`");
        let key: Ident = input.parse().map_err(|error| expected(error.span()))?;
        if key != "to" {
            return Err(expected(key.span()));
        }
        input.parse::<Token![=]>()?;
        Ok(Self { to: input.parse()? })
    }
}

/// Adds to the impl a forwarding method for each method of the trait that the
/// impl does not write.
fn expand_delegate_impl(input: DelegateImplInput) -> TokenStream {
    let DelegateImplInput {
        methods,
        cannot,
        to,
        self_token,
        mut item,
    } = input;
    let written: HashSet<String> = item
        .items
        .iter()
        .filter_map(|item| match item {
            ImplItem::Fn(method) => Some(method.sig.ident.to_string()),
            _ => None,
        })
        .collect();
    let trait_path = item
        .trait_
        .as_ref()
        .map(|(_, path, _)| path.clone())
        .expect("`#[delegate]` accepts only an impl of a trait");
    let mut errors = TokenStream::new();
    for (ident, reason) in &cannot {
        if !written.contains(&ident.to_string()) {
            let message = format!(
                "`#[delegate]` cannot forward `{ident}` because {}. Write `{ident}` in this impl",
                reason.value()
            );
            errors.extend(syn::Error::new(self_token.span, message).to_compile_error());
        }
    }
    let target = match &to {
        Expr::Path(_)
        | Expr::Field(_)
        | Expr::Unary(_)
        | Expr::MethodCall(_)
        | Expr::Call(_)
        | Expr::Index(_)
        | Expr::Paren(_) => to.to_token_stream(),
        _ => quote!((#to)),
    };
    for method in methods {
        if written.contains(&method.sig.ident.to_string()) {
            continue;
        }
        let forwarding = forwarding_method(&method.sig, &trait_path, &target, &self_token);
        item.items.push(ImplItem::Verbatim(forwarding));
    }
    quote!(#item #errors)
}

/// The input that the macro of a trait gives to `__delegate_impl!`.
struct DelegateImplInput {
    /// The signatures of the methods that a method can forward.
    methods: Vec<TraitItemFn>,
    /// The other methods, each with the reason.
    cannot: Vec<(Ident, LitStr)>,
    to: Expr,
    self_token: Token![self],
    item: ItemImpl,
}

impl Parse for DelegateImplInput {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let methods = section(input, "methods", |content| {
            let mut methods = Vec::new();
            while !content.is_empty() {
                methods.push(content.parse()?);
            }
            Ok(methods)
        })?;
        let cannot = section(input, "cannot", |content| {
            let mut cannot = Vec::new();
            while !content.is_empty() {
                let ident: Ident = content.parse()?;
                content.parse::<Token![:]>()?;
                let reason: LitStr = content.parse()?;
                content.parse::<Token![;]>()?;
                cannot.push((ident, reason));
            }
            Ok(cannot)
        })?;
        let to = section(input, "to", |content| content.parse())?;
        let self_token = section(input, "self_token", |content| content.parse())?;
        let item = section(input, "item", |content| content.parse())?;
        Ok(Self {
            methods,
            cannot,
            to,
            self_token,
            item,
        })
    }
}

/// Parses `name { .. }` and gives the content in the braces to `parse`.
fn section<T>(
    input: ParseStream,
    name: &str,
    parse: impl FnOnce(ParseStream) -> syn::Result<T>,
) -> syn::Result<T> {
    let key: Ident = input.parse()?;
    if key != name {
        return Err(syn::Error::new(key.span(), format!("expected `{name}`")));
    }
    let content;
    braced!(content in input);
    parse(&content)
}

/// Returns a method with the signature `sig` that calls the method of the
/// trait on `target`.
fn forwarding_method(
    sig: &Signature,
    trait_path: &Path,
    target: &TokenStream,
    self_token: &Token![self],
) -> TokenStream {
    let receiver = sig
        .receiver()
        .expect("the macro of the trait gives only methods with `self`");
    let (receiver, target) = match &*receiver.ty {
        Type::Reference(reference) => {
            let lifetime = &reference.lifetime;
            let mutability = &reference.mutability;
            (
                quote!(& #lifetime #mutability #self_token),
                quote!(& #mutability #target),
            )
        }
        _ => (quote!(#self_token), target.clone()),
    };
    let params = sig.inputs.iter().skip(1);
    let args = sig.inputs.iter().skip(1).map(|input| match input {
        FnArg::Typed(input) => &input.pat,
        FnArg::Receiver(_) => unreachable!("only the first parameter can be `self`"),
    });
    let unsafety = &sig.unsafety;
    let ident = &sig.ident;
    let generics = &sig.generics;
    let where_clause = &sig.generics.where_clause;
    let output = &sig.output;
    // A generic parameter that only the return type uses cannot be inferred,
    // so the call gives the type and const parameters. Rust refuses them in a
    // call of a method with an `impl Trait` parameter.
    let generic_args: Vec<&Ident> = sig
        .generics
        .params
        .iter()
        .filter_map(|param| match param {
            GenericParam::Type(param) => Some(&param.ident),
            GenericParam::Const(param) => Some(&param.ident),
            GenericParam::Lifetime(_) => None,
        })
        .collect();
    let has_impl_param = sig
        .inputs
        .iter()
        .skip(1)
        .any(|input| mentions(input.to_token_stream(), "impl"));
    let turbofish = if generic_args.is_empty() || has_impl_param {
        quote!()
    } else {
        quote!(::<#(#generic_args),*>)
    };
    let call = quote!(#trait_path::#ident #turbofish (#target #(, #args)*));
    let body = match unsafety {
        Some(_) => quote!(unsafe { #call }),
        None => call,
    };
    // The signature is a copy of the signature in the trait, and clippy
    // examines it there.
    quote! {
        #[inline]
        #[allow(clippy::all)]
        #unsafety fn #ident #generics (#receiver #(, #params)*) #output #where_clause {
            #body
        }
    }
}

fn mentions(tokens: TokenStream, word: &str) -> bool {
    tokens.into_iter().any(|token| match token {
        TokenTree::Ident(ident) => ident == word,
        TokenTree::Group(group) => mentions(group.stream(), word),
        _ => false,
    })
}
