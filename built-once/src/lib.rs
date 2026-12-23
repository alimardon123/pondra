//! `#[built_once]`, above a type's `#[derive(…)]`: its `Clone`, `Debug` and `PartialEq` are built once, in the type's own
//! crate, and do what the standard derives of them do.
//!
//! The standard derives mark their functions `#[inline]`, so every crate that clones, prints or compares the type builds
//! them again, with those of every type inside it. For a syntax tree that is megabytes a crate (Pondra, ADR-099). One mark on
//! the types a tree is reached through is enough: what is inside them is then built with them.
//!
//! `#[built_once(Clone, Debug)]` does the named ones alone (a comparison a query's batches run stays inline).

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as Tokens};
use quote::{format_ident, quote};
use syn::{parse::Parser, parse_macro_input, parse_quote, punctuated::Punctuated, spanned::Spanned, Attribute, Data, DeriveInput, Fields, Ident, Path, Token};

type Paths = Punctuated<Path, Token![,]>;

#[proc_macro_attribute]
pub fn built_once(only: TokenStream, item: TokenStream) -> TokenStream {
    let only = match Paths::parse_terminated.parse(only) {
        Ok(p) => p.iter().map(name).collect::<Vec<_>>(),
        Err(e) => return e.to_compile_error().into(),
    };
    let mut item = parse_macro_input!(item as DeriveInput);
    if !item.generics.params.is_empty() {
        return error(item.generics.span(), "a generic type is built where its type is known");
    }
    let mut ours = vec![];
    for attr in item.attrs.iter_mut().filter(|a| a.path().is_ident("derive")) {
        let Ok(asked) = attr.parse_args_with(Paths::parse_terminated) else { return error(attr.span(), "not a list of traits") };
        let (mine, theirs): (Vec<Path>, Vec<Path>) = asked.into_iter().partition(|p| {
            let n = name(p);
            matches!(n.as_str(), "Clone" | "Debug" | "PartialEq") && (only.is_empty() || only.contains(&n))
        });
        ours.extend(mine.iter().map(name));
        *attr = parse_quote!(#[derive(#(#theirs),*)]);
    }
    if ours.is_empty() || only.iter().any(|o| !ours.contains(o)) {
        return error(item.ident.span(), "no #[derive(…)] below names what is to be built once");
    }
    let shapes = match &item.data {
        Data::Struct(s) => vec![Shape::new(quote!(Self), &item.ident, &s.fields, vec![])],
        Data::Enum(e) => e.variants.iter().map(|v| { let i = &v.ident; Shape::new(quote!(Self::#i), i, &v.fields, cfgs(&v.attrs)) }).collect(),
        Data::Union(_) => return error(item.ident.span(), "a union has no such impls"),
    };
    if shapes.iter().any(|s| !s.named && s.fields.iter().any(|(cfg, _)| !cfg.is_empty())) {
        return error(item.ident.span(), "a #[cfg] on a field with no name moves the numbers of those after it");
    }
    let ty = &item.ident;
    let impls = ours.iter().map(|t| match t.as_str() {
        "Clone" => clone(ty, &shapes),
        "Debug" => debug(ty, &shapes),
        _ => equal(ty, &shapes),
    });
    quote!(#item #(#impls)*).into()
}

fn error(at: Span, why: &str) -> TokenStream { syn::Error::new(at, why).to_compile_error().into() }

fn name(p: &Path) -> String { p.segments.last().map(|s| s.ident.to_string()).unwrap_or_default() }

/// The `#[cfg(…)]`s of a variant or a field: an attribute is given them unresolved, so what is made for one says them too.
fn cfgs(attrs: &[Attribute]) -> Vec<Attribute> { attrs.iter().filter(|a| a.path().is_ident("cfg")).cloned().collect() }

/// A struct, or one variant of an enum.
struct Shape {
    path: Tokens,
    said: String,
    cfg: Vec<Attribute>,
    named: bool,
    fields: Vec<(Vec<Attribute>, syn::Member)>,
}

impl Shape {
    fn new(path: Tokens, said: &Ident, fields: &Fields, cfg: Vec<Attribute>) -> Shape {
        let of = fields.iter().zip(fields.members()).map(|(f, m)| (cfgs(&f.attrs), m)).collect();
        Shape { path, said: plain(said), cfg, named: matches!(fields, Fields::Named(_)), fields: of }
    }

    /// Its fields' names in an arm, each with `of` before it.
    fn bound(&self, of: &str) -> Vec<Ident> { (0..self.fields.len()).map(|i| format_ident!("{of}{i}")).collect() }

    /// The pattern that binds them (`V { 0: a0, name: a1 }` is right for every kind of variant).
    fn pattern(&self, bound: &[Ident]) -> Tokens {
        let (path, fields) = (&self.path, self.fields.iter().zip(bound).map(|((cfg, m), b)| quote!(#(#cfg)* #m: #b)));
        quote!(#path { #(#fields),* })
    }
}

/// A name as the standard `Debug` writes it.
fn plain(i: &Ident) -> String { i.to_string().trim_start_matches("r#").to_string() }

fn clone(ty: &Ident, shapes: &[Shape]) -> Tokens {
    let arms = shapes.iter().map(|s| {
        let (cfg, path, a) = (&s.cfg, &s.path, s.bound("a"));
        let from = s.pattern(&a);
        let fields = s.fields.iter().zip(&a).map(|((cfg, m), a)| quote!(#(#cfg)* #m: ::core::clone::Clone::clone(#a)));
        quote!(#(#cfg)* #from => #path { #(#fields),* })
    });
    quote! {
        impl ::core::clone::Clone for #ty {
            #[inline(never)]
            #[allow(deprecated)]
            fn clone(&self) -> Self { match self { #(#arms),* } }
        }
    }
}

fn debug(ty: &Ident, shapes: &[Shape]) -> Tokens {
    let arms = shapes.iter().map(|s| {
        let (cfg, said, a) = (&s.cfg, &s.said, s.bound("a"));
        let from = s.pattern(&a);
        let how = match (s.named, s.fields.is_empty()) {
            (_, true) if !s.named => quote!(f.write_str(#said)),
            (true, _) => {
                let fields = s.fields.iter().zip(&a).map(|((cfg, m), a)| {
                    let m = match m { syn::Member::Named(i) => plain(i), syn::Member::Unnamed(i) => i.index.to_string() };
                    quote!(#(#cfg)* d.field(#m, #a);)
                });
                quote!({ let mut d = f.debug_struct(#said); #(#fields)* d.finish() })
            }
            _ => {
                let fields = s.fields.iter().zip(&a).map(|((cfg, _), a)| quote!(#(#cfg)* d.field(#a);));
                quote!({ let mut d = f.debug_tuple(#said); #(#fields)* d.finish() })
            }
        };
        quote!(#(#cfg)* #from => #how)
    });
    quote! {
        impl ::core::fmt::Debug for #ty {
            #[inline(never)]
            #[allow(deprecated)]
            fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result { match self { #(#arms),* } }
        }
    }
}

fn equal(ty: &Ident, shapes: &[Shape]) -> Tokens {
    let arms = shapes.iter().map(|s| {
        let (cfg, a, b) = (&s.cfg, s.bound("a"), s.bound("b"));
        let (left, right) = (s.pattern(&a), s.pattern(&b));
        let same = s.fields.iter().zip(a.iter().zip(&b)).map(|((cfg, _), (a, b))| quote!(#(#cfg)* if *#a != *#b { return false; }));
        quote!(#(#cfg)* (#left, #right) => { #(#same)* true })
    });
    let other = (shapes.len() > 1).then(|| quote!(, _ => false));
    quote! {
        impl ::core::cmp::PartialEq for #ty {
            #[inline(never)]
            #[allow(deprecated)]
            fn eq(&self, other: &Self) -> bool { match (self, other) { #(#arms),* #other } }
        }
    }
}
