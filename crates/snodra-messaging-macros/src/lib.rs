//! `#[derive(MessageSchema)]` for Snodra message types; use it through `snodra_messaging`, which
//! re-exports it as `snodra_messaging::MessageSchema` next to the trait of the same name.
//!
//! The derive reads the serde attributes the way `serde_json` writes a value, so the properties of
//! the schema are the keys of the JSON: `rename`, `rename_all`, `default`, `skip`,
//! `skip_serializing`, `skip_serializing_if`, `flatten` (of a struct), `transparent`, and
//! `with = "snodra_messaging::schema::bytes_base64"` for bytes (that exact path only). A field the schema cannot follow (`with`, `serialize_with`, a
//! foreign type) is described as the type serde writes with `#[message_schema(as = Type)]`. A shape or an attribute the schema cannot describe does not
//! stop the build: the type is *refused when its schema is asked for*, at registration, with an
//! error that names the type, the field and the checked-in schema that describes it instead.
//!
//! The output names the core crate as `snodra_messaging`: a dependent crate uses it under that
//! name (a renamed dependency is not supported).

/// The README's Rust blocks, run as doctests (a proc-macro crate exports only its macros).
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::quote;
use syn::ext::IdentExt;
use syn::meta::ParseNestedMeta;
use syn::{
    Attribute, Data, DeriveInput, Expr, Fields, LitStr, Token, parenthesized, parse_macro_input,
    parse_quote, token,
};

mod rename;

use rename::RenameRule;

/// Derives `snodra_messaging::schema::MessageSchema`: the JSON Schema of the type as serde writes
/// it.
#[proc_macro_derive(MessageSchema, attributes(serde, message_schema))]
pub fn derive_message_schema(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    expand(input)
        .unwrap_or_else(|e| e.to_compile_error())
        .into()
}

#[derive(Default)]
struct Attrs {
    rename: Option<String>,
    rename_all: Option<RenameRule>,
    default: bool,
    transparent: bool,
    skipped: bool,
    skip_serializing_if: bool,
    flatten: bool,
    base64: bool,
    described_as: Option<syn::Type>,
    unsupported: Vec<String>,
}

fn skip_value(meta: &ParseNestedMeta) -> syn::Result<()> {
    if meta.input.peek(Token![=]) {
        let _: Expr = meta.value()?.parse()?;
    } else if meta.input.peek(token::Paren) {
        let content;
        parenthesized!(content in meta.input);
        let _: TokenStream2 = content.parse()?;
    }
    Ok(())
}

/// The name a `rename = "x"` or `rename(serialize = "x", deserialize = "y")` writes.
fn written_name(meta: &ParseNestedMeta) -> syn::Result<Option<String>> {
    if meta.input.peek(Token![=]) {
        let name: LitStr = meta.value()?.parse()?;
        return Ok(Some(name.value()));
    }
    let mut serialize = None;
    meta.parse_nested_meta(|inner| {
        if inner.path.is_ident("serialize") {
            let name: LitStr = inner.value()?.parse()?;
            serialize = Some(name.value());
            Ok(())
        } else {
            skip_value(&inner)
        }
    })?;
    Ok(serialize)
}

fn parse_attrs(attrs: &[Attribute]) -> syn::Result<Attrs> {
    let mut out = Attrs::default();
    for attr in attrs.iter().filter(|a| a.path().is_ident("message_schema")) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("as") {
                out.described_as = Some(meta.value()?.parse()?);
                Ok(())
            } else {
                Err(meta.error("expected `as = Type`"))
            }
        })?;
    }
    for attr in attrs.iter().filter(|a| a.path().is_ident("serde")) {
        attr.parse_nested_meta(|meta| {
            let key = meta
                .path
                .get_ident()
                .map(|i| i.to_string())
                .unwrap_or_else(|| "?".to_string());
            match key.as_str() {
                "rename" => out.rename = written_name(&meta)?,
                "rename_all" => {
                    let rule = written_name(&meta)?;
                    match rule.as_deref().map(RenameRule::parse) {
                        None => {}
                        Some(Some(rule)) => out.rename_all = Some(rule),
                        Some(None) => out
                            .unsupported
                            .push(format!("rename_all = {:?}", rule.unwrap_or_default())),
                    }
                }
                "default" => {
                    skip_value(&meta)?;
                    out.default = true;
                }
                "skip_deserializing" => out.default = true,
                // Only a variant that is read, never written, so the written names stay as they are.
                "other" => {}
                "transparent" => out.transparent = true,
                "skip" | "skip_serializing" => out.skipped = true,
                "skip_serializing_if" => {
                    skip_value(&meta)?;
                    out.skip_serializing_if = true;
                }
                "flatten" => out.flatten = true,
                "with" => {
                    let path: LitStr = meta.value()?.parse()?;
                    if is_bytes_base64(&path.value()) {
                        out.base64 = true;
                    } else {
                        out.unsupported.push(format!("with = {:?}", path.value()));
                    }
                }
                "serialize_with" | "into" | "remote" | "tag" | "content" | "untagged"
                | "getter" => {
                    skip_value(&meta)?;
                    out.unsupported.push(key);
                }
                // Names a value is read by, bounds and messages: none of them changes what is
                // written.
                "alias"
                | "deny_unknown_fields"
                | "bound"
                | "crate"
                | "expecting"
                | "deserialize_with"
                | "borrow"
                | "from"
                | "try_from"
                | "rename_all_fields" => skip_value(&meta)?,
                // Anything else is not known to leave the written value as the schema says.
                _ => {
                    skip_value(&meta)?;
                    out.unsupported.push(key);
                }
            }
            Ok(())
        })?;
    }
    Ok(out)
}

/// The helper's full path; inside the core crate itself, the crate-local one.
fn is_bytes_base64(path: &str) -> bool {
    let path = path.trim_start_matches("::");
    path == "snodra_messaging::schema::bytes_base64"
        || (path == "crate::schema::bytes_base64"
            && std::env::var("CARGO_PKG_NAME").is_ok_and(|n| n == "snodra-messaging"))
}

fn unraw(ident: &syn::Ident) -> String {
    ident.unraw().to_string()
}

fn refusal(reason: &str) -> TokenStream2 {
    quote! { ::core::result::Result::Err(__cx.refuse(#reason)) }
}

const CRATE: &str = "snodra_messaging";

fn crate_path() -> TokenStream2 {
    let ident = syn::Ident::new(CRATE, proc_macro2::Span::call_site());
    quote! { ::#ident }
}

fn unsupported_reason(unsupported: &[String]) -> String {
    let first = &unsupported[0];
    let polymorphic = matches!(first.as_str(), "tag" | "content" | "untagged");
    if polymorphic {
        format!(
            "is polymorphic: the serde attribute `{first}` makes the schema depend on the value \
             written"
        )
    } else {
        format!("has the serde attribute `{first}`, which the schema cannot describe")
    }
}

fn describe_field(ty: &syn::Type, attrs: &Attrs, krate: &TokenStream2) -> TokenStream2 {
    if let Some(described) = &attrs.described_as {
        return quote! { <#described as #krate::schema::MessageSchema>::describe(__cx) };
    }
    if !attrs.unsupported.is_empty() {
        return refusal(&unsupported_reason(&attrs.unsupported));
    }
    if attrs.base64 {
        quote! { #krate::schema::bytes(__cx) }
    } else {
        quote! { <#ty as #krate::schema::MessageSchema>::describe(__cx) }
    }
}

fn body(input: &DeriveInput, container: &Attrs, krate: &TokenStream2) -> TokenStream2 {
    let name = &input.ident;
    if !container.unsupported.is_empty() {
        return refusal(&unsupported_reason(&container.unsupported));
    }
    match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) if container.transparent => {
                let mut written = Vec::new();
                for f in &fields.named {
                    match parse_attrs(&f.attrs) {
                        Ok(a) if !a.skipped => written.push((f, a)),
                        Ok(_) => {}
                        Err(e) => return e.to_compile_error(),
                    }
                }
                match written.as_slice() {
                    [(f, a)] => describe_field(&f.ty, a, krate),
                    _ => refusal("is `#[serde(transparent)]` but does not have exactly one field"),
                }
            }
            Fields::Named(fields) => {
                let mut props = Vec::new();
                for f in &fields.named {
                    let attrs = match parse_attrs(&f.attrs) {
                        Ok(a) => a,
                        Err(e) => return e.to_compile_error(),
                    };
                    if attrs.skipped {
                        continue;
                    }
                    let ident = f.ident.as_ref().expect("a named field");
                    let source = unraw(ident);
                    let wire = attrs.rename.clone().unwrap_or_else(|| {
                        container
                            .rename_all
                            .unwrap_or(RenameRule::None)
                            .apply_to_field(&source)
                    });
                    let value = describe_field(&f.ty, &attrs, krate);
                    if attrs.flatten {
                        props.push(quote! {
                            __o.flatten(__cx, #source, |__cx| #value)?;
                        });
                    } else {
                        let optional =
                            attrs.default || container.default || attrs.skip_serializing_if;
                        props.push(quote! {
                            __o.property(__cx, #source, #wire, #optional, |__cx| #value)?;
                        });
                    }
                }
                quote! {
                    let mut __o = #krate::schema::ObjectBuilder::new();
                    #(#props)*
                    __o.finish(__cx)
                }
            }
            Fields::Unnamed(fields) if fields.unnamed.len() == 1 => {
                let f = &fields.unnamed[0];
                match parse_attrs(&f.attrs) {
                    Ok(a) if a.skipped => refusal("has a newtype field that is skipped"),
                    Ok(a) => describe_field(&f.ty, &a, krate),
                    Err(e) => e.to_compile_error(),
                }
            }
            Fields::Unnamed(_) => refusal(&format!(
                "is a tuple struct ({name}), which serde writes as an array of mixed values"
            )),
            Fields::Unit => refusal(&format!(
                "is a unit struct ({name}), which serde writes as null"
            )),
        },
        Data::Enum(data) => {
            if data.variants.is_empty() {
                return refusal("is an enum without variants");
            }
            let mut values = Vec::new();
            for v in &data.variants {
                let attrs = match parse_attrs(&v.attrs) {
                    Ok(a) => a,
                    Err(e) => return e.to_compile_error(),
                };
                if !matches!(v.fields, Fields::Unit) {
                    return refusal(&format!(
                        "is polymorphic: {name} is an enum with data, so the schema depends on the \
                         value written"
                    ));
                }
                if attrs.skipped || !attrs.unsupported.is_empty() {
                    let reason = if attrs.skipped {
                        "has a skipped variant, which cannot be written".to_string()
                    } else {
                        unsupported_reason(&attrs.unsupported)
                    };
                    return refusal(&reason);
                }
                let source = unraw(&v.ident);
                values.push(attrs.rename.unwrap_or_else(|| {
                    container
                        .rename_all
                        .unwrap_or(RenameRule::None)
                        .apply_to_variant(&source)
                }));
            }
            quote! { __cx.string_enum(&[#(#values),*]) }
        }
        Data::Union(_) => refusal("is a union, which serde cannot write"),
    }
}

fn expand(input: DeriveInput) -> syn::Result<TokenStream2> {
    let container = parse_attrs(&input.attrs)?;
    let krate = crate_path();
    let body = body(&input, &container, &krate);
    let name = &input.ident;
    let mut generics = input.generics.clone();
    for param in generics.type_params_mut() {
        param
            .bounds
            .push(parse_quote!(#krate::schema::MessageSchema));
    }
    let (impl_generics, ty_generics, where_clause) = generics.split_for_impl();
    Ok(quote! {
        #[automatically_derived]
        impl #impl_generics #krate::schema::MessageSchema for #name #ty_generics #where_clause {
            fn describe(
                __cx: &mut #krate::schema::SchemaContext,
            ) -> ::core::result::Result<#krate::schema::Described, #krate::schema::Refusal> {
                __cx.enter::<Self, _>(|__cx| { #body })
            }

            #[allow(clippy::needless_borrow)]
            fn named() -> ::core::option::Option<#krate::schema::MessageTypeInfo> {
                #[allow(unused_imports)]
                use #krate::schema::__private::{Probe, ViaMessageType, ViaNothing};
                (&Probe::<Self>::new()).info()
            }
        }
    })
}
