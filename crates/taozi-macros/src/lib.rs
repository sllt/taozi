#![forbid(unsafe_code)]

//! Procedural macros for the `taozi` dual-mode actor runtime (`L2.1`):
//!
//! - `#[derive(Actor)]`: zero-boilerplate `Actor` implementation supporting
//!   both open 24B-SBO `DynEnvelope<Self>` (default) and closed monomorphic
//!   enums (`#[actor(closed)]` / `#[actor(envelope = MyEnum)]`), custom faults
//!   (`#[actor(fault = MyFault)]`), and lifecycle hook delegation.
//! - `#[derive(WireSchema)]`: derives `FixedWidthWire` + `WireSchema`,
//!   statically rejecting platform-dependent `usize` / `isize` fields at compile time
//!   (including on generic, const-generic, and recursive structs/enums!).
//! - `#[messages]` / `#[messages(closed, remote, erlang)]`: transforms ordinary
//!   `impl MyActor` methods into strongly-typed message structs, `Message`/`AsyncMessage`/
//!   `LocalAsyncMessage` impls with automatic return-type deduction (zero `#[derive(Reply)]`
//!   or `Debug` bound required on user types!), and optional closed monomorphic
//!   `Envelope` enums (0 vtable, 0 heap boxing).

use std::collections::HashSet;

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{format_ident, quote};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{
    Attribute, Data, DeriveInput, Error, Fields, FnArg, GenericArgument, GenericParam, Generics,
    Ident, ImplItem, ImplItemFn, ItemImpl, LitInt, LitStr, Pat, PathArguments, ReturnType, Token,
    Type, Visibility, parse_macro_input,
};

// ============================================================================
// Type substitution & helper utilities
// ============================================================================

/// Substitutes bare `Self` type occurrences with `replacement` so generated
/// message structs, return types, and free-standing wire-check functions remain valid.
fn substitute_self_ty(ty: &Type, replacement: &Type) -> Type {
    match ty {
        Type::Path(tp) if tp.qself.is_none() && tp.path.is_ident("Self") => replacement.clone(),
        Type::Path(tp) => {
            let mut out = tp.clone();
            if let Some(ref mut qs) = out.qself {
                *qs.ty = substitute_self_ty(&qs.ty, replacement);
            }
            for seg in &mut out.path.segments {
                match &mut seg.arguments {
                    PathArguments::AngleBracketed(ab) => {
                        for arg in &mut ab.args {
                            match arg {
                                GenericArgument::Type(inner) => {
                                    *inner = substitute_self_ty(inner, replacement);
                                }
                                GenericArgument::AssocType(assoc) => {
                                    assoc.ty = substitute_self_ty(&assoc.ty, replacement);
                                }
                                _ => {}
                            }
                        }
                    }
                    PathArguments::Parenthesized(p) => {
                        for inp in &mut p.inputs {
                            *inp = substitute_self_ty(inp, replacement);
                        }
                        if let ReturnType::Type(_, ref mut ret) = p.output {
                            **ret = substitute_self_ty(ret, replacement);
                        }
                    }
                    PathArguments::None => {}
                }
            }
            Type::Path(out)
        }
        Type::Reference(r) => {
            let mut out = r.clone();
            *out.elem = substitute_self_ty(&r.elem, replacement);
            Type::Reference(out)
        }
        Type::Tuple(t) => {
            let mut out = t.clone();
            for elem in &mut out.elems {
                *elem = substitute_self_ty(elem, replacement);
            }
            Type::Tuple(out)
        }
        Type::Array(a) => {
            let mut out = a.clone();
            *out.elem = substitute_self_ty(&a.elem, replacement);
            Type::Array(out)
        }
        Type::Slice(s) => {
            let mut out = s.clone();
            *out.elem = substitute_self_ty(&s.elem, replacement);
            Type::Slice(out)
        }
        Type::Paren(p) => {
            let mut out = p.clone();
            *out.elem = substitute_self_ty(&p.elem, replacement);
            Type::Paren(out)
        }
        Type::Group(g) => {
            let mut out = g.clone();
            *out.elem = substitute_self_ty(&g.elem, replacement);
            Type::Group(out)
        }
        other => other.clone(),
    }
}

/// Checks whether a `Type` mentions any generic parameter identifier in `names`.
fn type_mentions_any_ident(ty: &Type, names: &HashSet<String>) -> bool {
    if names.is_empty() {
        return false;
    }
    match ty {
        Type::Path(tp) => {
            if let Some(ref qs) = tp.qself
                && type_mentions_any_ident(&qs.ty, names)
            {
                return true;
            }
            if let Some(first) = tp.path.segments.first()
                && tp.path.leading_colon.is_none()
                && names.contains(&first.ident.to_string())
            {
                return true;
            }
            for seg in &tp.path.segments {
                match &seg.arguments {
                    PathArguments::AngleBracketed(ab) => {
                        for arg in &ab.args {
                            match arg {
                                GenericArgument::Type(inner)
                                    if type_mentions_any_ident(inner, names) =>
                                {
                                    return true;
                                }
                                GenericArgument::AssocType(assoc)
                                    if type_mentions_any_ident(&assoc.ty, names) =>
                                {
                                    return true;
                                }
                                _ => {}
                            }
                        }
                    }
                    PathArguments::Parenthesized(p) => {
                        if p.inputs.iter().any(|i| type_mentions_any_ident(i, names)) {
                            return true;
                        }
                        if let ReturnType::Type(_, ret) = &p.output
                            && type_mentions_any_ident(ret, names)
                        {
                            return true;
                        }
                    }
                    PathArguments::None => {}
                }
            }
            false
        }
        Type::Reference(r) => type_mentions_any_ident(&r.elem, names),
        Type::Tuple(t) => t.elems.iter().any(|e| type_mentions_any_ident(e, names)),
        Type::Array(a) => type_mentions_any_ident(&a.elem, names),
        Type::Slice(s) => type_mentions_any_ident(&s.elem, names),
        Type::Paren(p) => type_mentions_any_ident(&p.elem, names),
        Type::Group(g) => type_mentions_any_ident(&g.elem, names),
        _ => false,
    }
}

fn visibility_rank(vis: &Visibility) -> u8 {
    match vis {
        Visibility::Public(_) => 3,
        Visibility::Restricted(_) => 2,
        Visibility::Inherited => 1,
    }
}

fn path_last_ident_str(path: &syn::Path) -> Option<String> {
    path.segments.last().map(|s| s.ident.to_string())
}

// ============================================================================
// #[derive(Actor)]
// ============================================================================

struct ActorOpts {
    fault: Option<Type>,
    closed: bool,
    envelope: Option<Type>,
    name: Option<LitStr>,
    on_start: Option<syn::Path>,
    on_signal: Option<syn::Path>,
    on_stop: Option<syn::Path>,
    inspect: Option<syn::Path>,
}

impl ActorOpts {
    fn from_attrs(attrs: &[Attribute]) -> syn::Result<Self> {
        let mut opts = Self {
            fault: None,
            closed: false,
            envelope: None,
            name: None,
            on_start: None,
            on_signal: None,
            on_stop: None,
            inspect: None,
        };

        for attr in attrs {
            if !attr.path().is_ident("actor") {
                continue;
            }
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("closed") {
                    opts.closed = true;
                    Ok(())
                } else if meta.path.is_ident("fault") {
                    let value = meta.value()?;
                    opts.fault = Some(value.parse()?);
                    Ok(())
                } else if meta.path.is_ident("envelope") {
                    let value = meta.value()?;
                    opts.envelope = Some(value.parse()?);
                    Ok(())
                } else if meta.path.is_ident("name") {
                    let value = meta.value()?;
                    opts.name = Some(value.parse()?);
                    Ok(())
                } else if meta.path.is_ident("on_start") {
                    let value = meta.value()?;
                    opts.on_start = Some(value.parse()?);
                    Ok(())
                } else if meta.path.is_ident("on_signal") {
                    let value = meta.value()?;
                    opts.on_signal = Some(value.parse()?);
                    Ok(())
                } else if meta.path.is_ident("on_stop") {
                    let value = meta.value()?;
                    opts.on_stop = Some(value.parse()?);
                    Ok(())
                } else if meta.path.is_ident("inspect") {
                    let value = meta.value()?;
                    opts.inspect = Some(value.parse()?);
                    Ok(())
                } else {
                    Err(meta.error(
                        "unsupported #[actor(...)] option; expected one of: \
                         `closed`, `envelope = ...`, `fault = ...`, `name = \"...\"`, \
                         `on_start = ...`, `on_signal = ...`, `on_stop = ...`, `inspect = ...`",
                    ))
                }
            })?;
        }

        if opts.closed && opts.envelope.is_some() {
            return Err(Error::new(
                Span::call_site(),
                "cannot specify both `closed` and `envelope = ...` in #[actor(...)]",
            ));
        }
        Ok(opts)
    }
}

/// Derives `taozi::Actor` for a struct or enum.
///
/// Supported `#[actor(...)]` options:
/// - `fault = MyFault` (defaults to `taozi::Infallible`)
/// - `closed` (uses `<TypeName>Envelope` generated by `#[messages(closed)]`)
/// - `envelope = CustomEnvelope` (explicit envelope type; default is `taozi::DynEnvelope<Self>`)
/// - `name = "custom_name"` (overrides `Actor::name()`)
/// - `on_start = Self::hook`, `on_signal = Self::hook`, `on_stop = Self::hook`, `inspect = Self::hook`
#[proc_macro_derive(Actor, attributes(actor))]
pub fn derive_actor(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand_derive_actor(&input) {
        Ok(ts) => ts.into(),
        Err(err) => err.into_compile_error().into(),
    }
}

fn expand_derive_actor(input: &DeriveInput) -> syn::Result<TokenStream2> {
    let opts = ActorOpts::from_attrs(&input.attrs)?;
    let ident = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    let envelope_ty = if let Some(env_ty) = opts.envelope {
        quote! { #env_ty }
    } else if opts.closed {
        let env_ident = format_ident!("{ident}Envelope");
        quote! { #env_ident #ty_generics }
    } else {
        quote! { ::taozi::DynEnvelope<Self> }
    };

    let fault_ty = if let Some(fault) = opts.fault {
        quote! { #fault }
    } else {
        quote! { ::taozi::Infallible }
    };

    let name_fn = opts.name.map(|lit| {
        quote! {
            #[inline]
            fn name() -> &'static str {
                #lit
            }
        }
    });

    let on_start_fn = opts.on_start.map(|path| {
        quote! {
            fn on_start(&mut self, ctx: &mut ::taozi::ActorCtx<'_, Self>) -> ::core::result::Result<(), Self::Fault> {
                #path(self, ctx)
            }
        }
    });

    let on_signal_fn = opts.on_signal.map(|path| {
        quote! {
            fn on_signal(&mut self, sig: ::taozi::Signal, ctx: &mut ::taozi::ActorCtx<'_, Self>) -> ::core::result::Result<(), Self::Fault> {
                #path(self, sig, ctx)
            }
        }
    });

    let on_stop_fn = opts.on_stop.map(|path| {
        quote! {
            fn on_stop(&mut self, reason: &::taozi::StopReason, ctx: &mut ::taozi::ActorCtx<'_, Self>) {
                #path(self, reason, ctx)
            }
        }
    });

    let inspect_fn = opts.inspect.map(|path| {
        quote! {
            fn inspect(&self) -> ::core::option::Option<::std::string::String> {
                #path(self)
            }
        }
    });

    Ok(quote! {
        impl #impl_generics ::taozi::Actor for #ident #ty_generics #where_clause {
            type Envelope = #envelope_ty;
            type Fault = #fault_ty;
            #name_fn
            #on_start_fn
            #on_signal_fn
            #on_stop_fn
            #inspect_fn
        }
    })
}

// ============================================================================
// #[derive(Reply)]
// ============================================================================

/// Derives `taozi::Reply` as an infallible reply (`type Ok = Self; type Reject = Infallible;`).
#[proc_macro_derive(Reply)]
pub fn derive_reply(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let ident = &input.ident;
    let mut generics = input.generics.clone();
    {
        let where_clause = generics.make_where_clause();
        for param in &input.generics.params {
            match param {
                GenericParam::Type(tp) => {
                    let tid = &tp.ident;
                    where_clause
                        .predicates
                        .push(syn::parse_quote!(#tid: ::core::marker::Send + 'static));
                }
                GenericParam::Lifetime(lp) => {
                    let lt = &lp.lifetime;
                    where_clause.predicates.push(syn::parse_quote!(#lt: 'static));
                }
                GenericParam::Const(_) => {}
            }
        }
    }
    let (impl_generics, ty_generics, where_clause) = generics.split_for_impl();
    quote! {
        impl #impl_generics ::taozi::Reply for #ident #ty_generics #where_clause {
            type Ok = Self;
            type Reject = ::taozi::Infallible;

            #[inline]
            fn into_outcome(self) -> ::taozi::ReplyOutcome<Self, ::taozi::Infallible> {
                ::taozi::ReplyOutcome::Ready(::core::result::Result::Ok(self))
            }
        }
    }
    .into()
}

// ============================================================================
// #[derive(WireSchema)]
// ============================================================================

/// Derives `taozi::wire::FixedWidthWire` and `taozi::wire::WireSchema`,
/// statically rejecting platform-dependent `usize` / `isize` fields at compile time.
#[proc_macro_derive(WireSchema)]
pub fn derive_wire_schema(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand_derive_wire_schema(&input) {
        Ok(ts) => ts.into(),
        Err(err) => err.into_compile_error().into(),
    }
}

fn collect_field_types(data: &Data) -> syn::Result<Vec<Type>> {
    let mut tys = Vec::new();
    match data {
        Data::Struct(s) => match &s.fields {
            Fields::Named(named) => {
                for f in &named.named {
                    tys.push(f.ty.clone());
                }
            }
            Fields::Unnamed(unnamed) => {
                for f in &unnamed.unnamed {
                    tys.push(f.ty.clone());
                }
            }
            Fields::Unit => {}
        },
        Data::Enum(e) => {
            for variant in &e.variants {
                match &variant.fields {
                    Fields::Named(named) => {
                        for f in &named.named {
                            tys.push(f.ty.clone());
                        }
                    }
                    Fields::Unnamed(unnamed) => {
                        for f in &unnamed.unnamed {
                            tys.push(f.ty.clone());
                        }
                    }
                    Fields::Unit => {}
                }
            }
        }
        Data::Union(u) => {
            return Err(Error::new(
                u.union_token.span(),
                "#[derive(WireSchema)] does not support unions",
            ));
        }
    }
    Ok(tys)
}

fn expand_derive_wire_schema(input: &DeriveInput) -> syn::Result<TokenStream2> {
    let ident = &input.ident;
    let field_tys = collect_field_types(&input.data)?;

    // Bound ONLY generic type parameters (`T: FixedWidthWire`) on the public trait
    // impls — avoids leaking private field types into public `where` clauses (E0446)
    // and avoids cyclic trait overflow (E0275) on recursive types like `Option<Box<Self>>`!
    let mut generics = input.generics.clone();
    {
        let type_param_idents: Vec<Ident> = input
            .generics
            .params
            .iter()
            .filter_map(|p| match p {
                GenericParam::Type(tp) => Some(tp.ident.clone()),
                _ => None,
            })
            .collect();
        if !type_param_idents.is_empty() {
            let where_clause = generics.make_where_clause();
            for tp in type_param_idents {
                where_clause
                    .predicates
                    .push(syn::parse_quote!(#tp: ::taozi::wire::FixedWidthWire));
            }
        }
    }
    let (impl_generics, ty_generics, where_clause) = generics.split_for_impl();
    let self_replacement: Type = syn::parse_quote!(#ident #ty_generics);

    // ALWAYS emit an eager compile-time assertion function checking EVERY field
    // (works for concrete, generic, const-generic, private-field, AND recursive types!).
    let checks = field_tys.iter().map(|ty| {
        let resolved = substitute_self_ty(ty, &self_replacement);
        quote! { ::taozi::wire::assert_fixed_width_wire::<#resolved>(); }
    });

    Ok(quote! {
        const _: () = {
            #[allow(dead_code, clippy::extra_unused_type_parameters)]
            fn _taozi_assert_wire_fields #impl_generics () #where_clause {
                #(#checks)*
            }
        };

        impl #impl_generics ::taozi::wire::FixedWidthWire for #ident #ty_generics #where_clause {}

        impl #impl_generics ::taozi::wire::WireSchema for #ident #ty_generics #where_clause {
            const SCHEMA_NAME: &'static str = ::core::stringify!(#ident);
        }
    })
}

// ============================================================================
// #[messages(...)]
// ============================================================================

#[derive(Clone, Copy, PartialEq, Eq)]
enum ErlangMode {
    None,
    Metadata,
    Export,
}

impl ErlangMode {
    const fn enabled(self) -> bool {
        !matches!(self, Self::None)
    }

    const fn auto_export(self) -> bool {
        matches!(self, Self::Export)
    }
}

struct MessagesArgs {
    closed: bool,
    envelope: Option<Ident>,
    remote: bool,
    erlang: ErlangMode,
    extra_derives: Vec<syn::Path>,
}

impl Parse for MessagesArgs {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut args = Self {
            closed: false,
            envelope: None,
            remote: false,
            erlang: ErlangMode::None,
            extra_derives: Vec::new(),
        };
        while !input.is_empty() {
            let key: Ident = input.parse()?;
            if key == "closed" {
                args.closed = true;
            } else if key == "remote" {
                args.remote = true;
            } else if key == "erlang" {
                if args.erlang == ErlangMode::None {
                    args.erlang = ErlangMode::Metadata;
                }
                if input.peek(syn::token::Paren) {
                    let content;
                    syn::parenthesized!(content in input);
                    while !content.is_empty() {
                        let sub: Ident = content.parse()?;
                        if sub == "export" {
                            args.erlang = ErlangMode::Export;
                        } else {
                            return Err(Error::new(
                                sub.span(),
                                "unsupported erlang(...) option; expected `export`",
                            ));
                        }
                        if content.peek(Token![,]) {
                            let _: Token![,] = content.parse()?;
                        }
                    }
                }
            } else if key == "envelope" {
                let _: Token![=] = input.parse()?;
                let ident: Ident = input.parse()?;
                args.closed = true;
                args.envelope = Some(ident);
            } else if key == "derive" {
                let content;
                syn::parenthesized!(content in input);
                let paths: Punctuated<syn::Path, Token![,]> =
                    content.parse_terminated(syn::Path::parse, Token![,])?;
                args.extra_derives.extend(paths);
            } else {
                return Err(Error::new(
                    key.span(),
                    "unsupported #[messages(...)] option; expected `closed`, `envelope = Ident`, `remote`, `erlang` / `erlang(export)`, or `derive(...)`",
                ));
            }
            if input.peek(Token![,]) {
                let _: Token![,] = input.parse()?;
            } else if !input.is_empty() {
                return Err(input.error("expected `,` between #[messages(...)] options"));
            }
        }
        Ok(args)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DispatchKind {
    Sync,
    Async,
    LocalAsync,
}

struct MethodMessageOpts {
    skip: bool,
    dispatch: DispatchKind,
    custom_name: Option<Ident>,
    remote_name: Option<LitStr>,
    erlang_tag: Option<LitStr>,
    version: u16,
    local_only: bool,
    erlang_reply_raw: bool,
    extra_derives: Vec<syn::Path>,
}

impl MethodMessageOpts {
    #[allow(clippy::too_many_lines)]
    fn extract(attrs: &mut Vec<Attribute>, is_async_fn: bool, fn_span: Span) -> syn::Result<Self> {
        let mut opts = Self {
            skip: false,
            dispatch: DispatchKind::Sync,
            custom_name: None,
            remote_name: None,
            erlang_tag: None,
            version: 1,
            local_only: false,
            erlang_reply_raw: false,
            extra_derives: Vec::new(),
        };
        let mut explicit_async_attr = false;
        let mut explicit_local_async_attr = false;

        let mut retained = Vec::with_capacity(attrs.len());
        for attr in attrs.drain(..) {
            if !attr.path().is_ident("message") {
                retained.push(attr);
                continue;
            }
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("skip") {
                    opts.skip = true;
                    Ok(())
                } else if meta.path.is_ident("async") {
                    explicit_async_attr = true;
                    opts.dispatch = DispatchKind::Async;
                    Ok(())
                } else if meta.path.is_ident("local_async") {
                    explicit_local_async_attr = true;
                    opts.dispatch = DispatchKind::LocalAsync;
                    Ok(())
                } else if meta.path.is_ident("local_only") {
                    opts.local_only = true;
                    Ok(())
                } else if meta.path.is_ident("name") {
                    let val = meta.value()?;
                    if val.peek(LitStr) {
                        let lit: LitStr = val.parse()?;
                        let parsed: Ident = syn::parse_str(&lit.value()).map_err(|_| {
                            Error::new(
                                lit.span(),
                                "expected a valid Rust type identifier in `name = \"...\"`",
                            )
                        })?;
                        opts.custom_name = Some(parsed);
                    } else {
                        opts.custom_name = Some(val.parse()?);
                    }
                    Ok(())
                } else if meta.path.is_ident("remote") {
                    let val = meta.value()?;
                    opts.remote_name = Some(val.parse()?);
                    Ok(())
                } else if meta.path.is_ident("version") {
                    let val = meta.value()?;
                    let lit: LitInt = val.parse()?;
                    opts.version = lit.base10_parse()?;
                    Ok(())
                } else if meta.path.is_ident("derive") {
                    meta.parse_nested_meta(|nested| {
                        opts.extra_derives.push(nested.path);
                        Ok(())
                    })
                } else if meta.path.is_ident("erlang_tag") {
                    let val = meta.value()?;
                    opts.erlang_tag = Some(val.parse()?);
                    Ok(())
                } else if meta.path.is_ident("erlang_reply") {
                    let val = meta.value()?;
                    let lit: LitStr = val.parse()?;
                    match lit.value().as_str() {
                        "raw" => opts.erlang_reply_raw = true,
                        "tagged" => opts.erlang_reply_raw = false,
                        _ => {
                            return Err(Error::new(
                                lit.span(),
                                "expected `erlang_reply = \"raw\"` or `erlang_reply = \"tagged\"`",
                            ));
                        }
                    }
                    Ok(())
                } else {
                    Err(meta.error(
                        "unsupported #[message(...)] option; expected `skip`, `async`, \
                         `local_async`, `name = ...`, `remote = \"...\"`, `version = N`, \
                         `local_only`, `derive(...)`, or `erlang_reply = \"raw\" | \"tagged\"`",
                    ))
                }
            })?;
        }
        *attrs = retained;

        if explicit_async_attr && explicit_local_async_attr {
            return Err(Error::new(
                fn_span,
                "cannot combine #[message(async)] and #[message(local_async)] on the same method",
            ));
        }
        if (explicit_async_attr || explicit_local_async_attr) && !is_async_fn {
            return Err(Error::new(
                fn_span,
                "#[message(async)] and #[message(local_async)] require an `async fn` method",
            ));
        }
        if is_async_fn && !explicit_async_attr && !explicit_local_async_attr && !opts.skip {
            return Err(Error::new(
                fn_span,
                "async handler methods in #[messages] must be explicitly annotated with \
                 #[message(async)] (Tier A Send) or #[message(local_async)] (Tier B Pinned !Send)",
            ));
        }

        Ok(opts)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CtxParamKind {
    None,
    Context,
    ActorCtx,
    AsyncContext,
}

enum ReturnShape {
    Unit,
    Plain(Box<Type>),
    Val(Box<Type>),
    Result { ok: Box<Type>, reject: Box<Type> },
    ReplyOutcome { ok: Box<Type>, reject: Box<Type> },
}

impl ReturnShape {
    fn ok_reject(&self) -> (TokenStream2, TokenStream2) {
        match self {
            Self::Unit => (quote! { () }, quote! { ::taozi::Infallible }),
            Self::Plain(ty) | Self::Val(ty) => (quote! { #ty }, quote! { ::taozi::Infallible }),
            Self::Result { ok, reject } | Self::ReplyOutcome { ok, reject } => {
                (quote! { #ok }, quote! { #reject })
            }
        }
    }

    fn reply_ty(&self) -> TokenStream2 {
        match self {
            Self::Unit => quote! { () },
            Self::Plain(ty) | Self::Val(ty) => quote! { ::taozi::Val<#ty> },
            Self::Result { ok, reject } => quote! { ::core::result::Result<#ok, #reject> },
            Self::ReplyOutcome { ok, reject } => quote! { ::taozi::ReplyOutcome<#ok, #reject> },
        }
    }

    fn is_fallible(&self) -> bool {
        match self {
            Self::Unit | Self::Plain(_) | Self::Val(_) => false,
            Self::Result { reject, .. } | Self::ReplyOutcome { reject, .. } => {
                !matches!(
                    reject.as_ref(),
                    Type::Path(tp) if tp.path.segments.last().is_some_and(|s| s.ident == "Infallible")
                )
            }
        }
    }

    fn wrap_expr(&self, expr: TokenStream2) -> TokenStream2 {
        match self {
            Self::Unit => quote! {
                #expr;
            },
            Self::Plain(_) => quote! {
                ::taozi::Val(#expr)
            },
            Self::Val(_) | Self::Result { .. } | Self::ReplyOutcome { .. } => expr,
        }
    }
}

struct ParsedHandler {
    method_ident: Ident,
    msg_ident: Ident,
    vis: Visibility,
    dispatch: DispatchKind,
    fields: Vec<(Ident, Type)>,
    ctx_kind: CtxParamKind,
    ret_shape: ReturnShape,
    remote_name: Option<LitStr>,
    erlang_tag: Option<LitStr>,
    version: u16,
    local_only: bool,
    erlang_reply_raw: bool,
    extra_derives: Vec<syn::Path>,
    uses_impl_generics: bool,
}

/// Transforms methods in an `impl MyActor` block into strongly-typed message
/// structs, `Message` / `AsyncMessage` / `LocalAsyncMessage` implementations
/// with automatic return-type deduction (no `#[derive(Reply)]` required), and
/// optional closed monomorphic `Envelope` enums (`#[messages(closed)]`).
#[proc_macro_attribute]
pub fn messages(attr: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(attr as MessagesArgs);
    let item_impl = parse_macro_input!(item as ItemImpl);
    match expand_messages(&args, item_impl) {
        Ok(ts) => ts.into(),
        Err(err) => err.into_compile_error().into(),
    }
}

fn snake_to_pascal(raw: &str, span: Span) -> syn::Result<Ident> {
    let stripped = raw.strip_prefix("r#").unwrap_or(raw);
    let mut out = String::with_capacity(stripped.len());
    let mut cap_next = true;
    for ch in stripped.chars() {
        if ch == '_' {
            cap_next = true;
        } else if cap_next {
            out.extend(ch.to_uppercase());
            cap_next = false;
        } else {
            out.push(ch);
        }
    }
    if out.is_empty() {
        return Err(Error::new(
            span,
            "cannot derive message struct name from underscore-only method name; specify `#[message(name = CustomName)]`",
        ));
    }
    syn::parse_str::<Ident>(&out).map_err(|_| {
        Error::new(
            span,
            format!("derived message struct name `{out}` is not a valid Rust identifier; specify `#[message(name = ...)]`"),
        )
    })
}

fn extract_self_type_ident(self_ty: &Type) -> syn::Result<Ident> {
    if let Type::Path(tp) = self_ty
        && let Some(seg) = tp.path.segments.last()
    {
        return Ok(seg.ident.clone());
    }
    Err(Error::new(
        self_ty.span(),
        "#[messages] requires an `impl ActorType { ... }` block with a named path type",
    ))
}

fn detect_ctx_param(ty: &Type) -> CtxParamKind {
    // Only recognize `&mut Context` / `&mut ActorCtx` / `&mut AsyncContext`,
    // never a by-value or shared-ref user type that happens to be named `Context`!
    let Type::Reference(r) = ty else {
        return CtxParamKind::None;
    };
    if r.mutability.is_none() {
        return CtxParamKind::None;
    }
    let Type::Path(tp) = r.elem.as_ref() else {
        return CtxParamKind::None;
    };
    let Some(seg) = tp.path.segments.last() else {
        return CtxParamKind::None;
    };
    match seg.ident.to_string().as_str() {
        "Context" => CtxParamKind::Context,
        "ActorCtx" => CtxParamKind::ActorCtx,
        "AsyncContext" => CtxParamKind::AsyncContext,
        _ => CtxParamKind::None,
    }
}

fn classify_return_type(ret: &ReturnType, self_ty: &Type) -> ReturnShape {
    let ReturnType::Type(_, ty) = ret else {
        return ReturnShape::Unit;
    };
    let resolved = substitute_self_ty(ty.as_ref(), self_ty);
    if let Type::Tuple(tup) = &resolved
        && tup.elems.is_empty()
    {
        return ReturnShape::Unit;
    }
    if let Type::Path(tp) = &resolved
        && let Some(seg) = tp.path.segments.last()
    {
        let name = seg.ident.to_string();
        if name == "ReplyOutcome" && matches!(seg.arguments, PathArguments::None) {
            return ReturnShape::ReplyOutcome {
                ok: Box::new(syn::parse_quote!(())),
                reject: Box::new(syn::parse_quote!(::taozi::Infallible)),
            };
        }
        if (name == "Result" || name == "ReplyOutcome" || name == "Val")
            && let PathArguments::AngleBracketed(ab) = &seg.arguments
        {
            let type_args: Vec<&Type> = ab
                .args
                .iter()
                .filter_map(|arg| match arg {
                    GenericArgument::Type(t) => Some(t),
                    _ => None,
                })
                .collect();
            if name == "Val" && type_args.len() == 1 {
                return ReturnShape::Val(Box::new(type_args[0].clone()));
            }
            if name == "Result" && type_args.len() == 2 {
                return ReturnShape::Result {
                    ok: Box::new(type_args[0].clone()),
                    reject: Box::new(type_args[1].clone()),
                };
            }
            if name == "ReplyOutcome" && !type_args.is_empty() {
                let ok = Box::new(type_args[0].clone());
                let reject = if type_args.len() >= 2 {
                    Box::new(type_args[1].clone())
                } else {
                    Box::new(syn::parse_quote!(::taozi::Infallible))
                };
                return ReturnShape::ReplyOutcome { ok, reject };
            }
        }
    }
    ReturnShape::Plain(Box::new(resolved))
}

fn parse_handler(
    method: &mut ImplItemFn,
    self_ty: &Type,
    impl_generic_names: &HashSet<String>,
) -> syn::Result<Option<ParsedHandler>> {
    let is_async = method.sig.asyncness.is_some();
    let opts = MethodMessageOpts::extract(&mut method.attrs, is_async, method.sig.span())?;
    if opts.skip {
        return Ok(None);
    }

    // Must take `&self` or `&mut self`; skip plain associated helpers (e.g., `pub fn new()`).
    let Some(first_arg) = method.sig.inputs.first() else {
        return Ok(None);
    };
    let FnArg::Receiver(recv) = first_arg else {
        return Ok(None);
    };
    if recv.reference.is_none() {
        return Err(Error::new(
            recv.span(),
            "#[messages] handler methods must take `&self` or `&mut self`, not `self` by value",
        ));
    }

    let mut fields: Vec<(Ident, Type)> = Vec::new();
    let mut ctx_kind = CtxParamKind::None;

    let non_receiver: Vec<&FnArg> = method.sig.inputs.iter().skip(1).collect();
    for (idx, arg) in non_receiver.iter().enumerate() {
        let FnArg::Typed(pat_ty) = arg else {
            continue;
        };
        let is_last = idx + 1 == non_receiver.len();
        if is_last {
            let detected = detect_ctx_param(&pat_ty.ty);
            if detected != CtxParamKind::None {
                ctx_kind = detected;
                continue;
            }
        }
        let Pat::Ident(pat_ident) = pat_ty.pat.as_ref() else {
            return Err(Error::new(
                pat_ty.pat.span(),
                "#[messages] handler parameters must be simple identifiers (e.g. `price: u64`)",
            ));
        };
        let resolved_ty = substitute_self_ty(&pat_ty.ty, self_ty);
        fields.push((pat_ident.ident.clone(), resolved_ty));
    }

    if opts.dispatch == DispatchKind::Sync && ctx_kind == CtxParamKind::AsyncContext {
        return Err(Error::new(
            method.sig.span(),
            "sync handler cannot accept `AsyncContext`; use `Context` or `ActorCtx`, or mark #[message(async)]",
        ));
    }
    if opts.dispatch != DispatchKind::Sync
        && (ctx_kind == CtxParamKind::Context || ctx_kind == CtxParamKind::ActorCtx)
    {
        return Err(Error::new(
            method.sig.span(),
            "async / local_async handlers must accept `&mut AsyncContext<...>` rather than `Context`/`ActorCtx`",
        ));
    }

    let method_ident = method.sig.ident.clone();
    let msg_ident = match opts.custom_name {
        Some(id) => id,
        None => snake_to_pascal(&method_ident.to_string(), method_ident.span())?,
    };

    let uses_impl_generics = fields
        .iter()
        .any(|(_, ty)| type_mentions_any_ident(ty, impl_generic_names));

    // Message handler methods inherently take `&self`/`&mut self` and owned message fields
    // (`M: Send + 'static`), so suppress pedantic Clippy false positives automatically.
    method
        .attrs
        .push(syn::parse_quote!(#[allow(clippy::needless_pass_by_value, clippy::unused_self)]));

    Ok(Some(ParsedHandler {
        method_ident,
        msg_ident,
        vis: method.vis.clone(),
        dispatch: opts.dispatch,
        fields,
        ctx_kind,
        ret_shape: classify_return_type(&method.sig.output, self_ty),
        remote_name: opts.remote_name,
        erlang_tag: opts.erlang_tag,
        version: opts.version,
        local_only: opts.local_only,
        erlang_reply_raw: opts.erlang_reply_raw,
        extra_derives: opts.extra_derives,
        uses_impl_generics,
    }))
}

fn build_dedup_derives(defaults: &[&str], extra: &[syn::Path]) -> (Vec<syn::Path>, bool) {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    let mut has_debug = false;

    for d in defaults {
        let p: syn::Path = syn::parse_str(d).expect("valid default derive path");
        if let Some(last) = path_last_ident_str(&p) {
            if last == "Debug" {
                has_debug = true;
            }
            seen.insert(last);
        }
        out.push(p);
    }

    for p in extra {
        let key = path_last_ident_str(p);
        if key.as_deref() == Some("Debug") {
            has_debug = true;
        }
        if let Some(k) = key {
            if seen.insert(k) {
                out.push(p.clone());
            }
        } else {
            out.push(p.clone());
        }
    }

    (out, has_debug)
}

fn collect_generic_names(generics: &Generics) -> HashSet<String> {
    generics
        .params
        .iter()
        .filter_map(|p| match p {
            GenericParam::Type(tp) => Some(tp.ident.to_string()),
            GenericParam::Const(cp) => Some(cp.ident.to_string()),
            GenericParam::Lifetime(_) => None,
        })
        .collect()
}

#[allow(clippy::too_many_lines)]
fn expand_messages(args: &MessagesArgs, mut item_impl: ItemImpl) -> syn::Result<TokenStream2> {
    if item_impl.trait_.is_some() {
        return Err(Error::new(
            item_impl.impl_token.span(),
            "#[messages] can only be applied to inherent `impl MyActor { ... }` blocks",
        ));
    }

    let actor_ident = extract_self_type_ident(&item_impl.self_ty)?;
    let actor_ty = item_impl.self_ty.clone();
    let impl_generic_names = collect_generic_names(&item_impl.generics);
    let has_impl_generics = !item_impl.generics.params.is_empty();
    let (impl_generics, ty_generics, where_clause) = item_impl.generics.split_for_impl();

    let mut handlers = Vec::new();
    for item in &mut item_impl.items {
        if let ImplItem::Fn(func) = item
            && let Some(h) = parse_handler(func, &actor_ty, &impl_generic_names)?
        {
            handlers.push(h);
        }
    }

    let mut msg_defs = Vec::new();
    let mut trait_impls = Vec::new();
    let mut wire_checks = Vec::new();

    for h in &handlers {
        let vis = &h.vis;
        let msg_ident = &h.msg_ident;
        let method_ident = &h.method_ident;
        let (ok_ty, reject_ty) = h.ret_shape.ok_reject();

        let (msg_def_generics, msg_ty_generics, msg_impl_generics, msg_where) =
            if h.uses_impl_generics {
                (
                    quote! { #impl_generics },
                    quote! { #ty_generics },
                    quote! { #impl_generics },
                    quote! { #where_clause },
                )
            } else {
                (quote! {}, quote! {}, quote! {}, quote! {})
            };

        // 1. Message struct definition (zero forced `Debug` bound on user field types;
        //    deduplicates `extra_derives`, and supplies a zero-bound fallback `Debug`
        //    impl for field-bearing structs unless the user asked for `derive(Debug)`!).
        let mut combined_derives = Vec::new();
        if !((args.remote || args.erlang.enabled()) && h.local_only) {
            combined_derives.extend(args.extra_derives.iter().cloned());
        }
        combined_derives.extend(h.extra_derives.iter().cloned());

        if h.fields.is_empty() {
            let (derives, _) = build_dedup_derives(
                &["Debug", "Clone", "Copy", "PartialEq", "Eq"],
                &combined_derives,
            );
            msg_defs.push(quote! {
                #[derive(#(#derives),*)]
                #vis struct #msg_ident;
            });
        } else {
            let (derives, has_explicit_debug) = build_dedup_derives(&[], &combined_derives);
            let derive_attr = if derives.is_empty() {
                quote! {}
            } else {
                quote! { #[derive(#(#derives),*)] }
            };
            let field_defs = h.fields.iter().map(|(id, ty)| quote! { #vis #id: #ty });
            let fallback_debug = if has_explicit_debug {
                quote! {}
            } else {
                quote! {
                    impl #msg_impl_generics ::core::fmt::Debug for #msg_ident #msg_ty_generics #msg_where {
                        fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                            f.debug_struct(::core::stringify!(#msg_ident)).finish_non_exhaustive()
                        }
                    }
                }
            };
            msg_defs.push(quote! {
                #derive_attr
                #vis struct #msg_ident #msg_def_generics #msg_where {
                    #(#field_defs,)*
                }
                #fallback_debug
            });
        }

        // 2. Wire / Erlang metadata constants, `WireMessage` / `FixedWidthWire` impls,
        //    and compile-time `FixedWidthWire` assertions
        //    (triggered by top-level `remote`/`erlang` OR per-method `#[message(remote = "...")]`!).
        let is_wire =
            (args.remote || args.erlang.enabled() || h.remote_name.is_some()) && !h.local_only;
        let check_fixed_width = (args.remote || h.remote_name.is_some()) && !h.local_only;

        if is_wire {
            let wire_name = h.remote_name.clone().unwrap_or_else(|| {
                let default = format!("{actor_ident}::{method_ident}");
                LitStr::new(&default, method_ident.span())
            });
            let version = h.version;
            let erlang_raw = h.erlang_reply_raw;
            let erlang_tag = h.erlang_tag.clone().unwrap_or_else(|| {
                let raw_name = method_ident.to_string();
                let cleaned = raw_name.strip_prefix("r#").unwrap_or(&raw_name);
                LitStr::new(cleaned, method_ident.span())
            });
            let erlang_arity = h.fields.len();
            let erlang_fallible = h.ret_shape.is_fallible();

            msg_defs.push(quote! {
                impl #msg_impl_generics #msg_ident #msg_ty_generics #msg_where {
                    /// Canonical wire message name for cluster / Erlang routing.
                    pub const WIRE_NAME: &'static str = #wire_name;
                    /// Wire schema version.
                    pub const WIRE_VERSION: u16 = #version;
                    /// Whether Erlang replies omit the `{ok, _}` wrapper.
                    pub const ERLANG_REPLY_RAW: bool = #erlang_raw;
                    /// Canonical Erlang snake_case request tag atom.
                    pub const ERLANG_TAG: &'static str = #erlang_tag;
                    /// Positional Erlang tuple argument count.
                    pub const ERLANG_ARITY: usize = #erlang_arity;
                    /// Whether the handler returns a fallible `Result<Ok, Reject>`.
                    pub const ERLANG_FALLIBLE: bool = #erlang_fallible;
                }

                impl #msg_impl_generics ::taozi::wire::WireMessage for #msg_ident #msg_ty_generics #msg_where {
                    const WIRE_NAME: &'static str = #wire_name;
                    const WIRE_VERSION: u16 = #version;
                    const ERLANG_REPLY_RAW: bool = #erlang_raw;
                    const ERLANG_TAG: &'static str = #erlang_tag;
                    const ERLANG_ARITY: usize = #erlang_arity;
                    const ERLANG_FALLIBLE: bool = #erlang_fallible;
                }
            });

            if check_fixed_width {
                msg_defs.push(quote! {
                    impl #msg_impl_generics ::taozi::wire::FixedWidthWire for #msg_ident #msg_ty_generics #msg_where {}
                });
                for (_, fty) in &h.fields {
                    wire_checks.push(quote! {
                        ::taozi::wire::assert_fixed_width_wire::<#fty>();
                    });
                }
                wire_checks.push(quote! {
                    ::taozi::wire::assert_fixed_width_wire::<#ok_ty>();
                    ::taozi::wire::assert_fixed_width_wire::<#reject_ty>();
                });
            }
        }

        // 3. Message / AsyncMessage / LocalAsyncMessage implementation
        let reply_ty = h.ret_shape.reply_ty();
        let mut call_args: Punctuated<TokenStream2, Token![,]> = Punctuated::new();
        for (id, _) in &h.fields {
            call_args.push(quote! { msg.#id });
        }
        match h.ctx_kind {
            CtxParamKind::None => {}
            CtxParamKind::Context => {
                call_args.push(quote! { __reborrowed_ctx });
            }
            CtxParamKind::AsyncContext => {
                call_args.push(quote! { &mut *__reborrowed_ctx });
            }
            CtxParamKind::ActorCtx => {
                call_args.push(quote! { &mut *ctx });
            }
        }

        let msg_full_ty = quote! { #msg_ident #msg_ty_generics };

        match h.dispatch {
            DispatchKind::Sync => {
                let raw_call = if h.ctx_kind == CtxParamKind::Context {
                    quote! {
                        ctx.__reborrow_compatible(|__reborrowed_ctx| self.#method_ident(#call_args))
                    }
                } else {
                    quote! { self.#method_ident(#call_args) }
                };
                let body = h.ret_shape.wrap_expr(raw_call);
                trait_impls.push(quote! {
                    impl #impl_generics ::taozi::Message<#msg_full_ty> for #actor_ty #where_clause {
                        type Reply = #reply_ty;

                        #[inline]
                        fn handle(
                            &mut self,
                            msg: #msg_full_ty,
                            ctx: &mut ::taozi::Context<'_, Self, Self::Reply>,
                        ) -> Self::Reply {
                            let _ = (&msg, &ctx);
                            #body
                        }
                    }
                });
            }
            DispatchKind::Async => {
                let raw_call = if h.ctx_kind == CtxParamKind::AsyncContext {
                    quote! {{
                        let mut __reborrowed_ctx = ctx.__reborrow_compatible();
                        self.#method_ident(#call_args).await
                    }}
                } else {
                    quote! { self.#method_ident(#call_args).await }
                };
                let body = h.ret_shape.wrap_expr(raw_call);
                trait_impls.push(quote! {
                    impl #impl_generics ::taozi::AsyncMessage<#msg_full_ty> for #actor_ty #where_clause {
                        type Reply = #reply_ty;

                        async fn handle_async(
                            &mut self,
                            msg: #msg_full_ty,
                            ctx: &mut ::taozi::AsyncContext<Self, Self::Reply>,
                        ) -> Self::Reply {
                            let _ = (&msg, &ctx);
                            #body
                        }
                    }
                });
            }
            DispatchKind::LocalAsync => {
                let raw_call = if h.ctx_kind == CtxParamKind::AsyncContext {
                    quote! {{
                        let mut __reborrowed_ctx = ctx.__reborrow_compatible();
                        self.#method_ident(#call_args).await
                    }}
                } else {
                    quote! { self.#method_ident(#call_args).await }
                };
                let body = h.ret_shape.wrap_expr(raw_call);
                trait_impls.push(quote! {
                    impl #impl_generics ::taozi::LocalAsyncMessage<#msg_full_ty> for #actor_ty #where_clause {
                        type Reply = #reply_ty;

                        async fn handle_local_async(
                            &mut self,
                            msg: #msg_full_ty,
                            ctx: &mut ::taozi::AsyncContext<Self, Self::Reply>,
                        ) -> Self::Reply {
                            let _ = (&msg, &ctx);
                            #body
                        }
                    }
                });
            }
        }
    }

    // 4. Optional closed monomorphic enum (`#[messages(closed)]` / `#[messages(envelope = ...)]`)
    let closed_enum_tokens = if args.closed {
        let env_ident = args
            .envelope
            .clone()
            .unwrap_or_else(|| format_ident!("{actor_ident}Envelope"));
        // Pick the broadest visibility among handlers (`pub` > `pub(...)` > inherited).
        let env_vis = handlers
            .iter()
            .max_by_key(|h| visibility_rank(&h.vis))
            .map_or(Visibility::Inherited, |h| h.vis.clone());

        let env_def_generics = if has_impl_generics {
            quote! { #impl_generics }
        } else {
            quote! {}
        };
        let env_ty_generics = if has_impl_generics {
            quote! { #ty_generics }
        } else {
            quote! {}
        };

        let mut variants: Vec<TokenStream2> = handlers
            .iter()
            .map(|h| {
                let v = &h.msg_ident;
                if h.uses_impl_generics {
                    quote! { #v(#v #ty_generics) }
                } else {
                    quote! { #v(#v) }
                }
            })
            .collect();
        if has_impl_generics {
            variants.push(quote! {
                #[doc(hidden)]
                _TaoziPhantom(::core::convert::Infallible, ::core::marker::PhantomData<fn() -> #actor_ty>)
            });
        }

        let async_arms: Vec<TokenStream2> = handlers
            .iter()
            .filter(|h| h.dispatch == DispatchKind::Async)
            .map(|h| {
                let v = &h.msg_ident;
                quote! { Self::#v(_) => true }
            })
            .collect();

        let local_async_arms: Vec<TokenStream2> = handlers
            .iter()
            .filter(|h| h.dispatch == DispatchKind::LocalAsync)
            .map(|h| {
                let v = &h.msg_ident;
                quote! { Self::#v(_) => true }
            })
            .collect();

        let phantom_arm = if has_impl_generics {
            quote! { Self::_TaoziPhantom(never, _) => match never {}, }
        } else {
            quote! {}
        };

        let sync_dispatch_arms = handlers.iter().map(|h| {
            let v = &h.msg_ident;
            let v_ty = if h.uses_impl_generics {
                quote! { #v #ty_generics }
            } else {
                quote! { #v }
            };
            if h.dispatch == DispatchKind::Sync {
                quote! {
                    Self::#v(m) => ::taozi::traits::run_message::<#actor_ty, #v_ty>(m, reply, actor, base),
                }
            } else {
                quote! {
                    Self::#v(_) => ::core::unreachable!("dispatch_sync called on async closed envelope variant"),
                }
            }
        });

        let async_dispatch_arms = handlers.iter().map(|h| {
            let v = &h.msg_ident;
            let v_ty = if h.uses_impl_generics {
                quote! { #v #ty_generics }
            } else {
                quote! { #v }
            };
            if h.dispatch == DispatchKind::Async {
                quote! {
                    Self::#v(m) => ::taozi::traits::run_async_message::<#actor_ty, #v_ty>(m, reply, actor, pid, sender),
                }
            } else {
                quote! {
                    Self::#v(_) => ::core::unreachable!("dispatch_async called on non-async closed envelope variant"),
                }
            }
        });

        let local_async_dispatch_arms = handlers.iter().map(|h| {
            let v = &h.msg_ident;
            let v_ty = if h.uses_impl_generics {
                quote! { #v #ty_generics }
            } else {
                quote! { #v }
            };
            if h.dispatch == DispatchKind::LocalAsync {
                quote! {
                    Self::#v(m) => ::taozi::traits::run_local_async_message::<#actor_ty, #v_ty>(m, reply, actor, pid, sender),
                }
            } else {
                quote! {
                    Self::#v(_) => ::core::unreachable!("dispatch_local_async called on non-local-async closed envelope variant"),
                }
            }
        });

        let undelivered_arms = handlers.iter().map(|h| {
            let v = &h.msg_ident;
            let v_ty = if h.uses_impl_generics {
                quote! { #v #ty_generics }
            } else {
                quote! { #v }
            };
            if h.dispatch == DispatchKind::Sync {
                quote! {
                    Self::#v(m) => <#actor_ty as ::taozi::Message<#v_ty>>::on_undelivered(state, m, reason),
                }
            } else {
                quote! {
                    Self::#v(_) => {}
                }
            }
        });

        let pack_impls = handlers.iter().map(|h| {
            let v = &h.msg_ident;
            let v_ty = if h.uses_impl_generics {
                quote! { #v #ty_generics }
            } else {
                quote! { #v }
            };
            match h.dispatch {
                DispatchKind::Sync => quote! {
                    impl #impl_generics ::taozi::PackEnvelope<#v_ty> for #actor_ty #where_clause {
                        #[inline]
                        fn pack(msg: #v_ty) -> Self::Envelope {
                            #env_ident::#v(msg)
                        }
                    }
                },
                DispatchKind::Async => quote! {
                    impl #impl_generics ::taozi::PackAsyncEnvelope<#v_ty> for #actor_ty #where_clause {
                        #[inline]
                        fn pack_async(msg: #v_ty) -> Self::Envelope {
                            #env_ident::#v(msg)
                        }
                    }
                },
                DispatchKind::LocalAsync => quote! {
                    impl #impl_generics ::taozi::PackLocalAsyncEnvelope<#v_ty> for #actor_ty #where_clause {
                        #[inline]
                        fn pack_local_async(msg: #v_ty) -> Self::Envelope {
                            #env_ident::#v(msg)
                        }
                    }
                },
            }
        });

        let is_async_body = if async_arms.is_empty() {
            quote! { false }
        } else if async_arms.len() == handlers.len() && !has_impl_generics {
            quote! { true }
        } else {
            quote! { match self { #(#async_arms,)* _ => false } }
        };

        let is_local_async_body = if local_async_arms.is_empty() {
            quote! { false }
        } else if local_async_arms.len() == handlers.len() && !has_impl_generics {
            quote! { true }
        } else {
            quote! { match self { #(#local_async_arms,)* _ => false } }
        };

        quote! {
            /// Closed monomorphic mailbox envelope generated by `#[messages(closed)]`
            /// (zero vtable indirection, zero heap boxing).
            #env_vis enum #env_ident #env_def_generics #where_clause {
                #(#variants,)*
            }

            impl #impl_generics ::taozi::Envelope<#actor_ty> for #env_ident #env_ty_generics #where_clause {
                #[inline]
                fn is_async(&self) -> bool {
                    #is_async_body
                }

                #[inline]
                fn is_local_async(&self) -> bool {
                    #is_local_async_body
                }

                #[inline]
                fn dispatch_sync(
                    self,
                    reply: ::core::option::Option<::taozi::RawReplyHandle>,
                    actor: &mut #actor_ty,
                    base: &mut ::taozi::ActorCtx<'_, #actor_ty>,
                ) -> ::core::result::Result<(), <#actor_ty as ::taozi::Actor>::Fault> {
                    match self {
                        #(#sync_dispatch_arms)*
                        #phantom_arm
                    }
                }

                #[inline]
                fn dispatch_async(
                    self,
                    reply: ::core::option::Option<::taozi::RawReplyHandle>,
                    actor: #actor_ty,
                    pid: ::taozi::Pid,
                    sender: ::core::option::Option<::taozi::Addr>,
                ) -> ::taozi::AsyncStepFuture<#actor_ty> {
                    match self {
                        #(#async_dispatch_arms)*
                        #phantom_arm
                    }
                }

                #[inline]
                fn dispatch_local_async(
                    self,
                    reply: ::core::option::Option<::taozi::RawReplyHandle>,
                    actor: #actor_ty,
                    pid: ::taozi::Pid,
                    sender: ::core::option::Option<::taozi::Addr>,
                ) -> ::taozi::LocalAsyncStepFuture<#actor_ty> {
                    match self {
                        #(#local_async_dispatch_arms)*
                        #phantom_arm
                    }
                }

                #[inline]
                fn notify_undelivered(
                    self,
                    state: ::core::option::Option<&mut #actor_ty>,
                    reason: &::taozi::StopReason,
                ) {
                    match self {
                        #(#undelivered_arms)*
                        #phantom_arm
                    }
                }
            }

            #(#pack_impls)*
        }
    } else {
        quote! {}
    };

    let wire_check_block = if wire_checks.is_empty() {
        quote! {}
    } else {
        quote! {
            const _: () = {
                #[allow(dead_code, clippy::extra_unused_type_parameters)]
                fn _taozi_assert_messages_wire #impl_generics () #where_clause {
                    #(#wire_checks)*
                }
            };
        }
    };

    let erlang_export_tokens = if args.erlang.auto_export() {
        let reg_calls = handlers.iter().filter(|h| !h.local_only).map(|h| {
            let v = &h.msg_ident;
            let v_ty = if h.uses_impl_generics {
                quote! { #v #ty_generics }
            } else {
                quote! { #v }
            };
            let fallible = h.ret_shape.is_fallible();
            match (h.dispatch, fallible) {
                (DispatchKind::Sync, false) => quote! { router.register_sync::<#v_ty>(); },
                (DispatchKind::Sync, true) => quote! { router.register_fallible_sync::<#v_ty>(); },
                (DispatchKind::Async, false) => quote! { router.register_async::<#v_ty>(); },
                (DispatchKind::Async, true) => quote! { router.register_fallible_async::<#v_ty>(); },
                (DispatchKind::LocalAsync, false) => {
                    quote! { router.register_local_async::<#v_ty>(); }
                }
                (DispatchKind::LocalAsync, true) => {
                    quote! { router.register_fallible_local_async::<#v_ty>(); }
                }
            }
        });
        quote! {
            impl #impl_generics ::taozi_erlang::ErlangActor for #actor_ty #where_clause {
                fn erlang_schema() -> ::taozi_erlang::ErlangRouter<Self> {
                    let mut router = ::taozi_erlang::ErlangRouter::<Self>::new();
                    #(#reg_calls)*
                    router
                }
            }
        }
    } else {
        quote! {}
    };

    Ok(quote! {
        #item_impl
        #(#msg_defs)*
        #(#trait_impls)*
        #closed_enum_tokens
        #erlang_export_tokens
        #wire_check_block
    })
}
