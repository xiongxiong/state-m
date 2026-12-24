use macro_tools::{
    Assign, AttributeComponent, AttributePropertyComponent, AttributePropertyOptionalSyn, qt,
    return_syn_err, syn_err,
};
use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{format_ident, quote};
use syn::{
    Attribute, DeriveInput, Expr, Field, FieldsNamed, FieldsUnnamed, Generics, Ident, Index,
    LitBool, LitInt, Type, Visibility,
    parse::{Parse, ParseStream},
    parse_macro_input,
    punctuated::Punctuated,
    spanned::Spanned,
    token::Comma,
};

const STATE_TAG_ARGS: &str = "#[state_tag(generics = <A>, assoc = AssocType, label = \"AssocLabel\", hidden = false, record = true)]";

#[derive(Clone, Debug)]
struct StateTagArgs {
    pub generics: AttributePropertyGenerics,
    pub assoc: AttributePropertyAssoc,
    pub label: AttributePropertyLabel,
    pub hidden: AttributePropertyHidden,
    pub record: AttributePropertyRecord,
}

impl AttributeComponent for StateTagArgs {
    const KEYWORD: &'static str = "state_tag";

    fn from_meta(attr: &syn::Attribute) -> syn::Result<Self> {
        match attr.meta {
            syn::Meta::List(ref meta_list) => syn::parse2::<StateTagArgs>(meta_list.tokens.clone()),
            _ => return_syn_err!(
                attr,
                "Expects an attribute of format `{STATE_TAG_ARGS}`. \nGot: {}",
                qt! { #attr }
            ),
        }
    }
}

impl Parse for StateTagArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let error = |ident: &syn::Ident| -> syn::Error {
            let known = format!(
                "Known entries of attribute {} are: {}[optional], {}, {}[optional], {}[optional], {}[optional].",
                StateTagArgs::KEYWORD,
                AttributePropertyGenericsMarker::KEYWORD,
                AttributePropertyAssocMarker::KEYWORD,
                AttributePropertyLabelMarker::KEYWORD,
                AttributePropertyHiddenMarker::KEYWORD,
                AttributePropertyRecordMarker::KEYWORD,
            );
            syn_err!(
                ident,
                r#"Expects an attribute of format '{STATE_TAG_ARGS}'
                {known}
                But got:
                '{}'"#,
                qt! { #ident }
            )
        };
        let mut opt_generics: Option<AttributePropertyGenerics> = None;
        let mut opt_assoc: Option<AttributePropertyAssoc> = None;
        let mut opt_label: Option<AttributePropertyLabel> = None;
        let mut opt_hidden: Option<AttributePropertyHidden> = None;
        let mut opt_record: Option<AttributePropertyRecord> = None;
        while !input.is_empty() {
            let lookahead = input.lookahead1();
            if lookahead.peek(syn::Ident) {
                let ident: syn::Ident = input.parse()?;
                match ident.to_string().as_str() {
                    AttributePropertyGenerics::KEYWORD => {
                        opt_generics = Some(AttributePropertyGenerics::parse(input)?);
                    }
                    AttributePropertyAssoc::KEYWORD => {
                        opt_assoc = Some(AttributePropertyAssoc::parse(input)?);
                    }
                    AttributePropertyLabel::KEYWORD => {
                        opt_label = Some(AttributePropertyLabel::parse(input)?);
                    }
                    AttributePropertyHidden::KEYWORD => {
                        opt_hidden = Some(AttributePropertyHidden::parse(input)?);
                    }
                    AttributePropertyRecord::KEYWORD => {
                        opt_record = Some(AttributePropertyRecord::parse(input)?);
                    }
                    _ => return Err(error(&ident)),
                }
            } else {
                return Err(lookahead.error());
            }
            // optional trailing comma
            if input.peek(syn::Token![,]) {
                input.parse::<syn::Token![,]>()?;
            }
        }
        Ok(Self {
            generics: opt_generics.unwrap_or_default(),
            assoc: opt_assoc.unwrap_or_default(),
            label: opt_label.unwrap_or_default(),
            hidden: opt_hidden.unwrap_or_default(),
            record: opt_record.unwrap_or_default(),
        })
    }
}

impl<IntoT> Assign<AttributePropertyGenerics, IntoT> for StateTagArgs
where
    IntoT: Into<AttributePropertyGenerics>,
{
    #[inline(always)]
    fn assign(&mut self, component: IntoT) {
        self.generics = component.into()
    }
}

impl<IntoT> Assign<AttributePropertyAssoc, IntoT> for StateTagArgs
where
    IntoT: Into<AttributePropertyAssoc>,
{
    #[inline(always)]
    fn assign(&mut self, component: IntoT) {
        self.assoc = component.into()
    }
}

impl<IntoT> Assign<AttributePropertyHidden, IntoT> for StateTagArgs
where
    IntoT: Into<AttributePropertyHidden>,
{
    #[inline(always)]
    fn assign(&mut self, component: IntoT) {
        self.hidden = component.into()
    }
}

impl<IntoT> Assign<AttributePropertyRecord, IntoT> for StateTagArgs
where
    IntoT: Into<AttributePropertyRecord>,
{
    #[inline(always)]
    fn assign(&mut self, component: IntoT) {
        self.record = component.into()
    }
}

impl<IntoT> Assign<AttributePropertyLabel, IntoT> for StateTagArgs
where
    IntoT: Into<AttributePropertyLabel>,
{
    #[inline(always)]
    fn assign(&mut self, component: IntoT) {
        self.label = component.into()
    }
}

type AttributePropertyGenerics =
    AttributePropertyOptionalSyn<Generics, AttributePropertyGenericsMarker>;

#[derive(Clone, Copy, Debug, Default)]
struct AttributePropertyGenericsMarker;

impl AttributePropertyComponent for AttributePropertyGenericsMarker {
    const KEYWORD: &'static str = "generics";
}

type AttributePropertyAssoc = AttributePropertyOptionalSyn<Type, AttributePropertyAssocMarker>;

#[derive(Clone, Copy, Debug, Default)]
struct AttributePropertyAssocMarker;

impl AttributePropertyComponent for AttributePropertyAssocMarker {
    const KEYWORD: &'static str = "assoc";
}

type AttributePropertyLabel = AttributePropertyOptionalSyn<Expr, AttributePropertyLabelMarker>;

#[derive(Clone, Copy, Debug, Default)]
struct AttributePropertyLabelMarker;

impl AttributePropertyComponent for AttributePropertyLabelMarker {
    const KEYWORD: &'static str = "label";
}

type AttributePropertyHidden = AttributePropertyOptionalSyn<LitBool, AttributePropertyHiddenMarker>;

#[derive(Clone, Copy, Debug, Default)]
struct AttributePropertyHiddenMarker;

impl AttributePropertyComponent for AttributePropertyHiddenMarker {
    const KEYWORD: &'static str = "hidden";
}

type AttributePropertyRecord = AttributePropertyOptionalSyn<LitBool, AttributePropertyRecordMarker>;

#[derive(Clone, Copy, Debug, Default)]
struct AttributePropertyRecordMarker;

impl AttributePropertyComponent for AttributePropertyRecordMarker {
    const KEYWORD: &'static str = "record";
}

/// Locate and parse the `#[state_tag(...)]` attribute.
///
/// `fallback_span` is used when the attribute itself is missing (usually the
/// span of the variant or struct it should be attached to), so that the error
/// points at the user's code instead of the `#[derive(StateTag)]` invocation.
fn state_tag_args(attrs: &[Attribute], fallback_span: Span) -> syn::Result<(StateTagArgs, Span)> {
    let attr = attrs
        .iter()
        .find(|attr| attr.path().is_ident(StateTagArgs::KEYWORD))
        .ok_or_else(|| {
            syn::Error::new(
                fallback_span,
                format!("Attribute `{}` is absent.", StateTagArgs::KEYWORD),
            )
        })?;
    // Errors produced by parsing already carry precise spans inside the
    // attribute (e.g. an unknown property), so propagate them unchanged.
    let args = StateTagArgs::from_meta(attr)?;
    // `attr.span()` falls back to the leading `#` on stable Rust because the
    // tokens cannot be joined; the path (`state_tag`) is the useful anchor.
    Ok((args, attr.path().span()))
}

/// Accumulate errors so that all problems are reported in one compilation pass
/// instead of stopping at the first one.
fn push_error(acc: &mut Option<syn::Error>, e: syn::Error) {
    match acc {
        Some(existing) => existing.combine(e),
        None => *acc = Some(e),
    }
}

fn attrs_except(attrs: &Vec<Attribute>, excepts: Vec<&str>) -> Vec<Attribute> {
    attrs
        .iter()
        .filter(|v| excepts.iter().all(|e| !v.path().is_ident(e)))
        .cloned()
        .collect()
}

fn q_attrs_except(attrs: &Vec<Attribute>, excepts: Vec<&str>) -> TokenStream2 {
    let attrs_n: Vec<_> = attrs_except(attrs, excepts);
    let mut qs: Vec<_> = Vec::new();
    for attr in attrs_n {
        qs.push(quote! { #attr });
    }
    quote! {
        #(#qs)*
    }
}

#[proc_macro_derive(StateTag, attributes(state_tag))]
pub fn state_tag(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    match state_tag_impl(input) {
        Ok(tokens) => tokens.into(),
        // Emits `compile_error!` with the spans recorded in the error, which
        // rustc renders against the user's source instead of the derive.
        Err(e) => e.to_compile_error().into(),
    }
}

fn state_tag_impl(input: DeriveInput) -> syn::Result<TokenStream2> {
    let i_ident = &input.ident;
    let i_vis = &input.vis;
    let i_gene = &input.generics;
    let i_where = match &i_gene.where_clause {
        Some(clause) => quote! {#clause},
        None => quote! {},
    };
    let i_g_idents = i_gene
        .params
        .iter()
        .map(|v| match v {
            syn::GenericParam::Type(type_param) => Some(type_param.ident.clone()),
            _ => None,
        })
        .filter(|v| v.is_some())
        .map(|v| v.unwrap())
        .collect::<Vec<_>>();
    let q_i_g_args = if i_g_idents.len() > 0 {
        let qs = itertools::intersperse(i_g_idents.iter().map(|v| quote! {#v}), quote! {,})
            .collect::<Vec<_>>();
        quote! {
            <#(#qs)*>
        }
    } else {
        quote! {}
    };
    let get_t_g_idents = |fields: &Punctuated<Field, Comma>, genes: AttributePropertyGenerics| {
        let mut idents = fields
            .iter()
            .map(|v| match &v.ty {
                Type::Path(type_path) => type_path.path.segments.last().map(|s| s.ident.clone()),
                _ => None,
            })
            .filter(|v| v.is_some())
            .map(|v| v.unwrap())
            .collect::<Vec<_>>();
        if let Some(g) = genes.internal() {
            let mut g_idents = g
                .params
                .iter()
                .map(|p| match p {
                    syn::GenericParam::Type(type_param) => Some(type_param.ident.clone()),
                    _ => None,
                })
                .filter(|v| v.is_some())
                .map(|v| v.unwrap())
                .collect::<Vec<_>>();
            idents.append(&mut g_idents);
        }
        idents
    };
    let get_q_t_g_args = |idents: &Vec<Ident>| {
        let q_idents = itertools::intersperse(
            idents
                .iter()
                .filter(|v| i_g_idents.contains(v))
                .map(|v| quote! {#v})
                .collect::<Vec<_>>(),
            quote! {,},
        )
        .collect::<Vec<_>>();
        if q_idents.len() > 0 {
            quote! {<#(#q_idents)*>}
        } else {
            quote! {}
        }
    };
    let get_q_t_where = |idents: &Vec<Ident>| match &i_gene.where_clause {
        Some(clause) => {
            let q_pres = itertools::intersperse(
                clause
                    .predicates
                    .iter()
                    .filter(|v| match v {
                        syn::WherePredicate::Type(predicate_type) => {
                            match &predicate_type.bounded_ty {
                                Type::Path(type_path) => type_path
                                    .path
                                    .segments
                                    .last()
                                    .map(|s| idents.contains(&s.ident))
                                    .unwrap_or_default(),
                                _ => false,
                            }
                        }
                        _ => false,
                    })
                    .cloned()
                    .map(|v| quote! { #v }),
                quote! {,},
            )
            .collect::<Vec<_>>();
            if q_pres.len() > 0 {
                quote! {
                    where #(#q_pres)*
                }
            } else {
                quote! {}
            }
        }
        None => quote! {},
    };
    let mut quotes: Vec<_> = Vec::new();
    let mut errors: Option<syn::Error> = None;
    match input.data {
        syn::Data::Enum(data_enum) => {
            for item in &data_enum.variants {
                let v_ident = &item.ident;
                let (args, attr_span) = match state_tag_args(&item.attrs, v_ident.span()) {
                    Ok(args) => args,
                    Err(e) => {
                        push_error(&mut errors, e);
                        continue;
                    }
                };
                let assoc_typ = match args.clone().assoc.internal() {
                    Some(typ) => typ,
                    None => {
                        push_error(
                            &mut errors,
                            syn::Error::new(
                                attr_span,
                                format!(
                                    "Attribute property '{}' is necessary.",
                                    AttributePropertyAssocMarker::KEYWORD
                                ),
                            ),
                        );
                        continue;
                    }
                };
                let q_attrs = q_attrs_except(&item.attrs, vec![StateTagArgs::KEYWORD]);
                let v_fields = &item.fields;
                let t_name = format_ident!("{}{}", i_ident, v_ident, span = v_ident.span());
                let t_name_str = format!("{}{}", i_ident, v_ident);
                let (q, q_t_g_args, q_t_where) = match v_fields {
                    syn::Fields::Named(fields) => {
                        let t_g_idents = get_t_g_idents(&fields.named, args.generics.clone());
                        let q_t_g_args = get_q_t_g_args(&t_g_idents);
                        let q_t_where = get_q_t_where(&t_g_idents);
                        let fields_named_new = FieldsNamed {
                            named: fields
                                .named
                                .iter()
                                .map(|f| {
                                    let field = f.clone();
                                    Field {
                                        vis: Visibility::Public(Default::default()),
                                        ..field
                                    }
                                })
                                .collect(),
                            ..*fields
                        };
                        let q = quote! {
                            #[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
                            #q_attrs #i_vis struct #t_name #q_t_g_args #q_t_where #fields_named_new
                        };
                        (q, q_t_g_args, q_t_where)
                    }
                    syn::Fields::Unnamed(fields) => {
                        let t_g_idents = get_t_g_idents(&fields.unnamed, args.generics.clone());
                        let q_t_g_args = get_q_t_g_args(&t_g_idents);
                        let q_t_where = get_q_t_where(&t_g_idents);
                        let fields_unnamed_new = FieldsUnnamed {
                            unnamed: fields
                                .unnamed
                                .iter()
                                .map(|f| {
                                    let field = f.clone();
                                    Field {
                                        vis: Visibility::Public(Default::default()),
                                        ..field
                                    }
                                })
                                .collect(),
                            ..*fields
                        };
                        let q = quote! {
                            #[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
                            #q_attrs #i_vis struct #t_name #q_t_g_args #fields_unnamed_new #q_t_where;
                        };
                        (q, q_t_g_args, q_t_where)
                    }
                    syn::Fields::Unit => {
                        let (t_g_idents, q_t_g_args, q_t_where, q_t_fields) = {
                            match args.generics.clone().internal() {
                                Some(g) => {
                                    let t_g_idents: Vec<_> = g
                                        .params
                                        .iter()
                                        .map(|p| match p {
                                            syn::GenericParam::Type(type_param) => {
                                                Some(type_param.ident.clone())
                                            }
                                            _ => None,
                                        })
                                        .filter(|v| v.is_some())
                                        .map(|v| v.unwrap())
                                        .collect();
                                    let g_args = itertools::intersperse(
                                        t_g_idents.iter().map(|v| quote! { #v }),
                                        quote! {,},
                                    );
                                    let fields = itertools::intersperse(
                                        t_g_idents
                                            .iter()
                                            .map(|v| quote! { std::marker::PhantomData<#v> }),
                                        quote! {,},
                                    );
                                    (
                                        t_g_idents.clone(),
                                        quote! { <#(#g_args)*> },
                                        get_q_t_where(&t_g_idents),
                                        quote! { (#(#fields)*) },
                                    )
                                }
                                None => (vec![], quote! {}, quote! {}, quote! {}),
                            }
                        };
                        let q = {
                            if t_g_idents.is_empty() {
                                quote! {
                                    #[derive(Clone, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
                                    #q_attrs #i_vis struct #t_name #q_t_g_args #q_t_fields #q_t_where;
                                }
                            } else {
                                let fields = itertools::intersperse(
                                    t_g_idents.iter().map(|_| quote! { Default::default() }),
                                    quote! {,},
                                )
                                .collect::<Vec<_>>();
                                quote! {
                                    #[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
                                    #q_attrs #i_vis struct #t_name #q_t_g_args #q_t_fields #q_t_where;

                                    impl #q_t_g_args std::default::Default for #t_name #q_t_g_args #q_t_where {
                                        fn default() -> Self {
                                            Self(#(#fields)*)
                                        }
                                    }
                                }
                            }
                        };
                        (q, q_t_g_args, q_t_where)
                    }
                };
                quotes.push(q);

                // From
                let q_from_pat = match v_fields {
                    syn::Fields::Named(fields) => {
                        let q_params: Vec<_> = itertools::intersperse(
                            fields.named.iter().map(|field| {
                                let ident = match field.ident {
                                    Some(ref ident) => ident.clone(),
                                    None => panic!("fields should be named"),
                                };
                                quote! {#ident: value.#ident}
                            }),
                            quote! {,},
                        )
                        .collect();
                        quote! {
                            #i_ident::#v_ident{#(#q_params)*}
                        }
                    }
                    syn::Fields::Unnamed(fields) => {
                        let len = fields.unnamed.len();
                        let q_params: Vec<_> = itertools::intersperse(
                            (0..len).map(|i| {
                                let idx = Index::from(i);
                                quote! {value.#idx}
                            }),
                            quote! {,},
                        )
                        .collect();
                        quote! {
                            #i_ident::#v_ident(#(#q_params)*)
                        }
                    }
                    syn::Fields::Unit => quote! {
                        #i_ident::#v_ident
                    },
                };
                let q_from = quote! {
                    impl #q_i_g_args std::convert::From<#t_name #q_t_g_args> for #i_ident #q_i_g_args #i_where {
                        fn from(value: #t_name #q_t_g_args) -> #i_ident #q_i_g_args {
                            #q_from_pat
                        }
                    }
                };
                quotes.push(q_from);

                // TryFrom
                let q_try_from_pat = match v_fields {
                    syn::Fields::Named(fields) => {
                        let q_params: Vec<_> = itertools::intersperse(
                            fields.named.iter().map(|field| {
                                let ident = match field.ident {
                                    Some(ref ident) => ident.clone(),
                                    None => panic!("field should be named"),
                                };
                                quote! {#ident}
                            }),
                            quote! {,},
                        )
                        .collect();
                        quote! {
                            #i_ident::#v_ident{#(#q_params)*}
                        }
                    }
                    syn::Fields::Unnamed(fields) => {
                        let len = fields.unnamed.len();
                        let q_params: Vec<_> = itertools::intersperse(
                            (0..len).map(|i| {
                                let idx = format_ident!("v_{i}");
                                quote! {#idx}
                            }),
                            quote! {,},
                        )
                        .collect();
                        quote! {
                            #i_ident::#v_ident(#(#q_params)*)
                        }
                    }
                    syn::Fields::Unit => quote! {
                        #i_ident::#v_ident
                    },
                };
                let q_try_from_res = match v_fields {
                    syn::Fields::Named(fields) => {
                        let q_params: Vec<_> = itertools::intersperse(
                            fields.named.iter().map(|field| {
                                let ident = match field.ident {
                                    Some(ref ident) => ident.clone(),
                                    None => panic!("field should be named"),
                                };
                                quote! {#ident}
                            }),
                            quote! {,},
                        )
                        .collect();
                        quote! {
                            #t_name{#(#q_params)*}
                        }
                    }
                    syn::Fields::Unnamed(fields) => {
                        let len = fields.unnamed.len();
                        let q_params: Vec<_> = itertools::intersperse(
                            (0..len).map(|i| {
                                let idx = format_ident!("v_{i}");
                                quote! {#idx}
                            }),
                            quote! {,},
                        )
                        .collect();
                        quote! {
                            #t_name(#(#q_params)*)
                        }
                    }
                    syn::Fields::Unit => {
                        if q_t_g_args.is_empty() {
                            quote! {
                                #t_name
                            }
                        } else {
                            quote! {
                                #t_name::default()
                            }
                        }
                    }
                };
                let q_try_from = quote! {
                    impl #q_i_g_args std::convert::TryFrom<#i_ident #q_i_g_args> for #t_name #q_t_g_args #i_where {
                        type Error = &'static str;

                        fn try_from(value: #i_ident #q_i_g_args) -> Result<Self, Self::Error> {
                            match value {
                                #q_try_from_pat => Ok(#q_try_from_res),
                                _ => Err("Unsupported convertion.")
                            }
                        }
                    }
                };
                quotes.push(q_try_from);

                // KvAssoc
                quotes.push(quote! {
                    impl #q_t_g_args KvAssoc for #t_name #q_t_g_args #q_t_where {
                        type Value = #assoc_typ;
                    }
                });

                // IsHidden
                let q_is_hidden = match args.hidden.internal() {
                    Some(lit) => {
                        let hidden = lit.value;
                        quote! {
                            impl #q_t_g_args IsHidden for #t_name #q_t_g_args #q_t_where {
                                const HIDDEN: bool = #hidden;
                            }
                        }
                    }
                    None => {
                        quote! {
                            impl #q_t_g_args IsHidden for #t_name #q_t_g_args #q_t_where {
                                const HIDDEN: bool = false;
                            }
                        }
                    }
                };
                quotes.push(q_is_hidden);

                // IsRecord
                let q_is_record = match args.record.internal() {
                    Some(lit) => {
                        let record = lit.value;
                        quote! {
                            impl #q_t_g_args IsRecord for #t_name #q_t_g_args #q_t_where {
                                const RECORD: bool = #record;
                            }
                        }
                    }
                    None => {
                        quote! {
                            impl #q_t_g_args IsRecord for #t_name #q_t_g_args #q_t_where {
                                const RECORD: bool = true;
                            }
                        }
                    }
                };
                quotes.push(q_is_record);

                // Debug
                let q_debug = match args.label.internal() {
                    Some(expr) => {
                        quote! {
                            impl #q_t_g_args std::fmt::Debug for #t_name #q_t_g_args #q_t_where {
                                fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                                    write!(f, "{}", #expr)
                                }
                            }
                        }
                    }
                    None => {
                        quote! {
                            impl #q_t_g_args std::fmt::Debug for #t_name #q_t_g_args #q_t_where {
                                fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                                    write!(f, "{}", #t_name_str)
                                }
                            }
                        }
                    }
                };
                quotes.push(q_debug);

                // KeyIsTag
                let q_is_tag_pat = match v_fields {
                    syn::Fields::Named(_) => {
                        quote! {
                            #i_ident::#v_ident(_)
                        }
                    }
                    syn::Fields::Unnamed(fields) => {
                        let len = fields.unnamed.len();
                        let qs: Vec<_> = itertools::intersperse(
                            (0..len).map(|_| {
                                quote! {_}
                            }),
                            quote! {,},
                        )
                        .collect();
                        quote! {
                            #i_ident::#v_ident(#(#qs)*)
                        }
                    }
                    syn::Fields::Unit => quote! {
                        #i_ident::#v_ident
                    },
                };
                let q_is_tag = quote! {
                    impl #q_i_g_args KeyIsTag<#t_name #q_t_g_args> for #i_ident #q_i_g_args #i_where {
                        fn predicate(&self) -> bool {
                            match self {
                                #q_is_tag_pat => true,
                                _ => false
                            }
                        }
                    }
                };
                quotes.push(q_is_tag);
            }
        }
        syn::Data::Struct(_) => {
            let (args, attr_span) = state_tag_args(&input.attrs, input.ident.span())?;
            if args.generics.is_some() {
                return Err(syn::Error::new_spanned(
                    &input.ident,
                    "attribute [generics] can only be used on enum variants.",
                ));
            }
            let typ = match args.clone().assoc.internal() {
                Some(typ) => typ,
                None => {
                    return Err(syn::Error::new(
                        attr_span,
                        format!(
                            "Attribute property '{}' is necessary.",
                            AttributePropertyAssocMarker::KEYWORD
                        ),
                    ));
                }
            };
            quotes.push(quote! {
                impl #q_i_g_args KvAssoc for #i_ident #q_i_g_args #i_where {
                    type Value = #typ;
                }

                impl #q_i_g_args IsHidden for #i_ident #q_i_g_args #i_where {
                    const HIDDEN: bool = false;
                }

                impl #q_i_g_args IsRecord for #i_ident #q_i_g_args #i_where {
                    const RECORD: bool = true;
                }

                impl #q_i_g_args KeyIsTag<#i_ident> for #i_ident #q_i_g_args #i_where {
                    fn predicate(&self) -> bool {
                        true
                    }
                }
            });
        }
        _ => {
            return Err(syn::Error::new_spanned(
                &input.ident,
                "StateTag can only be derived for enums and structs.",
            ));
        }
    };
    if let Some(e) = errors {
        return Err(e);
    }
    Ok(quote! {
        #(#quotes)*
    })
}

#[proc_macro]
pub fn influx_reader(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let method_name = format_ident!("influx_reader_{n}");
    let readers: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let name = format_ident!("reader_{}", i);
            quote! {#name: Reader<T>}
        }),
        quote! {,},
    )
    .collect();
    let input_vars: Vec<_> = (0..n)
        .map(|i| {
            let input_name = format_ident!("input_{}", i);
            let reader_name = format_ident!("reader_{}", i);
            quote! {
                let #input_name = #reader_name.producer();
            }
        })
        .collect();
    let upstreams: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let reader_name = format_ident!("reader_{}", i);
            quote! { #reader_name.liveness() }
        }),
        quote! {,},
    )
    .collect();
    let input_subs: Vec<_> = (0..n)
        .map(|i| {
            let rx_name = format_ident!("rx_{}", i);
            let sender_name = format_ident!("sender_{}", i);
            let input_name = format_ident!("input_{}", i);
            quote! {
                let Some(#sender_name) = #input_name.0.upgrade() else {
                    liveness.close();
                    return;
                };
                let mut #rx_name = #sender_name.subscribe();
            }
        })
        .collect();
    let input_starts: Vec<_> = (0..n)
        .map(|i| {
            let input_name = format_ident!("input_{}", i);
            quote! {
                #input_name.1.start();
            }
        })
        .collect();
    let pc_params: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let reader = format_ident!("reader_{}", i);
            quote! {
                #reader
                    .pass_checks
                    .as_ref()
                    .iter()
                    .map(|v| v.clone())
                    .collect::<Vec<_>>()
            }
        }),
        quote! {,},
    )
    .collect();
    let sel_branches: Vec<_> = (0..n)
        .map(|i| {
            let rx_name = format_ident!("rx_{}", i);
            quote! {
                res = #rx_name.recv() => {
                    match res {
                        Ok(s) => {
                            if tx_c.send(s).is_err() {
                                break;
                            }
                        },
                        Err(e) => {
                            match e {
                                RecvError::Closed => break,
                                RecvError::Lagged(n) => {
                                    tracing::warn!("rx_{} | Lagged, skipped {n} messages.", #i)
                                },
                            }
                        },
                    }
                }
            }
        })
        .collect();
    quote! {
        /// Influx of several readers.
        ///
        /// The bridge task starts when the returned reader is first consumed.
        /// Events emitted before that are not replayed.
        pub fn #method_name<T>(
            #(#readers)*, capacity: usize,
        ) -> Reader<T>
        where
            T: AsState,
        {
            let (tx, _) = channel(capacity);
            let tx_c = tx.clone();
            #(#input_vars)*
            let pass_checks: Vec<_> = itertools::concat(vec![
                #(#pc_params)*
            ]);
            let upstreams: Vec<_> = vec![#(#upstreams)*];
            let mut reader = Reader::from_parts(
                capacity,
                tx,
                Arc::new(pass_checks),
                Arc::pin(|| Box::pin(async move { T::default() })),
            );
            reader.set_upstreams_all(upstreams);
            reader.defer_start(move |liveness| {
                if liveness.is_closed() {
                    return;
                }
                // Subscribe to every input before any of them is started.
                #(#input_subs)*
                #(#input_starts)*
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            #(#sel_branches)*
                        }
                    }
                    liveness.close();
                });
            });
            reader
        }
    }
    .into()
}

#[proc_macro]
pub fn watch_sm(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let tag_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let tag_params: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let name = format_ident!("tag_{}", i);
            let typ = format_ident!("T{}", i);
            quote! {
                #name: #typ
            }
        }),
        quote! {,},
    )
    .collect();
    let tag_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ: 'static + Clone + Debug + Into<K> + IsHidden + IsRecord + KvAssoc + Send + Sync,
                #typ::Value: AsState,
            }
        })
        .collect();
    let fn_params_typ: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                (#typ, StateChange<#typ::Value>),
            }
        })
        .collect();
    let vec_tags: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let name = format_ident!("tag_{}", i);
            quote! {
                #name.clone().into()
            }
        }),
        quote! {,},
    )
    .collect();
    let decl_vars: Vec<_> = (0..n)
        .map(|i| {
            let tag_name = format_ident!("tag_{}", i);
            let handle_name = format_ident!("handle_{}", i);
            let rx_name = format_ident!("rx_{}", i);
            let token_name = format_ident!("token_{}", i);
            quote! {
                    let #handle_name = self.get_handle(#tag_name.clone())?;
                    let (mut #rx_name, #token_name) = #handle_name.fanout();
            }
        })
        .collect();
    let all_state_names: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let name = format_ident!("state_{}", i);
            quote! {
                #name
            }
        }),
        quote! {,},
    )
    .collect();
    let calc_all_states = |idx: usize| {
        itertools::intersperse(
            (0..n).map(|i| {
                let tag_name = format_ident!("tag_{}", i);
                if i != idx {
                    let handle_name = format_ident!("handle_{}", i);
                    quote! {
                        (#tag_name.clone(), StateChange::UnChange(#handle_name.state()))
                    }
                } else {
                    quote! {
                        (#tag_name.clone(), StateChange::Change(s_cur, s_old))
                    }
                }
            }),
            quote! {,},
        )
        .collect::<Vec<_>>()
    };
    let sel_tokens: Vec<_> = (0..n)
        .map(|i| {
            let token_name = format_ident!("token_{}", i);
            quote! {
                _ = #token_name.cancelled() => break,
            }
        })
        .collect();
    let sel_recvs: Vec<_> = (0..n)
        .map(|i| {
            let all_states = calc_all_states(i);
            let tag_name = format_ident!("tag_{}", i);
            let rx_name = format_ident!("rx_{}", i);
            quote! {
                r = #rx_name.recv() => {
                    match r {
                        Ok((s_cur, s_old)) => {
                            let mut states = (#(#all_states)*);
                            let (#(#all_state_names)*) = states;
                            if let Err(e) = func(#(#all_state_names)*).await {
                                tracing::error!("{id} | {:?} | error -- {e:?}", #tag_name);
                            }
                        }
                        Err(_) => break,
                    }
                }
            }
        })
        .collect();
    let get_q_method = move |m_name: Ident| {
        quote! {
            pub async fn #m_name<#(#tag_typs)*, F>(&self, #(#tag_params)*, func: F) -> Result<CancellationToken, TagUsageError<K>>
            where
                #(#tag_typ_cons)*
                F: 'static
                    + Fn(
                        #(#fn_params_typ)*
                    ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>
                    + Send,
            {
                let tags: Vec<K> = vec![#(#vec_tags)*];
                if !tags.iter().duplicates().collect::<Vec<_>>().is_empty() {
                    return Err(TagUsageError::DuplicatedTags);
                }
                let id = self.0.clone();
                let cancel_token = CancellationToken::new();
                let cancel_token_c = cancel_token.clone();
                #(#decl_vars)*
                tokio::spawn(async move {
                    tracing::info!("{id} | watch_{} | {tags:?} -- start", #n);
                    loop {
                        tokio::select! {
                            biased;
                            _ = cancel_token_c.cancelled() => break,
                            #(#sel_tokens)*
                            #(#sel_recvs)*
                        }
                    }
                    tracing::info!("{id} | watch_{} | {tags:?} -- close", #n);
                });
                Ok(cancel_token)
            }
        }
    };
    let norm_method = get_q_method(format_ident!("watch_{n}"));
    quote! {
        #norm_method
    }
    .into()
}

#[proc_macro]
pub fn watch_decl(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let tag_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let tag_params: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let name = format_ident!("tag_{}", i);
            let typ = format_ident!("T{}", i);
            quote! {
                #name: #typ
            }
        }),
        quote! {,},
    )
    .collect();
    let tag_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ: 'static + Clone + Debug + Into<Self::K> + IsHidden + IsRecord + KvAssoc + Send + Sync,
                #typ::Value: AsState,
            }
        })
        .collect();
    let fn_params_typ: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                (#typ, StateChange<#typ::Value>),
            }
        })
        .collect();
    let get_q_method = |m_name: Ident| {
        quote! {
            fn #m_name<#(#tag_typs)*, F>(&self, #(#tag_params)*, func: F) -> Pin<Box<dyn Future<Output = Result<CancellationToken, TagUsageError<Self::K>>> + Send>>
            where
                #(#tag_typ_cons)*
                F: 'static
                    + Fn(
                        #(#fn_params_typ)*
                    ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>
                    + Send;
        }
    };
    let norm_method = get_q_method(format_ident!("watch_{n}"));
    quote! {
        /// Watch multiple state readers simultaneously, state events from these readers arrived in queue.
        #norm_method
    }
    .into()
}

#[proc_macro]
pub fn watch_impl(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let tag_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let tag_params: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let name = format_ident!("tag_{}", i);
            let typ = format_ident!("T{}", i);
            quote! {
                #name: #typ
            }
        }),
        quote! {,},
    )
    .collect();
    let tag_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ: 'static + Clone + Debug + Into<Self::K> + IsHidden + IsRecord + KvAssoc + Send + Sync,
                #typ::Value: AsState,
            }
        })
        .collect();
    let fn_params_typ: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                (#typ, StateChange<#typ::Value>),
            }
        })
        .collect();
    let params: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let name = format_ident!("tag_{}", i);
            quote! {
                #name
            }
        }),
        quote! {,},
    )
    .collect();
    let get_q_method = move |m_name: Ident| {
        quote! {
            fn #m_name<#(#tag_typs)*, F>(&self, #(#tag_params)*, func: F) -> Pin<Box<dyn Future<Output = Result<CancellationToken, TagUsageError<Self::K>>> + Send>>
            where
                #(#tag_typ_cons)*
                F: 'static
                    + Fn(
                        #(#fn_params_typ)*
                    ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>
                    + Send,
            {
                let sm = self.state_machine().clone();
                Box::pin(async move {
                    sm.#m_name(#(#params)*, func).await
                })
            }
        }
    };
    let norm_method = get_q_method(format_ident!("watch_{n}"));
    quote! {
        #norm_method
    }
    .into()
}

#[proc_macro]
pub fn merge_reader_sm(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let method_name = format_ident!("merge_reader_{n}");
    let tag_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let tag_params: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let name = format_ident!("tag_{}", i);
            let typ = format_ident!("T{}", i);
            quote! {
                #name: #typ
            }
        }),
        quote! {,},
    )
    .collect();
    let tag_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ: 'static + Clone + Debug + Into<K> + IsHidden + IsRecord + KvAssoc + Send + Sync,
                #typ::Value: AsState,
            }
        })
        .collect();
    let fn_params_typ: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ::Value,
            }
        })
        .collect();
    let vec_tags: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let name = format_ident!("tag_{}", i);
            quote! {
                #name.clone().into()
            }
        }),
        quote! {,},
    )
    .collect();
    let handle_vars: Vec<_> = (0..n)
        .map(|i| {
            let tag_name = format_ident!("tag_{}", i);
            let handle_name = format_ident!("handle_{}", i);
            let weak_name = format_ident!("weak_{}", i);
            quote! {
                let #handle_name = self.get_handle(#tag_name.clone())?;
                let #weak_name = #handle_name.downgrade();
            }
        })
        .collect();
    let upstreams: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let handle_name = format_ident!("handle_{}", i);
            quote! { #handle_name.lifeline() }
        }),
        quote! {,},
    )
    .collect();
    let fanout_vars: Vec<_> = (0..n)
        .map(|i| {
            let handle_name = format_ident!("handle_{}", i);
            let weak_name = format_ident!("weak_{}", i);
            let rx_name = format_ident!("rx_{}", i);
            let token_name = format_ident!("token_{}", i);
            quote! {
                let Some(#handle_name) = ArcHandle::upgrade(&#weak_name) else {
                    liveness.close();
                    return;
                };
                let (mut #rx_name, #token_name) = #handle_name.fanout();
            }
        })
        .collect();
    let chan_decl = {
        quote! {
            let (tx, _) = tokio::sync::broadcast::channel(capacity);
            let tx_c = tx.clone();
        }
    };
    let sel_tokens: Vec<_> = (0..n)
        .map(|i| {
            let token_name = format_ident!("token_{}", i);
            quote! {
                _ = #token_name.cancelled() => break,
            }
        })
        .collect();
    let calc_state_decls = |idx| {
        (0..n)
            .map(|i| {
                let handle_name = format_ident!("handle_{}", i);
                let state_name = format_ident!("state_{}", i);
                if i != idx {
                    quote! {
                        let #state_name = #handle_name.state();
                    }
                } else {
                    quote! {
                        let #state_name = s_cur;
                    }
                }
            })
            .collect::<Vec<_>>()
    };
    let all_state_names: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let state_name = format_ident!("state_{}", i);
            quote! {
                #state_name.value
            }
        }),
        quote! {,},
    )
    .collect();
    let sel_recvs: Vec<_> = (0..n)
        .map(|i| {
            let state_decls = calc_state_decls(i);
            let rx_name = format_ident!("rx_{}", i);
            quote! {
                r = #rx_name.recv() => {
                    match r {
                        Ok((s_cur, _)) => {
                            #(#state_decls)*
                            let value = func(#(#all_state_names)*);
                            let event = StateEvent {
                                state: State {
                                    value,
                                    timestamp: chrono::Utc::now(),
                                },
                                is_touch: false,
                                close_handle: None,
                            };
                            if tx_c.send(event).is_err() {
                                break;
                            }
                        }
                        Err(_) => break,
                    }
                }
            }
        })
        .collect();
    quote! {
        /// Merge multiple state readers into one.
        ///
        /// The bridge task starts when the returned reader is first consumed.
        pub async fn #method_name<#(#tag_typs)*, S, F>(&self, #(#tag_params)*, capacity: usize, func: F) -> Result<Reader<S>, TagUsageError<K>>
        where
            #(#tag_typ_cons)*
            S: AsState,
            F: 'static + Fn(#(#fn_params_typ)*) -> S + Send,
        {
            let tags: Vec<K> = vec![#(#vec_tags)*];
            if !tags.iter().duplicates().collect::<Vec<_>>().is_empty() {
                return Err(TagUsageError::DuplicatedTags);
            }
            let id = self.0.clone();
            #(#handle_vars)*
            #chan_decl
            let upstreams: Vec<_> = vec![#(#upstreams)*];
            let mut reader = Reader::new(capacity, tx, Arc::pin(|| Box::pin(async move { Default::default() })));
            reader.set_upstreams(upstreams);
            reader.defer_start(move |liveness| {
                if liveness.is_closed() {
                    return;
                }
                #(#fanout_vars)*
                tokio::spawn(async move {
                    tracing::info!("{id} | merge_reader_{} | {tags:?} -- start", #n);
                    loop {
                        tokio::select! {
                            biased;
                            #(#sel_tokens)*
                            #(#sel_recvs)*
                        }
                    }
                    liveness.close();
                    tracing::info!("{id} | merge_reader_{} | {tags:?} -- close", #n);
                });
            });
            Ok(reader)
        }
    }.into()
}

#[proc_macro]
pub fn merge_reader_decl(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let method_name = format_ident!("merge_reader_{n}");
    let tag_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let tag_params: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let name = format_ident!("tag_{}", i);
            let typ = format_ident!("T{}", i);
            quote! {
                #name: #typ
            }
        }),
        quote! {,},
    )
    .collect();
    let tag_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ: 'static + Clone + Debug + Into<Self::K> + IsHidden + IsRecord + KvAssoc + Send + Sync,
                #typ::Value: AsState,
            }
        })
        .collect();
    let fn_params_typ: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ::Value,
            }
        })
        .collect();
    quote! {
        /// Merge multiple state readers into one.
        ///
        /// The bridge task starts when the returned reader is first consumed.
        fn #method_name<#(#tag_typs)*, S, F>(&self, #(#tag_params)*, capacity: usize, func: F) -> Pin<Box<dyn Future<Output = Result<Reader<S>, TagUsageError<Self::K>>> + Send>>
        where
            #(#tag_typ_cons)*
            S: AsState,
            F: 'static + Fn(#(#fn_params_typ)*) -> S + Send;
    }.into()
}

#[proc_macro]
pub fn merge_reader_impl(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let method_name = format_ident!("merge_reader_{n}");
    let tag_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let tag_params: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let name = format_ident!("tag_{}", i);
            let typ = format_ident!("T{}", i);
            quote! {
                #name: #typ
            }
        }),
        quote! {,},
    )
    .collect();
    let tag_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ: 'static + Clone + Debug + Into<Self::K> + IsHidden + IsRecord + KvAssoc + Send + Sync,
                #typ::Value: AsState,
            }
        })
        .collect();
    let fn_params_typ: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ::Value,
            }
        })
        .collect();
    let tag_names: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let name = format_ident!("tag_{}", i);
            quote! {
                #name
            }
        }),
        quote! {,},
    )
    .collect();
    quote! {
        fn #method_name<#(#tag_typs)*, S, F>(&self, #(#tag_params)*, capacity: usize, func: F) -> Pin<Box<dyn Future<Output = Result<Reader<S>, TagUsageError<Self::K>>> + Send>>
        where
            #(#tag_typ_cons)*
            S: AsState,
            F: 'static + Fn(#(#fn_params_typ)*) -> S + Send,
            {
                let sm = self.state_machine().clone();
                Box::pin(async move {
                    sm.#method_name(#(#tag_names)*, capacity, func).await
                })
            }
    }.into()
}

#[proc_macro]
pub fn split_reader_sm(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let method_name = format_ident!("split_reader_{n}");
    let state_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("S{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let reader_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("S{}", i);
            quote! {Reader<#typ>}
        }),
        quote! {,},
    )
    .collect();
    let state_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("S{}", i);
            quote! {
                #typ: AsState,
            }
        })
        .collect();
    let decl_vars: Vec<_> = (0..n)
        .map(|i| {
            let tx_name = format_ident!("tx_{}", i);
            let tx_name_c = format_ident!("tx_{}_c", i);
            quote! {
                let (#tx_name, _) = tokio::sync::broadcast::channel(capacity);
                let #tx_name_c = #tx_name.clone();
            }
        })
        .collect();
    let value_names: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let value_name = format_ident!("v_{}", i);
            quote! { #value_name }
        }),
        quote! {,},
    )
    .collect();
    let send_states: Vec<_> = (0..n)
        .map(|i| {
            let value_name = format_ident!("v_{}", i);
            let event_name = format_ident!("e_{}", i);
            let tx_name_c = format_ident!("tx_{}_c", i);
            quote! {
                let #event_name = StateEvent {
                    state: State {
                        value: #value_name,
                        timestamp: s_cur.timestamp.clone(),
                    },
                    is_touch: false,
                    close_handle: None,
                };
                if #tx_name_c.send(#event_name).is_err() {
                    break;
                }
            }
        })
        .collect();
    let reader_names: Vec<_> = (0..n).map(|i| format_ident!("reader_{}", i)).collect();
    let first_reader = &reader_names[0];
    let res_reader_inits: Vec<_> = (0..n)
        .map(|i| {
            let reader_name = &reader_names[i];
            let tx_name = format_ident!("tx_{}", i);
            quote! {
                let mut #reader_name = Reader::new(capacity, #tx_name, Arc::pin(|| Box::pin(async move { Default::default() })));
            }
        })
        .collect::<Vec<_>>();
    let adopt_readers: Vec<_> = (1..n)
        .map(|i| {
            let reader_name = &reader_names[i];
            quote! {
                #reader_name.adopt_pipeline(start_handle.clone(), liveness.clone());
            }
        })
        .collect::<Vec<_>>();
    let res_readers: Vec<_> =
        itertools::intersperse(reader_names.iter().map(|name| quote! { #name }), quote! {,})
            .collect();
    quote!{
        /// Split a state reader into multiple state readers.
        ///
        /// The bridge task starts when one of the returned readers is first
        /// consumed.
        pub async fn #method_name<T, F, #(#state_typs)*>(&self, tag: T, func: F) -> Result<(#(#reader_typs)*), GetHandleError<K>>
        where
            T: 'static + Clone + Debug + Into<K> + IsHidden + IsRecord + KvAssoc + Send + Sync,
            T::Value: AsState,
            F: 'static + Fn(T::Value) -> (#(#state_typs)*) + Send,
            #(#state_typ_cons)*
        {
            let id = self.0.clone();
            let handle = self.get_handle(tag.clone())?;
            let upstream = handle.lifeline();
            let weak_handle = handle.downgrade();
            let capacity = handle.capacity();
            #(#decl_vars)*
            #(#res_reader_inits)*
            let res_typ_name = std::any::type_name::<(#(#reader_typs)*)>();
            #first_reader.set_upstreams(vec![upstream]);
            #first_reader.defer_start(move |liveness| {
                if liveness.is_closed() {
                    return;
                }
                let Some(handle) = ArcHandle::upgrade(&weak_handle) else {
                    liveness.close();
                    return;
                };
                let (mut rx, token) = handle.fanout();
                tokio::spawn(async move {
                    tracing::info!("{id} | split_reader_{} | {tag:?} | {res_typ_name} -- start", #n);
                    loop {
                        tokio::select! {
                            biased;
                            _ = token.cancelled() => break,
                            r = rx.recv() => {
                                match r {
                                    Ok((s_cur, _)) => {
                                        let (#(#value_names)*) = func(s_cur.value);
                                        #(#send_states)*
                                    },
                                    Err(_) => break,
                                }
                            }
                        }
                    }
                    liveness.close();
                    tracing::info!("{id} | split_reader_{} | {tag:?} | {res_typ_name} -- close", #n);
                });
            });
            let start_handle = #first_reader.start_handle();
            let liveness = #first_reader.liveness();
            #(#adopt_readers)*
            Ok((#(#res_readers)*))
        }
    }.into()
}

#[proc_macro]
pub fn split_reader_decl(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let method_name = format_ident!("split_reader_{n}");
    let state_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("S{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let reader_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("S{}", i);
            quote! {Reader<#typ>}
        }),
        quote! {,},
    )
    .collect();
    let state_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("S{}", i);
            quote! {
                #typ: AsState,
            }
        })
        .collect();
    quote!{
        /// Split a state reader into multiple state readers.
        ///
        /// The bridge task starts when one of the returned readers is first
        /// consumed.
        fn #method_name<T, F, #(#state_typs)*>(&self, tag: T, func: F) -> Pin<Box<dyn Future<Output = Result<(#(#reader_typs)*), GetHandleError<Self::K>>> + Send>>
        where
            T: 'static + Clone + Debug + Into<Self::K> + IsHidden + IsRecord + KvAssoc + Send + Sync,
            T::Value: AsState,
            F: 'static + Fn(T::Value) -> (#(#state_typs)*) + Send,
            #(#state_typ_cons)*;
    }.into()
}

#[proc_macro]
pub fn split_reader_impl(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let method_name = format_ident!("split_reader_{n}");
    let state_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("S{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let reader_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("S{}", i);
            quote! {Reader<#typ>}
        }),
        quote! {,},
    )
    .collect();
    let state_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("S{}", i);
            quote! {
                #typ: AsState,
            }
        })
        .collect();
    quote!{
        fn #method_name<T, F, #(#state_typs)*>(&self, tag: T, func: F) -> Pin<Box<dyn Future<Output = Result<(#(#reader_typs)*), GetHandleError<Self::K>>> + Send>>
        where
            T: 'static + Clone + Debug + Into<Self::K> + IsHidden + IsRecord + KvAssoc + Send + Sync,
            T::Value: AsState,
            F: 'static + Fn(T::Value) -> (#(#state_typs)*) + Send,
            #(#state_typ_cons)*
        {
            let sm = self.state_machine().clone();
            Box::pin(async move {
                sm.#method_name(tag, func).await
            })
        }
    }.into()
}

#[proc_macro]
pub fn watch_group_sm(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let method_name_str = format!("watch_group_{n}");
    let method_name = format_ident!("{method_name_str}");
    let tag_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let tag_names: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! { std::any::type_name::<#typ>() }
        }),
        quote! {,},
    )
    .collect();
    let key_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                K: KeyIsTag<#typ>,
            }
        })
        .collect();
    let tag_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ: 'static + Clone + Debug + Eq + std::hash::Hash + Into<K> + IsHidden + IsRecord + KvAssoc + Ord + PartialEq + PartialOrd + Send + Sync + TryFrom<K, Error = &'static str> + Unpin,
                #typ::Value: AsState,
            }
        })
        .collect();
    let func_arg_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                Vec<(#typ, StateChange<#typ::Value>)>
            }
        }),
        quote! {,},
    )
    .collect();
    let all_tag_typ_names: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{i}");
            quote! {
                std::any::type_name::<#typ>().into()
            }
        }),
        quote! {,},
    )
    .collect();
    let decl_vars = (0..n).map(|i| {
        let typ = format_ident!("T{i}");
        let tags = format_ident!("tags_{i}");
        let handles = format_ident!("handles_{i}");
        let stream_map = format_ident!("stream_map_{i}");
        quote! {
            let #tags = self
                .1
                .iter()
                .filter(|v| KeyIsTag::<#typ>::predicate(v.key()))
                .map(|v| #typ::try_from(v.key().clone()).unwrap())
                .sorted()
                .collect::<Vec<_>>();
            if #tags.is_empty() {
                return Err(TagGroupUsageError::NoTagOfTyp(
                    std::any::type_name::<#typ>().into(),
                ));
            }
            let #handles: Vec<_> = #tags
                .iter()
                .map(|t| self.get_handle(t.clone()).unwrap())
                .collect();
            let mut #stream_map: StreamMap<#typ, _> = StreamMap::new();
            for (t, h) in #tags.iter().zip(#handles.iter()) {
                #stream_map.insert((*t).clone(), BroadcastStream::new(h.fanout().0));
            }
        }
    });
    let states_names = itertools::intersperse(
        (0..n).map(|i| {
            let states = format_ident!("states_{i}");
            quote! {#states}
        }),
        quote! {,},
    )
    .collect::<Vec<_>>();
    let states_names_mut = |j: usize| {
        itertools::intersperse(
            (0..n).map(|i| {
                let states = format_ident!("states_{i}");
                if i == j {
                    quote! {mut #states}
                } else {
                    quote! {#states}
                }
            }),
            quote! {,},
        )
        .collect::<Vec<_>>()
    };
    let decl_get_all_states = {
        let decl_states = (0..n).map(|i| {
            let states = format_ident!("states_{i}");
            let tags = format_ident!("tags_{i}");
            let handles = format_ident!("handles_{i}");
            quote! {
                let #states = #tags.iter()
                    .zip(#handles.iter())
                    .map(|(t, h)| ((*t).clone(), StateChange::UnChange(h.state())))
                    .collect::<Vec<_>>();
            }
        });
        quote! {
            let get_all_states = move || {
                #(#decl_states)*
                (#(#states_names)*)
            };
        }
    };
    let sel_branchs = (0..n).map(|i| {
        let stream_map = format_ident!("stream_map_{i}");
        let states = format_ident!("states_{i}");
        let states_names_mut = states_names_mut(i);
        quote! {
            r = #stream_map.next() => {
                match r {
                    Some((t, Ok((s_cur, s_old)))) => {
                        let (#(#states_names_mut)*) = get_all_states();
                        #states = #states.iter().map(|(t_i, c_i)| {
                            if *t_i == t {
                                (t.clone(), StateChange::Change(s_cur.clone(), s_old.clone()))
                            } else {
                                (t_i.clone(), c_i.clone())
                            }
                        }).collect::<Vec<_>>();
                        if let Err(e) = func(#(#states_names)*).await {
                            tracing::error!("{id} | {} | {:?} | error -- {e:?}", #method_name_str, t);
                        }
                    }
                    _ => break
                }
            }
        }
    });
    quote! {
        pub async fn #method_name<#(#tag_typs)*, F>(&self, func: F) -> Result<CancellationToken, TagGroupUsageError<K>>
        where
            #(#key_typ_cons)*
            #(#tag_typ_cons)*
            F: 'static
                + Fn(
                    #(#func_arg_typs)*,
                ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>
                + Send,
        {
            let all_tag_typ_names: Vec<String> = vec![#(#all_tag_typ_names)*];
            if !all_tag_typ_names.iter().duplicates().collect::<Vec<_>>().is_empty() {
                return Err(TagGroupUsageError::DuplicatedTagTyps.into());
            }
            #(#decl_vars)*
            #decl_get_all_states
            let id = self.0.clone();
            let cancel_token = CancellationToken::new();
            let cancel_token_c = cancel_token.clone();
            tokio::spawn(async move {
                tracing::info!("{id} | {} | {:?} -- start", #method_name_str, (#(#tag_names)*));
                loop {
                    tokio::select! {
                        biased;
                        _ = cancel_token_c.cancelled() => break,
                        #(#sel_branchs)*
                    }
                }
                tracing::info!("{id} | {} | {:?} -- start", #method_name_str, (#(#tag_names)*));
            });
            Ok(cancel_token)
        }
    }
    .into()
}

#[proc_macro]
pub fn watch_group_decl(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let method_name_str = format!("watch_group_{n}");
    let method_name = format_ident!("{method_name_str}");
    let tag_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let key_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                Self::K: KeyIsTag<#typ>,
            }
        })
        .collect();
    let tag_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ: 'static + Clone + Debug + Eq + std::hash::Hash + Into<Self::K> + IsHidden + IsRecord + KvAssoc + Ord + PartialEq + PartialOrd + Send + Sync + TryFrom<Self::K, Error = &'static str> + Unpin,
                #typ::Value: AsState,
            }
        })
        .collect();
    let func_arg_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                Vec<(#typ, StateChange<#typ::Value>)>
            }
        }),
        quote! {,},
    )
    .collect();
    quote! {
        /// Watch states of tags in the dimension of tag type.
        /// * `func` - how to respond to state change events of tags of the same tag type.
        fn #method_name<#(#tag_typs)*, F>(&self, func: F) -> Pin<Box<dyn Future<Output = Result<CancellationToken, TagGroupUsageError<Self::K>>> + Send>>
        where
            #(#key_typ_cons)*
            #(#tag_typ_cons)*
            F: 'static
                + Fn(
                    #(#func_arg_typs)*,
                ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>
                + Send;
    }
    .into()
}

#[proc_macro]
pub fn watch_group_impl(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let method_name_str = format!("watch_group_{n}");
    let method_name = format_ident!("{method_name_str}");
    let tag_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let key_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                Self::K: KeyIsTag<#typ>,
            }
        })
        .collect();
    let tag_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ: 'static + Clone + Debug + Eq + std::hash::Hash + Into<Self::K> + IsHidden + IsRecord + KvAssoc + Ord + PartialEq + PartialOrd + Send + Sync + TryFrom<Self::K, Error = &'static str> + Unpin,
                #typ::Value: AsState,
            }
        })
        .collect();
    let func_arg_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                Vec<(#typ, StateChange<#typ::Value>)>
            }
        }),
        quote! {,},
    )
    .collect();
    quote! {
        fn #method_name<#(#tag_typs)*, F>(&self, func: F) -> Pin<Box<dyn Future<Output = Result<CancellationToken, TagGroupUsageError<Self::K>>> + Send>>
        where
            #(#key_typ_cons)*
            #(#tag_typ_cons)*
            F: 'static
                + Fn(
                    #(#func_arg_typs)*,
                ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>
                + Send,
        {
            let sm = self.state_machine().clone();
            Box::pin(async move {
                sm.#method_name::<#(#tag_typs)*, _>(func).await
            })
        }
    }
    .into()
}

#[proc_macro]
pub fn merge_group_sm(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    let method_name_str = format!("merge_group_{n}");
    let method_name = format_ident!("{method_name_str}");
    let tag_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let key_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                K: KeyIsTag<#typ>,
            }
        })
        .collect();
    let tag_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ: 'static + Clone + Debug + Eq + std::hash::Hash + Into<K> + IsHidden + IsRecord + KvAssoc + PartialEq + Send + Sync + TryFrom<K, Error = &'static str> + Unpin,
                #typ::Value: AsState,
            }
        })
        .collect();
    let func_arg_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                Vec<(#typ, #typ::Value)>
            }
        }),
        quote! {,},
    )
    .collect();
    let all_tag_typ_names: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{i}");
            quote! {
                std::any::type_name::<#typ>().into()
            }
        }),
        quote! {,},
    )
    .collect();
    let decl_vars = (0..n).map(|i| {
        let typ = format_ident!("T{i}");
        let tags = format_ident!("tags_{i}");
        let handles = format_ident!("handles_{i}");
        let weaks = format_ident!("weaks_{i}");
        let caches = format_ident!("caches_{i}");
        quote! {
            let #tags = self
                .1
                .iter()
                .filter(|v| KeyIsTag::<#typ>::predicate(v.key()))
                .map(|v| #typ::try_from(v.key().clone()).unwrap())
                .collect::<Vec<_>>();
            if #tags.is_empty() {
                return Err(TagGroupUsageError::NoTagOfTyp(
                    std::any::type_name::<#typ>().into(),
                ));
            }
            let #handles: Vec<_> = #tags
                .iter()
                .map(|t| self.get_handle(t.clone()).unwrap())
                .collect();
            let #weaks: Vec<_> = #handles.iter().map(|h| h.downgrade()).collect();
            let #caches: Vec<_> = #handles.iter().map(|h| h.cache_r()).collect();
        }
    });
    let upgrade_inits = (0..n).map(|i| {
        let handles = format_ident!("handles_{i}");
        let weaks = format_ident!("weaks_{i}");
        quote! {
            let mut #handles = Vec::with_capacity(#weaks.len());
            for weak in &#weaks {
                match ArcHandle::upgrade(weak) {
                    Some(h) => #handles.push(h),
                    None => {
                        liveness.close();
                        return;
                    }
                }
            }
        }
    });
    let stream_map_inits = (0..n).map(|i| {
        let tags = format_ident!("tags_{i}");
        let handles = format_ident!("handles_{i}");
        let stream_map = format_ident!("stream_map_{i}");
        quote! {
            let mut #stream_map = group_streams(&#tags, &#handles);
        }
    });
    let upstream_inits = (0..n).map(|i| {
        let handles = format_ident!("handles_{i}");
        quote! {
            upstreams.extend(#handles.iter().map(|h| h.lifeline()));
        }
    });
    let states_names = itertools::intersperse(
        (0..n).map(|i| {
            let states = format_ident!("states_{i}");
            quote! {#states}
        }),
        quote! {,},
    )
    .collect::<Vec<_>>();
    let decl_get_all_states = {
        let decl_states = (0..n).map(|i| {
            let states = format_ident!("states_{i}");
            let tags = format_ident!("tags_{i}");
            let caches = format_ident!("caches_{i}");
            quote! {
                let #states = #tags.iter()
                    .zip(#caches.iter())
                    .map(|(t, c)| ((*t).clone(), c.read().unwrap().value.clone()))
                    .collect::<Vec<_>>();
            }
        });
        quote! {
            let get_all_states = move || {
                #(#decl_states)*
                (#(#states_names)*)
            };
        }
    };
    let sel_branchs = (0..n).map(|i| {
        let stream_map = format_ident!("stream_map_{i}");
        quote! {
            r = #stream_map.next() => {
                match r {
                    Some((j, Ok(_))) => {
                        let (#(#states_names)*) = get_all_states();
                        let value = func(#(#states_names)*);
                        let event = StateEvent {
                            state: State {
                                value,
                                timestamp: chrono::Utc::now(),
                            },
                            is_touch: false,
                            close_handle: None,
                        };
                        if tx_c.send(event).is_err() {
                            break;
                        }
                    }
                    _ => break
                }
            }
        }
    });
    quote! {
        /// Merge states of tags in the dimension of tag type.
        ///
        /// The bridge task starts when the returned reader is first consumed.
        /// Events emitted before that are not replayed.
        pub async fn #method_name<#(#tag_typs)*, S, F>(&self, capacity: usize, func: F) -> Result<Reader<S>, TagGroupUsageError<K>>
        where
            #(#key_typ_cons)*
            #(#tag_typ_cons)*
            S: AsState,
            F: 'static + Fn(#(#func_arg_typs)*) -> S + Send,
        {
            let all_tag_typ_names: Vec<String> = vec![#(#all_tag_typ_names)*];
            if !all_tag_typ_names.iter().duplicates().collect::<Vec<_>>().is_empty() {
                return Err(TagGroupUsageError::DuplicatedTagTyps.into());
            }
            #(#decl_vars)*
            let mut upstreams: Vec<_> = Vec::new();
            #(#upstream_inits)*
            let id = self.0.clone();
            let (tx, _) = tokio::sync::broadcast::channel(capacity);
            let tx_c = tx.clone();
            let mut reader = Reader::new(capacity, tx, Arc::pin(|| Box::pin(async move { Default::default() })));
            reader.set_upstreams_all(upstreams);
            reader.defer_start(move |liveness| {
                if liveness.is_closed() {
                    return;
                }
                #(#upgrade_inits)*
                #(#stream_map_inits)*
                #decl_get_all_states
                tokio::spawn(async move {
                    tracing::info!("{id} | {} -- start", #method_name_str);
                    loop {
                        tokio::select! {
                            #(#sel_branchs)*
                        }
                    }
                    liveness.close();
                    tracing::info!("{id} | {} -- close", #method_name_str);
                });
            });
            Ok(reader)
        }
    }
    .into()
}

#[proc_macro]
pub fn merge_group_decl(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let method_name_str = format!("merge_group_{n}");
    let method_name = format_ident!("{method_name_str}");
    let tag_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let key_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                Self::K: KeyIsTag<#typ>,
            }
        })
        .collect();
    let tag_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ: 'static + Clone + Debug + Eq + std::hash::Hash + Into<Self::K> + IsHidden + IsRecord + KvAssoc + PartialEq + Send + Sync + TryFrom<Self::K, Error = &'static str> + Unpin,
                #typ::Value: AsState,
            }
        })
        .collect();
    let func_arg_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                Vec<(#typ, #typ::Value)>
            }
        }),
        quote! {,},
    )
    .collect();
    quote! {
        /// Merge states of tags in the dimension of tag type.
        ///
        /// The bridge task starts when the returned reader is first consumed.
        /// * `capacity` - the capacity of new state channel.
        /// * `func` - how to merge states of tags of the same tag type.
        fn #method_name<#(#tag_typs)*, S, F>(&self, capacity: usize, func: F) -> Pin<Box<dyn Future<Output = Result<Reader<S>, TagGroupUsageError<Self::K>>> + Send>>
        where
            #(#key_typ_cons)*
            #(#tag_typ_cons)*
            S: AsState,
            F: 'static + Fn(#(#func_arg_typs)*) -> S + Send;
    }
    .into()
}

#[proc_macro]
pub fn merge_group_impl(input: TokenStream) -> TokenStream {
    let lit_n = parse_macro_input!(input as LitInt);
    let n = lit_n
        .base10_parse::<usize>()
        .expect("Input can only be a number of type [usize].");
    assert!(n > 1, "Input number should be greater than 1.");
    let method_name_str = format!("merge_group_{n}");
    let method_name = format_ident!("{method_name_str}");
    let tag_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {#typ}
        }),
        quote! {,},
    )
    .collect();
    let key_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                Self::K: KeyIsTag<#typ>,
            }
        })
        .collect();
    let tag_typ_cons: Vec<_> = (0..n)
        .map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                #typ: 'static + Clone + Debug + Eq + std::hash::Hash + Into<Self::K> + IsHidden + IsRecord + KvAssoc + PartialEq + Send + Sync + TryFrom<Self::K, Error = &'static str> + Unpin,
                #typ::Value: AsState,
            }
        })
        .collect();
    let func_arg_typs: Vec<_> = itertools::intersperse(
        (0..n).map(|i| {
            let typ = format_ident!("T{}", i);
            quote! {
                Vec<(#typ, #typ::Value)>
            }
        }),
        quote! {,},
    )
    .collect();
    quote! {
        fn #method_name<#(#tag_typs)*, S, F>(&self, capacity: usize, func: F) -> Pin<Box<dyn Future<Output = Result<Reader<S>, TagGroupUsageError<Self::K>>> + Send>>
        where
            #(#key_typ_cons)*
            #(#tag_typ_cons)*
            S: AsState,
            F: 'static + Fn(#(#func_arg_typs)*) -> S + Send
        {
            let sm = self.state_machine().clone();
            Box::pin(async move {
                sm.#method_name(capacity, func).await
            })
        }
    }
    .into()
}
