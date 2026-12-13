use proc_macro::TokenStream;
use quote::{format_ident, quote};
use std::{
    env, fs, io,
    path::{Path, PathBuf},
};
use syn::{
    LitStr, Token,
    parse::{Parse, ParseStream},
    parse_macro_input,
};

struct Args {
    dir: LitStr,
    schema: Option<LitStr>,
}

impl Parse for Args {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let dir = input.parse()?;
        let schema = if input.peek(Token![,]) {
            input.parse::<Token![,]>()?;
            if input.is_empty() {
                None
            } else {
                Some(input.parse()?)
            }
        } else {
            None
        };
        // vírgula final opcional
        if input.peek(Token![,]) {
            input.parse::<Token![,]>()?;
        }
        Ok(Self { dir, schema })
    }
}

/// Lê todos os `*.graphql` de um diretório e gera, para cada arquivo, a struct
/// da operação (derive do `graphql_client`) e uma função async com o nome do
/// arquivo, que usa `::lazy_graphql_client::client::GqlClient`.
///
/// Os caminhos são relativos ao `CARGO_MANIFEST_DIR` do crate que chama a macro.
///
/// ```ignore
/// gql_operations!("graphql/queries");
/// gql_operations!("graphql/queries", "graphql/schema.graphql");
/// ```
///
/// Convenção: `find_machines.graphql` contém `query FindMachines`, e gera a
/// struct `FindMachines`, o módulo `find_machines` e a função `find_machines`.
#[proc_macro]
pub fn gql_operations(input: TokenStream) -> TokenStream {
    let args = parse_macro_input!(input as Args);
    match expand(args) {
        Ok(ts) => ts.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

fn expand(args: Args) -> syn::Result<proc_macro2::TokenStream> {
    let root = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let schema = args
        .schema
        .as_ref()
        .map(|s| s.value())
        .unwrap_or_else(|| "graphql/schema.graphql".to_string());
    let span = args.dir.span();

    let mut files = Vec::new();
    collect(&root.join(args.dir.value()), &mut files).map_err(|e| {
        syn::Error::new(
            span,
            format!("não consegui ler o diretório `{}`: {e}", args.dir.value()),
        )
    })?;
    files.sort();

    let schema_abs = root.join(&schema).to_string_lossy().into_owned();
    let mut out = quote! {
        // faz o rustc recompilar quando o schema mudar
        const _: &str = include_str!(#schema_abs);

        // scalars prontos; um `type` local com o mesmo nome tem prioridade
        #[allow(unused_imports)]
        pub use ::lazy_graphql_client::scalars::*;
    };

    for path in files {
        if path.file_name().is_some_and(|n| n == "schema.graphql") {
            continue;
        }
        let stem = path.file_stem().unwrap().to_string_lossy().into_owned();
        let pascal = to_pascal(&stem);

        let src = fs::read_to_string(&path)
            .map_err(|e| syn::Error::new(span, format!("{}: {e}", path.display())))?;

        let kind = match operation_name(&src) {
            Some((kind, op)) if op == pascal => kind,
            Some((_, op)) => {
                return Err(syn::Error::new(
                    span,
                    format!(
                        "{}: a operação se chama `{op}`, mas pelo nome do arquivo deveria ser `{pascal}`",
                        path.display()
                    ),
                ));
            }
            None => {
                return Err(syn::Error::new(
                    span,
                    format!(
                        "{}: nenhuma query/mutation/subscription nomeada",
                        path.display()
                    ),
                ));
            }
        };

        let rel = path
            .strip_prefix(&root)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        let abs = path.to_string_lossy().into_owned();
        let op = format_ident!("{}", pascal);
        let name = format_ident!("{}", stem);

        let func = if kind == "subscription" {
            quote! {
                pub async fn #name(
                    client: &::lazy_graphql_client::client::GqlClient,
                    vars: #name::Variables,
                ) -> ::lazy_graphql_client::client::Result<
                    ::lazy_graphql_client::client::SubscriptionStream<#name::ResponseData>,
                > {
                    client.subscribe::<#op>(vars).await
                }
            }
        } else {
            quote! {
                pub async fn #name(
                    client: &::lazy_graphql_client::client::GqlClient,
                    vars: #name::Variables,
                ) -> ::lazy_graphql_client::client::Result<#name::ResponseData> {
                    client.execute::<#op>(vars).await
                }
            }
        };

        out.extend(quote! {
            // faz o rustc recompilar quando este .graphql mudar
            const _: &str = include_str!(#abs);

            #[derive(::graphql_client::GraphQLQuery)]
            #[graphql(
                schema_path = #schema,
                query_path = #rel,
                response_derives = "Debug, Clone"
            )]
            pub struct #op;

            #func
        });
    }

    Ok(out)
}

fn collect(dir: &Path, files: &mut Vec<PathBuf>) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            collect(&path, files)?;
        } else if path.extension().is_some_and(|e| e == "graphql") {
            files.push(path);
        }
    }
    Ok(())
}

fn to_pascal(s: &str) -> String {
    s.split('_')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let mut c = p.chars();
            c.next()
                .map(|f| f.to_uppercase().collect::<String>() + c.as_str())
                .unwrap_or_default()
        })
        .collect()
}

/// Devolve (palavra-chave, nome) da primeira operação nomeada do arquivo.
fn operation_name(src: &str) -> Option<(&'static str, String)> {
    for line in src.lines() {
        let line = line.trim();
        for kw in ["query", "mutation", "subscription"] {
            if let Some(rest) = line.strip_prefix(kw) {
                if rest.starts_with(char::is_whitespace) {
                    let name: String = rest
                        .trim_start()
                        .chars()
                        .take_while(|c| c.is_alphanumeric() || *c == '_')
                        .collect();
                    if !name.is_empty() {
                        return Some((kw, name));
                    }
                }
            }
        }
    }
    None
}
