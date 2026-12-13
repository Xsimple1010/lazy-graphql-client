use std::{fmt, future::Future, pin::Pin, sync::Arc};

use graphql_client::{GraphQLQuery, Response};
use serde_json::{Value, json};

pub use crate::ws::SubscriptionStream;

#[derive(Debug)]
pub enum Error {
    /// Falha de rede/HTTP (inclui status != 2xx e corpo que não decodifica).
    Http(reqwest::Error),
    /// Falha no WebSocket (conexão, handshake, envio/recebimento).
    WebSocket(String),
    /// Mensagem fora do protocolo `graphql-transport-ws` ou payload inválido.
    Protocol(String),
    /// Erros devolvidos pelo servidor GraphQL (campo `errors`), em texto.
    Graphql(String),
    /// Resposta sem `data` e sem `errors`.
    NoData,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Http(e) => write!(f, "erro HTTP: {e}"),
            Error::WebSocket(e) => write!(f, "erro WebSocket: {e}"),
            Error::Protocol(e) => write!(f, "erro de protocolo: {e}"),
            Error::Graphql(e) => write!(f, "erros GraphQL: {e}"),
            Error::NoData => write!(f, "resposta sem data"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Http(e) => Some(e),
            _ => None,
        }
    }
}

impl From<reqwest::Error> for Error {
    fn from(e: reqwest::Error) -> Self {
        Error::Http(e)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

pub type TokenFuture = Pin<Box<dyn Future<Output = Option<String>> + Send>>;
/// Função async chamada a cada requisição para obter o token mais recente.
pub type TokenProvider = Arc<dyn Fn() -> TokenFuture + Send + Sync>;
/// Monta o `payload` do `connection_init` a partir do token atual.
pub type InitPayload = Arc<dyn Fn(Option<&str>) -> Value + Send + Sync>;

fn default_init_payload(token: Option<&str>) -> Value {
    match token {
        Some(t) => json!({ "Authorization": format!("Bearer {t}") }),
        None => json!({}),
    }
}

fn http_to_ws(url: &str) -> String {
    if let Some(rest) = url.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = url.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        url.to_string()
    }
}

pub struct GqlClient {
    http: reqwest::Client,
    url: String,
    ws_url: Option<String>,
    token: Option<TokenProvider>,
    init_payload: InitPayload,
}

impl GqlClient {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            http: reqwest::Client::new(),
            url: url.into(),
            ws_url: None,
            token: None,
            init_payload: Arc::new(default_init_payload),
        }
    }

    /// Token fixo (útil em testes).
    pub fn with_static_token(self, token: impl Into<String>) -> Self {
        let token = token.into();
        self.with_token_provider(move || {
            let t = token.clone();
            async move { Some(t) }
        })
    }

    /// Função async que devolve o token mais recente (ex.: Firebase getIdToken).
    pub fn with_token_provider<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<String>> + Send + 'static,
    {
        self.token = Some(Arc::new(move || Box::pin(f())));
        self
    }

    /// URL do WebSocket das subscriptions. Por padrão deriva da URL HTTP
    /// (`http` -> `ws`, `https` -> `wss`).
    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.ws_url = Some(url.into());
        self
    }

    /// Define o `payload` do `connection_init` (por padrão
    /// `{"Authorization": "Bearer <token>"}`, ou `{}` sem token).
    pub fn with_connection_init<F>(mut self, f: F) -> Self
    where
        F: Fn(Option<&str>) -> Value + Send + Sync + 'static,
    {
        self.init_payload = Arc::new(f);
        self
    }

    async fn current_token(&self) -> Option<String> {
        match &self.token {
            Some(provider) => provider().await,
            None => None,
        }
    }

    pub async fn execute<Q: GraphQLQuery>(&self, vars: Q::Variables) -> Result<Q::ResponseData> {
        let mut req = self.http.post(&self.url).json(&Q::build_query(vars));

        if let Some(t) = self.current_token().await {
            req = req.bearer_auth(t);
        }

        let res: Response<Q::ResponseData> = req.send().await?.error_for_status()?.json().await?;

        if let Some(errs) = res.errors.filter(|e| !e.is_empty()) {
            return Err(Error::Graphql(format!("{errs:?}")));
        }
        res.data.ok_or(Error::NoData)
    }

    /// Abre uma subscription (`graphql-transport-ws`). A conexão e o handshake
    /// acontecem aqui; os eventos chegam pelo stream devolvido. O token é lido
    /// uma vez, na abertura da conexão.
    pub async fn subscribe<Q: GraphQLQuery>(
        &self,
        vars: Q::Variables,
    ) -> Result<SubscriptionStream<Q::ResponseData>>
    where
        Q::ResponseData: Send + 'static,
    {
        let token = self.current_token().await;
        let url = self.ws_url.clone().unwrap_or_else(|| http_to_ws(&self.url));
        let init = (self.init_payload)(token.as_deref());
        let body = serde_json::to_value(Q::build_query(vars))
            .map_err(|e| Error::Protocol(format!("não consegui serializar a query: {e}")))?;
        crate::ws::subscribe(&url, token, init, body).await
    }
}
