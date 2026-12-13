//! Transporte de subscriptions via WebSocket, protocolo `graphql-transport-ws`.

use std::{pin::Pin, time::Duration};

use futures_util::{stream, SinkExt, Stream, StreamExt};
use graphql_client::Response;
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{
        client::IntoClientRequest,
        http::{
            header::{AUTHORIZATION, SEC_WEBSOCKET_PROTOCOL},
            HeaderValue,
        },
        Message,
    },
    MaybeTlsStream, WebSocketStream,
};

use crate::client::{Error, Result};

type Ws = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Stream de eventos de uma subscription. Cada item é um evento (ou um erro).
pub type SubscriptionStream<T> = Pin<Box<dyn Stream<Item = Result<T>> + Send>>;

const SUBPROTOCOL: &str = "graphql-transport-ws";
const ACK_TIMEOUT: Duration = Duration::from_secs(10);

fn ws_err(e: impl std::fmt::Display) -> Error {
    Error::WebSocket(e.to_string())
}

async fn send(ws: &mut Ws, v: Value) -> Result<()> {
    ws.send(Message::text(v.to_string())).await.map_err(ws_err)
}

pub(crate) async fn subscribe<T>(
    url: &str,
    token: Option<String>,
    init_payload: Value,
    body: Value,
) -> Result<SubscriptionStream<T>>
where
    T: DeserializeOwned + Send + 'static,
{
    let mut req = url.into_client_request().map_err(ws_err)?;
    req.headers_mut()
        .insert(SEC_WEBSOCKET_PROTOCOL, HeaderValue::from_static(SUBPROTOCOL));
    if let Some(t) = &token {
        if let Ok(v) = HeaderValue::from_str(&format!("Bearer {t}")) {
            req.headers_mut().insert(AUTHORIZATION, v);
        }
    }

    let (mut ws, _) = connect_async(req).await.map_err(ws_err)?;

    send(&mut ws, json!({ "type": "connection_init", "payload": init_payload })).await?;
    tokio::time::timeout(ACK_TIMEOUT, wait_ack(&mut ws))
        .await
        .map_err(|_| Error::Protocol("timeout aguardando connection_ack".into()))??;

    let id = "1".to_string();
    send(&mut ws, json!({ "id": id, "type": "subscribe", "payload": body })).await?;

    Ok(into_stream(ws, id))
}

async fn wait_ack(ws: &mut Ws) -> Result<()> {
    loop {
        match ws.next().await {
            None => return Err(Error::Protocol("conexão fechada antes do connection_ack".into())),
            Some(Err(e)) => return Err(ws_err(e)),
            Some(Ok(Message::Text(t))) => {
                let v: Value = serde_json::from_str(t.as_str())
                    .map_err(|e| Error::Protocol(format!("mensagem inválida: {e}")))?;
                match v["type"].as_str() {
                    Some("connection_ack") => return Ok(()),
                    Some("ping") => send(ws, json!({ "type": "pong" })).await?,
                    _ => {}
                }
            }
            Some(Ok(Message::Ping(p))) => ws.send(Message::Pong(p)).await.map_err(ws_err)?,
            Some(Ok(Message::Close(f))) => {
                return Err(Error::Protocol(format!("servidor fechou a conexão: {f:?}")))
            }
            Some(Ok(_)) => {}
        }
    }
}

enum Step<T> {
    /// Evento entregue; a subscription continua.
    Item(Result<T>),
    /// Último item (erro fatal); depois dele o stream termina.
    Last(Result<T>),
    /// Fim normal (`complete` ou conexão fechada).
    End,
}

fn into_stream<T>(ws: Ws, id: String) -> SubscriptionStream<T>
where
    T: DeserializeOwned + Send + 'static,
{
    Box::pin(stream::unfold(Some((ws, id)), |state| async move {
        let (mut ws, id) = state?;
        match next_item::<T>(&mut ws, &id).await {
            Step::Item(r) => Some((r, Some((ws, id)))),
            Step::Last(r) => Some((r, None)),
            Step::End => None,
        }
    }))
}

async fn next_item<T: DeserializeOwned>(ws: &mut Ws, id: &str) -> Step<T> {
    loop {
        let text = match ws.next().await {
            None => return Step::End,
            Some(Err(e)) => return Step::Last(Err(ws_err(e))),
            Some(Ok(Message::Text(t))) => t,
            Some(Ok(Message::Ping(p))) => {
                if let Err(e) = ws.send(Message::Pong(p)).await {
                    return Step::Last(Err(ws_err(e)));
                }
                continue;
            }
            Some(Ok(Message::Close(_))) => return Step::End,
            Some(Ok(_)) => continue,
        };

        let mut v: Value = match serde_json::from_str(text.as_str()) {
            Ok(v) => v,
            Err(e) => return Step::Item(Err(Error::Protocol(format!("mensagem inválida: {e}")))),
        };

        match v["type"].as_str() {
            Some("ping") => {
                if let Err(e) = send(ws, json!({ "type": "pong" })).await {
                    return Step::Last(Err(e));
                }
            }
            Some("next") if v["id"] == id => {
                let resp: Response<T> = match serde_json::from_value(v["payload"].take()) {
                    Ok(r) => r,
                    Err(e) => {
                        return Step::Item(Err(Error::Protocol(format!("payload inválido: {e}"))))
                    }
                };
                if let Some(errs) = resp.errors.filter(|e| !e.is_empty()) {
                    return Step::Item(Err(Error::Graphql(format!("{errs:?}"))));
                }
                return Step::Item(resp.data.ok_or(Error::NoData));
            }
            Some("error") if v["id"] == id => {
                return Step::Last(Err(Error::Graphql(v["payload"].to_string())));
            }
            Some("complete") if v["id"] == id => return Step::End,
            _ => {}
        }
    }
}
