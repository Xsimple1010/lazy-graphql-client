//! Parte do protocolo `graphql-transport-ws` que não depende do transporte
//! (tungstenite no nativo, `WebSocket` do navegador no wasm).

use std::time::Duration;

use graphql_client::Response;
use serde::de::DeserializeOwned;
use serde_json::{json, Value};

use crate::client::{Error, Result};

pub(crate) const SUBPROTOCOL: &str = "graphql-transport-ws";
pub(crate) const ACK_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const ACK_TIMEOUT_MSG: &str = "timeout aguardando connection_ack";

pub(crate) fn ws_err(e: impl std::fmt::Display) -> Error {
    Error::WebSocket(e.to_string())
}

pub(crate) fn init_message(payload: Value) -> Value {
    json!({ "type": "connection_init", "payload": payload })
}

pub(crate) fn subscribe_message(id: &str, body: Value) -> Value {
    json!({ "id": id, "type": "subscribe", "payload": body })
}

pub(crate) fn pong_message() -> Value {
    json!({ "type": "pong" })
}

/// O que fazer com uma mensagem recebida enquanto se espera o `connection_ack`.
pub(crate) enum AckEvent {
    Ack,
    Ping,
    Ignore,
}

pub(crate) fn parse_ack_event(text: &str) -> Result<AckEvent> {
    let v: Value = serde_json::from_str(text)
        .map_err(|e| Error::Protocol(format!("mensagem inválida: {e}")))?;
    Ok(match v["type"].as_str() {
        Some("connection_ack") => AckEvent::Ack,
        Some("ping") => AckEvent::Ping,
        _ => AckEvent::Ignore,
    })
}

/// O que fazer com uma mensagem recebida durante a subscription.
pub(crate) enum Event<T> {
    /// Responder com `pong` e continuar.
    Ping,
    /// Mensagem irrelevante para esta subscription.
    Ignore,
    /// Evento entregue; a subscription continua.
    Item(Result<T>),
    /// Último item (erro fatal); depois dele o stream termina.
    Last(Result<T>),
    /// Fim normal (`complete` ou conexão fechada).
    End,
}

pub(crate) fn parse_event<T: DeserializeOwned>(text: &str, id: &str) -> Event<T> {
    let mut v: Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(e) => return Event::Item(Err(Error::Protocol(format!("mensagem inválida: {e}")))),
    };

    match v["type"].as_str() {
        Some("ping") => Event::Ping,
        Some("next") if v["id"] == id => {
            let resp: Response<T> = match serde_json::from_value(v["payload"].take()) {
                Ok(r) => r,
                Err(e) => {
                    return Event::Item(Err(Error::Protocol(format!("payload inválido: {e}"))));
                }
            };
            if let Some(errs) = resp.errors.filter(|e| !e.is_empty()) {
                return Event::Item(Err(Error::Graphql(format!("{errs:?}"))));
            }
            Event::Item(resp.data.ok_or(Error::NoData))
        }
        Some("error") if v["id"] == id => {
            Event::Last(Err(Error::Graphql(v["payload"].to_string())))
        }
        Some("complete") if v["id"] == id => Event::End,
        _ => Event::Ignore,
    }
}
