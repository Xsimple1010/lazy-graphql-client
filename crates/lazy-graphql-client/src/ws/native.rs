//! Transporte nativo (Linux, Android, iOS, desktop): `tokio-tungstenite`.

use std::pin::Pin;

use futures_util::{stream, SinkExt, Stream, StreamExt};
use serde::de::DeserializeOwned;
use serde_json::Value;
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

use super::protocol::{
    init_message, parse_ack_event, parse_event, pong_message, subscribe_message, ws_err,
    AckEvent, Event, ACK_TIMEOUT, ACK_TIMEOUT_MSG, SUBPROTOCOL,
};
use crate::client::{Error, Result};

type Ws = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Stream de eventos de uma subscription. Cada item é um evento (ou um erro).
pub type SubscriptionStream<T> = Pin<Box<dyn Stream<Item = Result<T>> + Send>>;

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

    send(&mut ws, init_message(init_payload)).await?;
    tokio::time::timeout(ACK_TIMEOUT, wait_ack(&mut ws))
        .await
        .map_err(|_| Error::Protocol(ACK_TIMEOUT_MSG.into()))??;

    let id = "1".to_string();
    send(&mut ws, subscribe_message(&id, body)).await?;

    Ok(into_stream(ws, id))
}

async fn wait_ack(ws: &mut Ws) -> Result<()> {
    loop {
        match ws.next().await {
            None => return Err(Error::Protocol("conexão fechada antes do connection_ack".into())),
            Some(Err(e)) => return Err(ws_err(e)),
            Some(Ok(Message::Text(t))) => match parse_ack_event(t.as_str())? {
                AckEvent::Ack => return Ok(()),
                AckEvent::Ping => send(ws, pong_message()).await?,
                AckEvent::Ignore => {}
            },
            Some(Ok(Message::Ping(p))) => ws.send(Message::Pong(p)).await.map_err(ws_err)?,
            Some(Ok(Message::Close(f))) => {
                return Err(Error::Protocol(format!("servidor fechou a conexão: {f:?}")));
            }
            Some(Ok(_)) => {}
        }
    }
}

fn into_stream<T>(ws: Ws, id: String) -> SubscriptionStream<T>
where
    T: DeserializeOwned + Send + 'static,
{
    Box::pin(stream::unfold(Some((ws, id)), |state| async move {
        let (mut ws, id) = state?;
        match next_item::<T>(&mut ws, &id).await {
            Event::Item(r) => Some((r, Some((ws, id)))),
            Event::Last(r) => Some((r, None)),
            _ => None,
        }
    }))
}

/// Devolve só `Item`, `Last` ou `End`; ping e mensagens irrelevantes são tratados aqui.
async fn next_item<T: DeserializeOwned>(ws: &mut Ws, id: &str) -> Event<T> {
    loop {
        let text = match ws.next().await {
            None => return Event::End,
            Some(Err(e)) => return Event::Last(Err(ws_err(e))),
            Some(Ok(Message::Text(t))) => t,
            Some(Ok(Message::Ping(p))) => {
                if let Err(e) = ws.send(Message::Pong(p)).await {
                    return Event::Last(Err(ws_err(e)));
                }
                continue;
            }
            Some(Ok(Message::Close(_))) => return Event::End,
            Some(Ok(_)) => continue,
        };

        match parse_event::<T>(text.as_str(), id) {
            Event::Ping => {
                if let Err(e) = send(ws, pong_message()).await {
                    return Event::Last(Err(e));
                }
            }
            Event::Ignore => {}
            other => return other,
        }
    }
}
