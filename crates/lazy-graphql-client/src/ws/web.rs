//! Transporte web (`wasm32`): `WebSocket` do navegador, via `gloo-net`.
//!
//! O navegador não permite definir headers no handshake, então o token só
//! chega ao servidor pelo `payload` do `connection_init`
//! (ver `GqlClient::with_connection_init`).

use std::{future::Future, pin::Pin};

use futures_util::{
    future::{select, Either},
    stream, SinkExt, Stream, StreamExt,
};
use gloo_net::websocket::{futures::WebSocket, Message, WebSocketError};
use gloo_timers::future::TimeoutFuture;
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::protocol::{
    init_message, parse_ack_event, parse_event, pong_message, subscribe_message, ws_err,
    AckEvent, Event, ACK_TIMEOUT, ACK_TIMEOUT_MSG, SUBPROTOCOL,
};
use crate::client::{Error, Result};

/// Stream de eventos de uma subscription. No navegador o `WebSocket` não é
/// `Send`, então este stream também não é.
pub type SubscriptionStream<T> = Pin<Box<dyn Stream<Item = Result<T>>>>;

async fn send(ws: &mut WebSocket, v: Value) -> Result<()> {
    ws.send(Message::Text(v.to_string())).await.map_err(ws_err)
}

async fn with_ack_timeout<F>(fut: F) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    let timeout = TimeoutFuture::new(ACK_TIMEOUT.as_millis() as u32);
    match select(Box::pin(fut), Box::pin(timeout)).await {
        Either::Left((res, _)) => res,
        Either::Right(_) => Err(Error::Protocol(ACK_TIMEOUT_MSG.into())),
    }
}

pub(crate) async fn subscribe<T>(
    url: &str,
    _token: Option<String>, // sem header no browser; vai no connection_init
    init_payload: Value,
    body: Value,
) -> Result<SubscriptionStream<T>>
where
    T: DeserializeOwned + 'static,
{
    let mut ws = WebSocket::open_with_protocol(url, SUBPROTOCOL).map_err(ws_err)?;

    send(&mut ws, init_message(init_payload)).await?;
    with_ack_timeout(wait_ack(&mut ws)).await?;

    let id = "1".to_string();
    send(&mut ws, subscribe_message(&id, body)).await?;

    Ok(into_stream(ws, id))
}

async fn wait_ack(ws: &mut WebSocket) -> Result<()> {
    loop {
        match ws.next().await {
            None => return Err(Error::Protocol("conexão fechada antes do connection_ack".into())),
            Some(Err(e)) => return Err(ws_err(e)),
            Some(Ok(Message::Text(t))) => match parse_ack_event(&t)? {
                AckEvent::Ack => return Ok(()),
                AckEvent::Ping => send(ws, pong_message()).await?,
                AckEvent::Ignore => {}
            },
            Some(Ok(Message::Bytes(_))) => {}
        }
    }
}

fn into_stream<T>(ws: WebSocket, id: String) -> SubscriptionStream<T>
where
    T: DeserializeOwned + 'static,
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
async fn next_item<T: DeserializeOwned>(ws: &mut WebSocket, id: &str) -> Event<T> {
    loop {
        let text = match ws.next().await {
            None => return Event::End,
            // fechamento limpo (o servidor encerrou) é fim normal, como no nativo
            Some(Err(WebSocketError::ConnectionClose(ev))) if ev.was_clean => return Event::End,
            Some(Err(e)) => return Event::Last(Err(ws_err(e))),
            Some(Ok(Message::Text(t))) => t,
            Some(Ok(Message::Bytes(_))) => continue,
        };

        match parse_event::<T>(&text, id) {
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
