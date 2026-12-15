//! Transporte de subscriptions via WebSocket, protocolo `graphql-transport-ws`.
//!
//! - nativo: `tokio-tungstenite` (`ws/native.rs`)
//! - `wasm32`: `WebSocket` do navegador via `gloo-net` (`ws/web.rs`)
//!
//! Os dois expõem a mesma API; o protocolo em si fica em `ws/protocol.rs`.

mod protocol;

#[cfg(not(target_arch = "wasm32"))]
mod native;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use native::subscribe;
#[cfg(not(target_arch = "wasm32"))]
pub use native::SubscriptionStream;

#[cfg(target_arch = "wasm32")]
mod web;
#[cfg(target_arch = "wasm32")]
pub(crate) use web::subscribe;
#[cfg(target_arch = "wasm32")]
pub use web::SubscriptionStream;
