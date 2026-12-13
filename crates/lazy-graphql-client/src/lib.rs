pub mod client;
pub mod scalars;
mod ws;

pub use client::{GqlClient, SubscriptionStream};
pub use futures_util::{Stream, StreamExt};
pub use lazy_graphql_macros;
