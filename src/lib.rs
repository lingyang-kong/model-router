//! Routes HTTP and WebSocket requests to inference providers.
//!
//! Load a [`Config`] and pass it to [`router()`] to build an Axum service.
//! [`Config::check_config`] runs startup validation without starting a server.

mod adapters;
mod authentication;
mod body;
mod capabilities;
mod catalog;
mod client;
mod compression;
mod config;
mod error;
mod model_overrides;
mod protocol;
mod provider;
mod responses_input;
mod router;
mod websocket;

pub use config::Config;
pub use router::router;
