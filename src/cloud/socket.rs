//! The websocket transport boundary.
//!
//! The registry knows how to build the native ComfyUI websocket URL
//! (`ws(s)://<pod>/ws?clientId=<id>`) and owns every lifecycle policy. This
//! module owns the ONE thing that needs a concrete transport: performing the
//! HTTP upgrade and handing back a live [`PodSocketStream`].
//!
//! TypeScript origin: `undici.WebSocket` + `waitForSocketOpen`
//! (`direct-comfy.ts:62-97`); Rust's `tokio_tungstenite::connect_async`
//! resolves only after the upgrade handshake completes, which is exactly the
//! "open" condition the registry needs.
//!
//! TLS NOTE: this crate pins `tokio-tungstenite` with
//! `rustls-tls-webpki-roots`, so `wss://` performs the TLS handshake through
//! rustls with the bundled WebPKI roots (the same stack reqwest uses). The
//! type alias below is the exact type `connect_async` returns, including
//! `MaybeTlsStream`, so the registry code is identical for `ws://` and
//! `wss://`. The connector trait exists so a future transport (proxy, custom
//! TLS, test double) can be swapped without touching policy.

use futures_util::future::BoxFuture;
use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

/// The concrete socket type the registry splits into a reader + writer.
pub type PodSocketStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Async connector abstraction for the ONE persistent pod handshake.
///
/// `connect` must resolve only after the websocket upgrade succeeded and
/// reject/Err for refusal, HTTP errors, TLS failures, and transport errors.
/// The registry wraps every call in its own timeout, so implementations do not
/// need a timeout of their own (and must be cancel-safe: dropping the future
/// abandons the attempt).
pub trait PodSocketConnector: Send + Sync {
    /// Open one websocket connection to a prepared `ws://` / `wss://` URL.
    fn connect(&self, websocket_url: &str) -> BoxFuture<'_, Result<PodSocketStream, String>>;
}

/// Production connector: `tokio_tungstenite::connect_async`.
///
/// Supports both `ws://` and `wss://`; TLS uses rustls with the bundled WebPKI
/// roots (see the module note).
#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultPodSocketConnector;

impl PodSocketConnector for DefaultPodSocketConnector {
    fn connect(&self, websocket_url: &str) -> BoxFuture<'_, Result<PodSocketStream, String>> {
        // Own the URL so the returned future borrows nothing from `self` or
        // the argument (the registry may pass a temporary).
        let websocket_url = websocket_url.to_string();
        Box::pin(async move {
            tokio_tungstenite::connect_async(websocket_url)
                .await
                .map(|(socket, _response)| socket)
                // Error Display carries the useful part for logs/502 bodies:
                // "HTTP error: 503 Service Unavailable", "Unable to connect",
                // a TLS error, ...
                .map_err(|error| error.to_string())
        })
    }
}
