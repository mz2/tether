//! WebSocket transport abstraction.
//!
//! Provides platform-agnostic WebSocket transport for synchronization.

use std::fmt::Debug;

use futures_util::Stream;

use crate::error::SyncError;

/// Message types that can be sent over the WebSocket.
#[derive(Debug, Clone)]
pub enum TransportMessage {
    /// Binary message data.
    Binary(Vec<u8>),
    /// Text message data.
    Text(String),
}

/// A WebSocket transport abstraction.
///
/// This trait abstracts over platform-specific WebSocket implementations.
pub trait Transport: Send + Sync + Debug {
    /// The receiver type for incoming messages.
    type Receiver: Stream<Item = Result<TransportMessage, SyncError>> + Send + Unpin;

    /// Connect to the WebSocket server at the given URL.
    fn connect(
        url: &str,
    ) -> impl std::future::Future<Output = Result<(Self, Self::Receiver), SyncError>> + Send
    where
        Self: Sized;

    /// Send a binary message.
    fn send_binary(
        &mut self,
        data: Vec<u8>,
    ) -> impl std::future::Future<Output = Result<(), SyncError>> + Send;

    /// Send a text message.
    fn send_text(
        &mut self,
        text: String,
    ) -> impl std::future::Future<Output = Result<(), SyncError>> + Send;

    /// Close the connection.
    fn close(&mut self) -> impl std::future::Future<Output = Result<(), SyncError>> + Send;

    /// Check if the connection is still open.
    fn is_connected(&self) -> bool;
}

#[cfg(feature = "native")]
pub mod native {
    //! Native WebSocket transport using tokio-tungstenite.

    use std::pin::Pin;
    use std::task::{Context, Poll};

    use futures_util::stream::SplitSink;
    use futures_util::{SinkExt, Stream, StreamExt};
    use tokio::net::TcpStream;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::tungstenite::http::header::{HeaderValue, AUTHORIZATION};
    use tokio_tungstenite::tungstenite::protocol::Message;
    use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};
    use tracing::{debug, error};

    use super::{Transport, TransportMessage};
    use crate::error::SyncError;

    /// Native WebSocket transport.
    #[derive(Debug)]
    pub struct NativeTransport {
        sink: SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
        connected: bool,
    }

    /// Receiver for native WebSocket messages.
    pub struct NativeReceiver {
        inner: futures_util::stream::SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>,
    }

    impl std::fmt::Debug for NativeReceiver {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("NativeReceiver").finish()
        }
    }

    impl Stream for NativeReceiver {
        type Item = Result<TransportMessage, SyncError>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match Pin::new(&mut self.inner).poll_next(cx) {
                Poll::Ready(Some(Ok(msg))) => match msg {
                    Message::Binary(data) => Poll::Ready(Some(Ok(TransportMessage::Binary(data)))),
                    Message::Text(text) => Poll::Ready(Some(Ok(TransportMessage::Text(text)))),
                    Message::Ping(_) | Message::Pong(_) => {
                        // Ignore ping/pong, poll again
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                    Message::Close(_) => Poll::Ready(None),
                    Message::Frame(_) => {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                },
                Poll::Ready(Some(Err(e))) => {
                    Poll::Ready(Some(Err(SyncError::WebSocketError(e.to_string()))))
                }
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    impl NativeTransport {
        /// Connect to a TLS gateway with an application credential on the upgrade request.
        pub async fn connect_with_credentials(
            url: &str,
            auth: &crate::RelayCredentials,
        ) -> Result<(Self, NativeReceiver), SyncError> {
            auth.check_gateway(url)?;
            Self::open(url, Some(auth)).await
        }

        async fn open(
            url: &str,
            auth: Option<&crate::RelayCredentials>,
        ) -> Result<(Self, NativeReceiver), SyncError> {
            let mut request = url
                .into_client_request()
                .map_err(|e| SyncError::ConnectionFailed(e.to_string()))?;
            if let Some(auth) = auth {
                let mut value = HeaderValue::from_str(&format!("Bearer {}", auth.token))
                    .map_err(|_| SyncError::AccessDenied)?;
                value.set_sensitive(true);
                request.headers_mut().insert(AUTHORIZATION, value);
            }
            let (ws_stream, _) = if let Some(ip) = auth.and_then(|a| a.connect_ip) {
                let tcp = TcpStream::connect((ip, request.uri().port_u16().unwrap_or(443)))
                    .await
                    .map_err(|e| SyncError::ConnectionFailed(e.to_string()))?;
                tokio_tungstenite::client_async_tls(request, tcp).await
            } else {
                connect_async(request).await
            }
            .map_err(|e| SyncError::ConnectionFailed(e.to_string()))?;

            let (sink, stream) = ws_stream.split();

            debug!("WebSocket connection established");

            Ok((
                NativeTransport {
                    sink,
                    connected: true,
                },
                NativeReceiver { inner: stream },
            ))
        }
    }

    impl Transport for NativeTransport {
        type Receiver = NativeReceiver;

        async fn connect(url: &str) -> Result<(Self, Self::Receiver), SyncError> {
            Self::open(url, None).await
        }

        async fn send_binary(&mut self, data: Vec<u8>) -> Result<(), SyncError> {
            if !self.connected {
                return Err(SyncError::NotConnected);
            }

            self.sink.send(Message::Binary(data)).await.map_err(|e| {
                error!(error = %e, "Failed to send binary message");
                self.connected = false;
                SyncError::WebSocketError(e.to_string())
            })
        }

        async fn send_text(&mut self, text: String) -> Result<(), SyncError> {
            if !self.connected {
                return Err(SyncError::NotConnected);
            }

            self.sink.send(Message::Text(text)).await.map_err(|e| {
                error!(error = %e, "Failed to send text message");
                self.connected = false;
                SyncError::WebSocketError(e.to_string())
            })
        }

        async fn close(&mut self) -> Result<(), SyncError> {
            self.connected = false;
            self.sink.close().await.map_err(|e| {
                error!(error = %e, "Failed to close WebSocket");
                SyncError::WebSocketError(e.to_string())
            })
        }

        fn is_connected(&self) -> bool {
            self.connected
        }
    }
}

#[cfg(feature = "wasm")]
pub mod wasm {
    //! WASM WebSocket transport using web-sys.

    use std::cell::RefCell;
    use std::pin::Pin;
    use std::rc::Rc;
    use std::task::{Context, Poll, Waker};

    use futures_util::Stream;
    use js_sys::{ArrayBuffer, Uint8Array};
    use wasm_bindgen::prelude::*;
    use wasm_bindgen::JsCast;
    use web_sys::{BinaryType, CloseEvent, ErrorEvent, MessageEvent, WebSocket};

    use super::TransportMessage;
    use crate::error::SyncError;

    /// WASM WebSocket transport.
    #[derive(Debug)]
    pub struct WasmTransport {
        ws: WebSocket,
        connected: Rc<RefCell<bool>>,
    }

    // WASM is single-threaded, so these are safe
    unsafe impl Send for WasmTransport {}
    unsafe impl Sync for WasmTransport {}

    /// Receiver for WASM WebSocket messages.
    pub struct WasmReceiver {
        messages: Rc<RefCell<Vec<Result<TransportMessage, SyncError>>>>,
        waker: Rc<RefCell<Option<Waker>>>,
        closed: Rc<RefCell<bool>>,
        // Hold closures to prevent them from being dropped
        _on_message: Closure<dyn FnMut(MessageEvent)>,
        _on_error: Closure<dyn FnMut(ErrorEvent)>,
        _on_close: Closure<dyn FnMut(CloseEvent)>,
    }

    impl std::fmt::Debug for WasmReceiver {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("WasmReceiver").finish()
        }
    }

    // WASM is single-threaded
    unsafe impl Send for WasmReceiver {}

    impl Stream for WasmReceiver {
        type Item = Result<TransportMessage, SyncError>;

        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            // Check if closed
            if *self.closed.borrow() {
                let messages = self.messages.borrow();
                if messages.is_empty() {
                    return Poll::Ready(None);
                }
            }

            // Check for messages
            #[allow(unused_mut)]
            let mut messages = self.messages.borrow_mut();
            if let Some(msg) = messages.pop() {
                return Poll::Ready(Some(msg));
            }

            // Store waker for later
            *self.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        }
    }

    impl WasmTransport {
        /// Connect to a WebSocket server.
        pub async fn connect(url: &str) -> Result<(Self, WasmReceiver), SyncError> {
            let ws =
                WebSocket::new(url).map_err(|e| SyncError::ConnectionFailed(format!("{:?}", e)))?;

            ws.set_binary_type(BinaryType::Arraybuffer);

            let connected = Rc::new(RefCell::new(false));
            let messages: Rc<RefCell<Vec<Result<TransportMessage, SyncError>>>> =
                Rc::new(RefCell::new(Vec::new()));
            let waker: Rc<RefCell<Option<Waker>>> = Rc::new(RefCell::new(None));
            let closed = Rc::new(RefCell::new(false));

            // Wait for connection to open (or fail) via a promise resolved
            // from the onopen / onerror+onclose handlers.  This avoids
            // `web_sys::window()` which is `None` inside a Web Worker.
            let open_promise = js_sys::Promise::new(&mut |resolve, reject| {
                let connected_clone = connected.clone();
                let resolve_rc: Rc<js_sys::Function> = Rc::new(resolve);
                let reject_rc: Rc<js_sys::Function> = Rc::new(reject);

                let resolve_for_open = resolve_rc.clone();
                let on_open = Closure::once(Box::new(move || {
                    *connected_clone.borrow_mut() = true;
                    let _ = resolve_for_open.call0(&JsValue::NULL);
                }) as Box<dyn FnOnce()>);
                ws.set_onopen(Some(on_open.as_ref().unchecked_ref()));
                on_open.forget();

                // If the socket errors before opening, reject the promise so
                // we don't hang forever.  The permanent onerror/onclose
                // handlers are installed below and will supersede these once
                // the connection is established.
                let reject_for_err = reject_rc.clone();
                let on_early_error = Closure::once(Box::new(move |event: ErrorEvent| {
                    let _ =
                        reject_for_err.call1(&JsValue::NULL, &JsValue::from_str(&event.message()));
                })
                    as Box<dyn FnOnce(ErrorEvent)>);
                ws.set_onerror(Some(on_early_error.as_ref().unchecked_ref()));
                on_early_error.forget();
            });

            wasm_bindgen_futures::JsFuture::from(open_promise)
                .await
                .map_err(|e| SyncError::ConnectionFailed(format!("{:?}", e)))?;

            // Set up onmessage handler
            let messages_clone = messages.clone();
            let waker_clone = waker.clone();
            let on_message = Closure::wrap(Box::new(move |event: MessageEvent| {
                let msg = if let Ok(abuf) = event.data().dyn_into::<ArrayBuffer>() {
                    let array = Uint8Array::new(&abuf);
                    let data = array.to_vec();
                    Ok(TransportMessage::Binary(data))
                } else if let Ok(txt) = event.data().dyn_into::<js_sys::JsString>() {
                    Ok(TransportMessage::Text(String::from(txt)))
                } else {
                    Err(SyncError::ProtocolError("Unknown message type".into()))
                };

                messages_clone.borrow_mut().insert(0, msg);

                // Wake the receiver
                if let Some(waker) = waker_clone.borrow_mut().take() {
                    waker.wake();
                }
            }) as Box<dyn FnMut(MessageEvent)>);
            ws.set_onmessage(Some(on_message.as_ref().unchecked_ref()));

            // Set up onerror handler (replaces the early-error handler)
            let messages_clone2 = messages.clone();
            let waker_clone2 = waker.clone();
            let on_error = Closure::wrap(Box::new(move |event: ErrorEvent| {
                let error = SyncError::WebSocketError(event.message());
                messages_clone2.borrow_mut().insert(0, Err(error));

                if let Some(waker) = waker_clone2.borrow_mut().take() {
                    waker.wake();
                }
            }) as Box<dyn FnMut(ErrorEvent)>);
            ws.set_onerror(Some(on_error.as_ref().unchecked_ref()));

            // Set up onclose handler
            let closed_clone = closed.clone();
            let connected_clone2 = connected.clone();
            let waker_clone3 = waker.clone();
            let on_close = Closure::wrap(Box::new(move |_event: CloseEvent| {
                *closed_clone.borrow_mut() = true;
                *connected_clone2.borrow_mut() = false;

                if let Some(waker) = waker_clone3.borrow_mut().take() {
                    waker.wake();
                }
            }) as Box<dyn FnMut(CloseEvent)>);
            ws.set_onclose(Some(on_close.as_ref().unchecked_ref()));

            let receiver = WasmReceiver {
                messages,
                waker,
                closed,
                _on_message: on_message,
                _on_error: on_error,
                _on_close: on_close,
            };

            Ok((WasmTransport { ws, connected }, receiver))
        }

        /// Send a binary message.
        pub fn send_binary(&mut self, data: Vec<u8>) -> Result<(), SyncError> {
            if !*self.connected.borrow() {
                return Err(SyncError::NotConnected);
            }

            let array = Uint8Array::from(data.as_slice());
            self.ws
                .send_with_array_buffer(&array.buffer())
                .map_err(|e| SyncError::WebSocketError(format!("{:?}", e)))
        }

        /// Send a text message.
        pub fn send_text(&mut self, text: String) -> Result<(), SyncError> {
            if !*self.connected.borrow() {
                return Err(SyncError::NotConnected);
            }

            self.ws
                .send_with_str(&text)
                .map_err(|e| SyncError::WebSocketError(format!("{:?}", e)))
        }

        /// Close the connection.
        pub fn close(&mut self) -> Result<(), SyncError> {
            *self.connected.borrow_mut() = false;
            self.ws
                .close()
                .map_err(|e| SyncError::WebSocketError(format!("{:?}", e)))
        }

        /// Check if connected.
        pub fn is_connected(&self) -> bool {
            *self.connected.borrow()
        }
    }
}
