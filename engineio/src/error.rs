use base64::DecodeError;
use reqwest::Error as ReqwestError;
use serde_json::Error as JsonError;
use std::io::Error as IoError;
use std::str::Utf8Error;
use thiserror::Error;
use tokio_tungstenite::tungstenite::Error as TungsteniteError;
use url::ParseError as UrlParseError;

/// Enumeration of all possible errors in the `socket.io` context.
#[derive(Error, Debug)]
#[non_exhaustive]
#[cfg_attr(tarpaulin, ignore)]
pub enum Error {
    // Conform to https://rust-lang.github.io/api-guidelines/naming.html#names-use-a-consistent-word-order-c-word-order
    // Negative verb-object
    #[error("Invalid packet id: {0} ({0:#04x})")]
    InvalidPacketId(u8),
    #[error("Error while parsing an incomplete packet")]
    IncompletePacket(),
    #[error("Got an invalid packet which did not follow the protocol format")]
    InvalidPacket(),
    #[error("An error occurred while decoding the utf-8 text: {0}")]
    InvalidUtf8(#[from] Utf8Error),
    #[error("An error occurred while encoding/decoding base64: {0}")]
    InvalidBase64(#[from] DecodeError),
    #[error("Invalid Url during parsing")]
    InvalidUrl(#[from] UrlParseError),
    #[error("Invalid Url Scheme: {0}")]
    InvalidUrlScheme(String),
    #[error("Error during connection via http: {0}")]
    IncompleteResponseFromReqwest(#[from] ReqwestError),
    #[error("Error with websocket connection: {0}")]
    WebsocketError(#[from] TungsteniteError),
    #[error("Network request returned with status code: {0}")]
    IncompleteHttp(u16),
    /// 单个 polling GET 响应体超出客户端配置的字节上限。
    #[error("Polling GET response exceeded the limit of {limit} bytes")]
    PollingResponseTooLarge { limit: usize },
    #[error("Got illegal handshake response: {0}")]
    InvalidHandshake(String),
    #[error("Called an action before the connection was established")]
    IllegalActionBeforeOpen(),
    #[error("Error setting up the http request: {0}")]
    InvalidHttpConfiguration(#[from] http::Error),
    #[error("string is not json serializable: {0}")]
    InvalidJson(#[from] JsonError),
    #[error("A lock was poisoned")]
    InvalidPoisonedLock(),
    #[error("Got an IO-Error: {0}")]
    IncompleteIo(#[from] IoError),
    #[error("Server did not allow upgrading to websockets")]
    IllegalWebsocketUpgrade(),
    #[error("Invalid header name")]
    InvalidHeaderNameFromReqwest(#[from] reqwest::header::InvalidHeaderName),
    #[error("Invalid header value")]
    InvalidHeaderValueFromReqwest(#[from] reqwest::header::InvalidHeaderValue),
    #[error("The server did not send a PING packet in time")]
    PingTimeout(),
    #[error("Timed out while opening the connection or waiting for the server")]
    OpenTimeout(),
    #[error("Timed out while writing to the transport")]
    WriteTimeout(),
    #[error("The application read deadline expired")]
    ReadDeadline(),
}

pub(crate) type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// 底层 WebSocket 已经关闭时返回 `true`。
    ///
    /// 只认 `tungstenite` 的 `AlreadyClosed`，不把普通 I/O 错误或
    /// `ConnectionClosed`（对端正常关闭）算进来。
    pub fn is_already_closed(&self) -> bool {
        matches!(self, Error::WebsocketError(TungsteniteError::AlreadyClosed))
    }
}

impl<T> From<std::sync::PoisonError<T>> for Error {
    fn from(_: std::sync::PoisonError<T>) -> Self {
        Self::InvalidPoisonedLock()
    }
}

impl From<Error> for std::io::Error {
    fn from(err: Error) -> std::io::Error {
        std::io::Error::other(err)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, PoisonError};

    use super::*;

    /// This just tests the own implementations and relies on `thiserror` for the others.
    #[test]
    fn test_error_conversion() {
        let mutex = Mutex::new(0);
        let poisoned = Error::from(PoisonError::new(mutex.lock()));
        assert!(matches!(poisoned, Error::InvalidPoisonedLock()));

        let io_error = std::io::Error::from(Error::IllegalWebsocketUpgrade());
        assert_eq!(io_error.kind(), std::io::ErrorKind::Other);
        assert!(matches!(
            io_error
                .get_ref()
                .and_then(|error| error.downcast_ref::<Error>()),
            Some(Error::IllegalWebsocketUpgrade())
        ));
    }
}
