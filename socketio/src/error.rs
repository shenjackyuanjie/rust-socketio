use base64::DecodeError;
use serde_json::Error as JsonError;
use std::io::Error as IoError;
use std::num::ParseIntError;
use std::str::Utf8Error;
use thiserror::Error;
use url::ParseError as UrlParseError;

/// Enumeration of all possible errors in the `socket.io` context.
/// TODO: 0.4.X Do not expose non-trivial internal errors. Convert error to string.
#[derive(Error, Debug)]
#[non_exhaustive]
#[cfg_attr(tarpaulin, ignore)]
pub enum Error {
    // Conform to https://rust-lang.github.io/api-guidelines/naming.html#names-use-a-consistent-word-order-c-word-order
    // Negative verb-object
    #[error("Invalid packet id: {0}")]
    InvalidPacketId(char),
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
    #[error("Got illegal handshake response: {0}")]
    InvalidHandshake(String),
    #[error("Called an action before the connection was established")]
    IllegalActionBeforeOpen(),
    #[error("string is not json serializable: {0}")]
    InvalidJson(#[from] JsonError),
    #[error("A lock was poisoned")]
    InvalidPoisonedLock(),
    #[error("Got an IO-Error: {0}")]
    IncompleteIo(#[from] IoError),
    #[error("Error while parsing an integer")]
    InvalidInteger(#[from] ParseIntError),
    #[error("EngineIO Error")]
    IncompleteResponseFromEngineIo(#[from] rust_engineio::Error),
    #[error("Invalid packet type while reading attachments")]
    InvalidAttachmentPacketType(u8),
    #[error("Timed out waiting for Socket.IO binary attachments")]
    AttachmentTimeout,
    #[error("Socket.IO packet declares {count} binary attachments (limit: {limit})")]
    TooManyAttachments { count: u8, limit: u8 },
    #[error("Underlying Engine.IO connection has closed")]
    StoppedEngineIoSocket,
    #[error("Socket.IO namespace rejected the connection: {0}")]
    NamespaceRejected(String),
    #[error("Timed out waiting for Socket.IO namespace confirmation")]
    NamespaceTimeout,
    #[error("Could not re-establish the connection")]
    ReconnectFailed(),
}

pub(crate) type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// 读取失败中，仅传输错误和附件中断允许重连。
    pub(crate) fn is_transport_failure(&self) -> bool {
        matches!(
            self,
            Self::IncompleteResponseFromEngineIo(_)
                | Self::StoppedEngineIoSocket
                | Self::AttachmentTimeout
        )
    }

    /// 底层连接已经关闭时返回 `true`（目前只识别 WebSocket 的 `AlreadyClosed`）。
    pub fn is_already_closed(&self) -> bool {
        match self {
            Error::IncompleteResponseFromEngineIo(inner) => inner.is_already_closed(),
            _ => false,
        }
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

        let io_error = std::io::Error::from(Error::IncompletePacket());
        assert_eq!(io_error.kind(), std::io::ErrorKind::Other);
        assert!(matches!(
            io_error
                .get_ref()
                .and_then(|error| error.downcast_ref::<Error>()),
            Some(Error::IncompletePacket())
        ));
    }
}
