use crate::{Error, error::Result};
use bytes::Bytes;
use std::io::{self, Write};

/// 只合并一个成功 GET 的实际响应体；HTTP 块的边界不参与 Engine.IO 解码。
pub(crate) struct PollingResponseBody {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl PollingResponseBody {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
            exceeded: false,
        }
    }

    pub(crate) fn append(&mut self, chunk: &[u8]) -> Result<()> {
        let len = self.bytes.len();
        // 先检查剩余额度，避免整数溢出，也不为超限块扩容。
        if chunk.len() > self.limit - len {
            self.exceeded = true;
            return Err(Error::PollingResponseTooLarge { limit: self.limit });
        }
        let needed = len + chunk.len();
        let capacity = self.bytes.capacity();
        if needed > capacity {
            let reserved = needed.max(capacity.saturating_mul(2)).min(self.limit);
            self.bytes.reserve_exact(reserved - len);
        }
        self.bytes.extend_from_slice(chunk);
        Ok(())
    }

    pub(crate) fn finish(self) -> Bytes {
        self.bytes.into()
    }

    pub(crate) fn read_blocking(
        mut self,
        response: &mut reqwest::blocking::Response,
    ) -> Result<Bytes> {
        response.copy_to(&mut self).map_err(|err| {
            // `copy_to` 把读取和写入错误都包装成 reqwest 错误；单独恢复本地上限错误。
            if self.exceeded {
                Error::PollingResponseTooLarge { limit: self.limit }
            } else {
                err.into()
            }
        })?;
        Ok(self.finish())
    }
}

impl Write for PollingResponseBody {
    fn write(&mut self, chunk: &[u8]) -> io::Result<usize> {
        self.append(chunk).map_err(io::Error::other)?;
        Ok(chunk.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn polling_body_counts_combined_bytes_and_rejects_before_appending() -> Result<()> {
        let mut body = PollingResponseBody::new(5);
        body.append(b"he")?;
        body.append(b"llo")?;
        let err = body.write(b"!").unwrap_err();
        assert!(matches!(
            err.get_ref().and_then(|err| err.downcast_ref::<Error>()),
            Some(Error::PollingResponseTooLarge { limit: 5 })
        ));
        assert_eq!(body.finish(), "hello");
        Ok(())
    }
}
