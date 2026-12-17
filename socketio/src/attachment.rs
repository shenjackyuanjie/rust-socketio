use base64::{engine::general_purpose::STANDARD, Engine as _};
use bytes::Bytes;
use serde_json::{json, Value};
use std::time::Duration;

use crate::{error::Result, packet::Packet, Error, Payload};
use rust_engineio::packet::PacketId as EnginePacketId;

pub(crate) const ATTACHMENT_TIMEOUT: Duration = rust_engineio::DEFAULT_CONNECT_TIMEOUT;
pub(crate) const MAX_ATTACHMENTS: u8 = 10;

/// 收集一条 Socket.IO 报文声明的二进制附件。
///
/// 同步与异步 socket 的 I/O 方式不同，但"哪条 Engine.IO 报文能当附件、提前断流怎么报错"
/// 必须一致，所以把这段状态机抽出来，由调用方负责取下一条报文。
#[derive(Debug)]
pub(crate) struct AttachmentCollector {
    remaining: u8,
    attachments: Vec<Bytes>,
}

impl AttachmentCollector {
    /// 按报文声明的附件数量创建收集器。
    pub(crate) fn new(attachment_count: u8) -> Result<Self> {
        if attachment_count > MAX_ATTACHMENTS {
            return Err(Error::TooManyAttachments {
                count: attachment_count,
                limit: MAX_ATTACHMENTS,
            });
        }
        Ok(Self {
            remaining: attachment_count,
            attachments: Vec::with_capacity(attachment_count as usize),
        })
    }

    /// 是否还需要继续接收附件报文。
    pub(crate) fn wants_more(&self) -> bool {
        self.remaining > 0
    }

    /// 收下一条 Engine.IO 报文，类型不对时报错。
    pub(crate) fn push(&mut self, packet: rust_engineio::Packet) -> Result<()> {
        match packet.packet_id {
            EnginePacketId::MessageBinary => {
                self.attachments.push(packet.data);
                self.remaining -= 1;
                Ok(())
            }
            // 心跳和空包插在附件中途是正常的：既不能算一个附件，也不能当坏报文中断。
            EnginePacketId::Ping | EnginePacketId::Noop | EnginePacketId::Upgrade => Ok(()),
            // 附件收一半服务端关了连接：这是传输中断，要按断链处理而不是当作坏报文。
            EnginePacketId::Close => Err(Error::StoppedEngineIoSocket),
            _ => Err(Error::InvalidAttachmentPacketType(packet.packet_id.into())),
        }
    }

    /// 附件收齐后写回报文。
    pub(crate) fn finish(self, packet: &mut Packet) {
        packet.attachments = Some(self.attachments);
    }
}

/// 按原索引重建参数；单个纯二进制参数继续使用已有的 `Payload::Binary`。
pub(crate) fn reconstruct(mut args: Vec<Value>, attachments: &[Bytes]) -> Result<Payload> {
    // Each placeholder consumes one slot. Reusing an index would duplicate the
    // base64 output without counting towards the attachment limit.
    let mut slots: Vec<_> = attachments.iter().map(Some).collect();
    if let ([arg], [_]) = (args.as_slice(), attachments) {
        if let Some(bytes) = resolve_placeholder(arg, &mut slots)? {
            return Ok(Payload::Binary(bytes.clone()));
        }
    }
    for arg in &mut args {
        restore_value(arg, &mut slots)?;
    }
    if slots.iter().any(Option::is_some) {
        return Err(Error::InvalidPacket());
    }
    Ok(Payload::Text(args))
}

fn resolve_placeholder<'a>(
    value: &Value,
    attachments: &mut [Option<&'a Bytes>],
) -> Result<Option<&'a Bytes>> {
    if value.get("_placeholder").and_then(Value::as_bool) != Some(true) {
        return Ok(None);
    }
    value
        .get("num")
        .and_then(Value::as_u64)
        .and_then(|num| usize::try_from(num).ok())
        .and_then(|index| attachments.get_mut(index))
        .and_then(Option::take)
        .map(Some)
        .ok_or(Error::InvalidPacket())
}

fn restore_value(value: &mut Value, attachments: &mut [Option<&Bytes>]) -> Result<()> {
    if let Some(bytes) = resolve_placeholder(value, attachments)? {
        *value = json!({"type": "Buffer", "base64": STANDARD.encode(bytes)});
    } else {
        match value {
            Value::Array(values) => {
                for value in values {
                    restore_value(value, attachments)?;
                }
            }
            Value::Object(values) => {
                for value in values.values_mut() {
                    restore_value(value, attachments)?;
                }
            }
            _ => (),
        }
    }
    Ok(())
}

/// 附件没收齐连接就断了：这是传输中断，不是报文格式问题，
/// 调用方据此记传输关闭并走重连判定。
pub(crate) fn incomplete_attachment() -> Error {
    Error::StoppedEngineIoSocket
}
