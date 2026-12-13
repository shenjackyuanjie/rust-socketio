use bytes::Bytes;

use crate::{error::Result, packet::Packet, Error};
use rust_engineio::packet::PacketId as EnginePacketId;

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
    pub(crate) fn new(attachment_count: u8) -> Self {
        Self {
            remaining: attachment_count,
            attachments: Vec::with_capacity(attachment_count as usize),
        }
    }

    /// 是否还需要继续接收附件报文。
    pub(crate) fn wants_more(&self) -> bool {
        self.remaining > 0
    }

    /// 收下一条 Engine.IO 报文，类型不对时报错。
    pub(crate) fn push(&mut self, packet: rust_engineio::Packet) -> Result<()> {
        match packet.packet_id {
            EnginePacketId::MessageBinary | EnginePacketId::Message => {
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

/// 附件没收齐连接就断了：这是传输中断，不是报文格式问题，
/// 调用方据此记传输关闭并走重连判定。
pub(crate) fn incomplete_attachment() -> Error {
    Error::StoppedEngineIoSocket
}
