//! Socket sends are concurrent within each item, ordered between items.
use super::{WebSocketChannel, registry::Registration};
use crate::{
    Channel, ChannelError, ChannelTraces, DeliveryStream, StreamItem,
    channels::StreamMessage,
    model::{
        ChannelBinding, ChannelCapabilities, ChannelId, ChannelMediaType, ChannelOutput,
        ChannelType, InboundMessage, Metadata, RoomContext, RoomEvent, RoomId, TextContent,
    },
};
use futures_util::future::join_all;
use std::sync::{Arc, PoisonError};
use uuid::Uuid;

pub(super) struct Stream {
    id: String,
    room: RoomId,
    recipients: Vec<Arc<Registration>>,
    handed: bool,
}

impl Stream {
    async fn end(self, channel: &WebSocketChannel, event: RoomEvent) {
        let end = StreamMessage::StreamEnd {
            room_id: self.room,
            stream_id: self.id,
            event: Box::new(event),
        };
        channel
            .fan_out(&self.recipients, Packet::Stream(&end))
            .await;
    }

    async fn send_live(
        &self,
        channel: &WebSocketChannel,
        stream: &DeliveryStream,
        packet: Packet<'_>,
    ) {
        // If the producer stops, read its cut on the next pull, before
        // the driver hands us the row. A slow socket must not delay it.
        tokio::select! {
            biased;
            () = channel.fan_out(&self.recipients, packet) => {}
            () = stream.producer_stopped() => {}
        }
    }

    async fn read(
        &mut self,
        channel: &WebSocketChannel,
        stream: &mut DeliveryStream,
    ) -> Result<(), ChannelError> {
        let mut text = String::new();
        while let Some(next) = stream.next().await {
            let message = match next {
                Ok(StreamItem::Text(delta)) => {
                    text.push_str(&delta);
                    StreamMessage::StreamChunk {
                        room_id: self.room.clone(),
                        stream_id: self.id.clone(),
                        delta,
                        text: text.clone(),
                    }
                }
                Ok(StreamItem::Row(row)) => {
                    self.handed = true;
                    self.send_live(channel, stream, Packet::Row(&row)).await;
                    continue;
                }
                Ok(StreamItem::Thinking(_) | StreamItem::Usage(_) | StreamItem::LoopEnd(_)) => {
                    continue;
                }
                Err(error) => {
                    let failure = StreamMessage::StreamError {
                        room_id: self.room.clone(),
                        stream_id: self.id.clone(),
                        error: error.to_string(),
                    };
                    channel
                        .fan_out(&self.recipients, Packet::Stream(&failure))
                        .await;
                    return Err(error);
                }
            };
            self.send_live(channel, stream, Packet::Stream(&message))
                .await;
        }
        Ok(())
    }

    fn marker(&self, mut event: RoomEvent) -> RoomEvent {
        event.content = TextContent::new("").into();
        if self.handed {
            event.metadata.insert("_segmented".into(), true.into());
        }
        event
    }
}

#[derive(Clone, Copy)]
enum Packet<'a> {
    Row(&'a RoomEvent),
    Stream(&'a StreamMessage),
    Cut(&'a RoomEvent),
}

impl WebSocketChannel {
    async fn send(&self, recipient: &Arc<Registration>, packet: Packet<'_>) {
        // Check when polled. Waiting sends can outlive the registration that
        // started them, even when both connections share one callback.
        if !self.registry().live(recipient) {
            return;
        }
        let send = async {
            match packet {
                Packet::Cut(_) if recipient.stream.is_some() => None,
                Packet::Cut(row) | Packet::Row(row) => {
                    Some((recipient.send)(recipient.id.clone(), row.clone()).await)
                }
                Packet::Stream(item) => {
                    Some(recipient.stream.as_ref()?(recipient.id.clone(), item.clone()).await)
                }
            }
        };
        let result = crate::unwind::unwinding(tokio::time::timeout(self.0.timeout, send)).await;
        if matches!(result, Ok(Ok(None))) {
            return;
        }
        self.registry()
            .sent(recipient, matches!(result, Ok(Ok(Some(Ok(()))))));
    }

    async fn fan_out(&self, recipients: &[Arc<Registration>], packet: Packet<'_>) {
        join_all(recipients.iter().map(|r| self.send(r, packet))).await;
    }
}

impl Channel for WebSocketChannel {
    fn channel_traces(&self) -> Option<&ChannelTraces> {
        Some(&self.0.traces)
    }
    fn channel_id(&self) -> ChannelId {
        self.0.id.clone()
    }
    fn channel_type(&self) -> ChannelType {
        ChannelType::WEBSOCKET
    }
    fn capabilities(&self) -> ChannelCapabilities {
        use ChannelMediaType::{Audio, Location, Media, Rich, Text, Video};
        ChannelCapabilities {
            media_types: [Text, Rich, Media, Audio, Video, Location].into(),
            supports_typing: true,
            supports_read_receipts: true,
            supports_reactions: true,
            supports_edit: true,
            supports_delete: true,
            supports_threading: true,
            supports_rich_text: true,
            supports_media: true,
            supports_audio: true,
            supports_video: true,
            supports_buttons: true,
            supports_cards: true,
            supports_quick_replies: true,
            ..ChannelCapabilities::default()
        }
    }
    fn info(&self) -> Metadata {
        let registry = self.registry();
        Metadata::from_iter([
            ("connection_count".to_owned(), registry.count().into()),
            ("room_count".to_owned(), registry.room_count().into()),
        ])
    }
    fn supports_streaming_delivery(&self) -> bool {
        self.registry().streams(None)
    }
    fn supports_streaming_delivery_for(&self, room_id: &RoomId) -> bool {
        self.registry().streams(Some(room_id))
    }
    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        let mut event = crate::default_inbound_event(self, &message, &context);
        event.source.external_id = None;
        std::future::ready(Ok(event))
    }
    async fn deliver(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) -> Result<ChannelOutput, ChannelError> {
        let recipients = self
            .registry()
            .recipients(&binding.room_id, context.room.organization_id.as_deref());
        self.fan_out(&recipients, Packet::Row(&event)).await;
        Ok(ChannelOutput::empty())
    }
    async fn deliver_stream(
        &self,
        mut text_stream: DeliveryStream,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) -> Result<ChannelOutput, ChannelError> {
        let mut stream = Stream {
            id: Uuid::new_v4().simple().to_string(),
            room: event.room_id.clone(),
            recipients: self
                .registry()
                .recipients(&binding.room_id, context.room.organization_id.as_deref()),
            handed: false,
        };
        let start = StreamMessage::StreamStart {
            room_id: stream.room.clone(),
            stream_id: stream.id.clone(),
            source: event.source.clone(),
        };
        stream
            .send_live(self, &text_stream, Packet::Stream(&start))
            .await;
        stream.read(self, &mut text_stream).await?;
        if text_stream.cut() {
            self.0
                .cuts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(event.id, stream);
        } else {
            let end = stream.marker(event);
            stream.end(self, end).await;
        }
        Ok(ChannelOutput::empty())
    }
    async fn deliver_cut(
        &self,
        event: RoomEvent,
        row: Option<RoomEvent>,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> Result<(), ChannelError> {
        let cut = self
            .0
            .cuts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&event.id);
        if let Some(stream) = cut {
            if let Some(row) = &row {
                self.fan_out(&stream.recipients, Packet::Cut(row)).await;
            }
            let end = row.unwrap_or_else(|| stream.marker(event));
            stream.end(self, end).await;
        }
        Ok(())
    }
}
