//! Feed one spoken copy to all listeners while preserving stream backpressure.
use crate::{ChannelError, DeliveryStream, StreamItem, voice::TtsStreamFilter};
use futures_util::future;
use tokio::sync::mpsc;

pub(super) async fn distribute(
    mut items: DeliveryStream,
    mut senders: Vec<mpsc::Sender<String>>,
    prototype: Option<&dyn TtsStreamFilter>,
) -> Result<(), ChannelError> {
    let mut filter = prototype.map(|p| {
        let mut f = p.clone_filter();
        f.reset();
        f
    });
    let mut in_text = false;
    while !senders.is_empty() {
        let next = tokio::select! {
            _ = future::join_all(senders.iter().map(mpsc::Sender::closed)) => return Ok(()),
            next = items.next() => next,
        };
        let piece = match next {
            Some(Ok(StreamItem::Text(piece))) => {
                in_text |= !piece.is_empty();
                match filter.as_mut() {
                    Some(f) => f.feed(&piece),
                    None => piece,
                }
            }
            Some(Ok(StreamItem::Row(_))) if std::mem::take(&mut in_text) => filter
                .as_mut()
                .map_or_else(String::new, |f| f.end_segment()),
            Some(Ok(_)) => continue,
            end => {
                if !items.cut()
                    && let Some(f) = filter.as_mut()
                {
                    send_piece(senders, &f.flush()).await;
                }
                return end.transpose().map(|_| ());
            }
        };
        senders = send_piece(senders, &piece).await;
    }
    Ok(())
}

async fn send_piece(senders: Vec<mpsc::Sender<String>>, piece: &str) -> Vec<mpsc::Sender<String>> {
    if piece.is_empty() {
        return senders;
    }
    let mut live = Vec::with_capacity(senders.len());
    for tx in senders {
        if tx.send(piece.to_owned()).await.is_ok() {
            live.push(tx);
        }
    }
    live
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ChannelId, ChannelType, EventSource, RoomEvent, RoomId, TextContent};

    #[derive(Clone, Default)]
    struct Buffered(String);
    impl TtsStreamFilter for Buffered {
        fn reset(&mut self) {
            self.0.clear();
        }
        fn feed(&mut self, text: &str) -> String {
            self.0.push_str(text);
            String::new()
        }
        fn flush(&mut self) -> String {
            std::mem::take(&mut self.0)
        }
        fn end_segment(&mut self) -> String {
            format!("{}|", std::mem::take(&mut self.0))
        }
    }

    async fn read(items: Vec<Result<StreamItem, ChannelError>>, cut: bool) -> (String, bool) {
        let (tx, mut rx) = mpsc::channel(8);
        let prototype = Buffered("previous reply".into());
        let result = distribute(
            DeliveryStream::scripted(items, cut),
            vec![tx],
            Some(&prototype),
        )
        .await;
        let mut spoken = String::new();
        while let Some(piece) = rx.recv().await {
            spoken.push_str(&piece);
        }
        (spoken, result.is_err())
    }

    #[tokio::test]
    async fn boundaries_require_text_and_failure_drains_the_current_segment()
    -> Result<(), ChannelError> {
        let row = StreamItem::Row(Box::new(RoomEvent::new(
            RoomId::new("room")?,
            EventSource::new(ChannelId::new("assistant")?, ChannelType::AI),
            TextContent::new("segment"),
        )));
        let text = || Ok(StreamItem::Text("word".into()));
        assert_eq!(
            read(
                vec![Ok(row.clone()), text(), Ok(row.clone()), Ok(row), text()],
                false
            )
            .await,
            ("word|word".into(), false)
        );
        assert_eq!(
            read(vec![text(), Err("generation failed".into())], false).await,
            ("word".into(), true)
        );
        assert_eq!(read(vec![text()], true).await, (String::new(), false));
        Ok(())
    }
}
