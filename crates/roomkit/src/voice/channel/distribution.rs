//! Feed one spoken copy to all listeners while preserving stream backpressure.
use crate::{ChannelError, DeliveryStream, StreamItem, voice::TtsStreamFilter};
use futures_util::future;
use tokio::sync::mpsc;

pub(super) async fn distribute(
    mut items: DeliveryStream,
    mut senders: Vec<mpsc::Sender<String>>,
    prototype: Option<&dyn TtsStreamFilter>,
    gate: Option<crate::turns::ChannelTurnHooks>,
    limit: Option<usize>,
) -> Result<(), ChannelError> {
    let mut filter = prototype.map(|p| {
        let mut f = p.clone_filter();
        f.reset();
        f
    });
    let mut sentences = super::sentences::Sentences::new(gate, limit);
    let mut in_text = false;
    while !senders.is_empty() {
        let next = tokio::select! {
            _ = future::join_all(senders.iter().map(mpsc::Sender::closed)) => return Ok(()),
            next = items.next() => next,
        };
        let boundary = matches!(next, Some(Ok(StreamItem::Row(_))));
        let piece = match next {
            Some(Ok(StreamItem::Text(piece))) => {
                if sentences.spent() && !piece.trim().is_empty() {
                    return Ok(());
                }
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
                if !items.cut() {
                    let tail = filter.as_mut().map_or_else(String::new, |f| f.flush());
                    sentences.send(senders, &tail, true).await;
                }
                return end.transpose().map(|_| ());
            }
        };
        senders = sentences.send(senders, &piece, boundary).await;
    }
    Ok(())
}

pub(super) async fn send_piece(
    senders: Vec<mpsc::Sender<String>>,
    piece: &str,
) -> Vec<mpsc::Sender<String>> {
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
    use crate::model::hook::{BlockOptions, ModifyOptions};
    use crate::model::{ChannelId, ChannelType, EventSource, RoomEvent, RoomId, TextContent};

    #[tokio::test]
    async fn unhooked_synthesis_receives_sentences_instead_of_model_tokens()
    -> Result<(), ChannelError> {
        let (tx, mut rx) = mpsc::channel(8);
        let items = [
            "Hi",
            ". The tem",
            "perature is 21",
            ".",
            "5 degrees.",
            " It is",
            " sunny",
        ]
        .into_iter()
        .map(|s| Ok(StreamItem::Text(s.into())))
        .collect();
        distribute(
            DeliveryStream::scripted(items, false),
            vec![tx],
            None,
            None,
            None,
        )
        .await?;
        assert_eq!(
            rx.recv().await.as_deref(),
            Some("Hi. The temperature is 21.5 degrees.")
        );
        assert_eq!(rx.recv().await.as_deref(), Some(" It is sunny"));
        assert!(rx.recv().await.is_none());
        Ok(())
    }

    // Python: tests/test_voice_stream_before_tts.py::test_the_hook_runs_once_per_sentence_for_every_session
    #[tokio::test]
    async fn sentence_decisions_are_shared_and_blocked_words_never_reach_a_listener()
    -> Result<(), ChannelError> {
        use crate::{
            HookOptions, HookTrigger, RoomKit, RoomKitOptions, model::HookResult, voice::TtsText,
        };
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let kit: RoomKit = RoomKit::new(RoomKitOptions::default());
        let room = kit
            .create_room(crate::CreateRoomOptions::default())
            .await?
            .id;
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        kit.hook(
            HookTrigger::BeforeTts,
            move |piece: TtsText<true>, _: crate::model::RoomContext| {
                count.fetch_add(1, Ordering::SeqCst);
                async move {
                    if piece.0 == "Secret." {
                        HookResult::block("private", BlockOptions::default())
                    } else {
                        HookResult::modify(
                            TtsText::<true>(piece.0.to_uppercase()),
                            ModifyOptions::default(),
                        )
                    }
                }
            },
            HookOptions::default(),
        )?;
        let hooks =
            kit.inner
                .wiring()
                .channel_hooks(&room, &ChannelId::new("phone")?, &ChannelType::VOICE);
        let (a, mut first) = mpsc::channel(4);
        let (b, mut second) = mpsc::channel(4);
        let items = ["Sec", "ret. Hel", "lo!"]
            .into_iter()
            .map(|s| Ok(StreamItem::Text(s.into())))
            .collect();
        distribute(
            DeliveryStream::scripted(items, false),
            vec![a, b],
            None,
            Some(hooks),
            None,
        )
        .await?;
        for rx in [&mut first, &mut second] {
            assert_eq!(rx.recv().await.as_deref(), Some("HELLO!"));
            assert!(rx.recv().await.is_none());
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        kit.close().await?;
        Ok(())
    }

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
            None,
            None,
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
