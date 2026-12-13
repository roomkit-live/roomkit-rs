//! Subscribe the channel to its two peers without retaining it.
use super::{Inner, Signal, lock};
use roomkit::voice::VoiceSession;
use std::sync::Arc;

impl Inner {
    pub(super) fn unsubscribe_with(&self, remove: Option<Box<dyn FnOnce() + Send>>) {
        if let Some(remove) = remove {
            let mut unsubscribe = lock(&self.unsubscribe);
            let earlier = unsubscribe.take();
            *unsubscribe = Some(Box::new(move || {
                remove();
                if let Some(earlier) = earlier {
                    earlier();
                }
            }));
        }
    }

    pub(crate) fn subscribe_flows(self: &Arc<Self>) {
        self.subscribe_delegations();
        let weak = Arc::downgrade(self);
        let remove = self
            .transport
            .on_audio_received(Arc::new(move |session, bytes| {
                let inner = weak.upgrade();
                Box::pin(async move {
                    if let Some(inner) = inner
                        && let Some(entry) = inner.entry(&session)
                    {
                        inner.client_audio(&entry, bytes).await?;
                    }
                    Ok(())
                })
            }));
        self.unsubscribe_with(remove);
        self.wire_audio();
        let weak = Arc::downgrade(self);
        let dispatch =
            move |session: Arc<VoiceSession>, signal| -> roomkit::voice::VoiceFuture<'static> {
                let inner = weak.upgrade();
                Box::pin(async move {
                    if let Some(inner) = inner
                        && let Some(entry) = inner.entry(&session)
                    {
                        inner.receive_signal(&entry, signal).await?;
                    }
                    Ok(())
                })
            };
        let audio = dispatch.clone();
        self.provider
            .on_audio(Arc::new(move |s, b| audio(s, Signal::Audio(b, 0))));
        let weak = Arc::downgrade(self);
        self.provider
            .on_transcription(Arc::new(move |session, text, role, done| {
                let target = weak.upgrade().and_then(|inner| {
                    let entry = inner.entry(&session)?;
                    let words = super::Words::received(&entry, text, role, done);
                    Some((inner, entry, words))
                });
                Box::pin(async move {
                    if let Some((inner, entry, words)) = target {
                        inner
                            .receive_signal(&entry, Signal::Transcription(words))
                            .await?;
                    }
                    Ok(())
                })
            }));
        let start = dispatch.clone();
        self.provider
            .on_speech_start(Arc::new(move |s| start(s, Signal::Speech(true))));
        let end = dispatch.clone();
        self.provider
            .on_speech_end(Arc::new(move |s| end(s, Signal::Speech(false))));
        let start = dispatch.clone();
        self.provider
            .on_response_start(Arc::new(move |s| start(s, Signal::Response(true))));
        self.provider
            .on_response_end(Arc::new(move |s| dispatch(s, Signal::Response(false))));
    }
}
