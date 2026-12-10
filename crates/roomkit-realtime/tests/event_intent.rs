//! Where a provider places an event the application reports (RFC §12.4).
use roomkit_realtime::{
    EVENT_INTENT, MockRealtimeProvider, MockRealtimeProviderOptions, RealtimeVoiceProvider,
    placed_intent,
};

#[test]
fn an_event_is_placed_where_the_provider_takes_information() {
    let provider = MockRealtimeProvider::new(MockRealtimeProviderOptions::default());
    assert_eq!(provider.event_role(), "system");
    assert_eq!(placed_intent(&provider, EVENT_INTENT), "system");
    assert_eq!(placed_intent(&provider, "user"), "user");
    assert_eq!(placed_intent(&provider, "assistant"), "assistant");
}
