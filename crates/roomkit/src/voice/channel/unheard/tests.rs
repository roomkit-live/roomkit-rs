use super::*;
use crate::clock::TokioClock;
use futures_util::FutureExt;
use tokio::time::advance;

fn session() -> Unheard {
    Unheard::new(Some(Arc::new(TokioClock)), None)
}

#[tokio::test(start_paused = true)]
async fn use_the_original_onset_when_routing_during_speech() {
    let turns = session();
    turns.start(false);
    advance(Duration::from_millis(250)).await;
    let turn = turns.register();
    let input = EventId::new("first").unwrap();
    turn.bind(Some(input.clone()), None);
    let audio = turns.first_audio(Some(&input)).unwrap();
    assert!(audio.admit().now_or_never().is_none());
    advance(Duration::from_millis(50)).await;
    turns.end(true);
    let segment = turns.next_final().unwrap();
    assert!(audio.admit().now_or_never().is_none());
    assert!(turns.resolve(&segment, true));
    assert!(turn.superseded());
    assert!(audio.cancelled().now_or_never().is_some());
    assert!(audio.admit().now_or_never().is_none());
}

#[tokio::test(start_paused = true)]
async fn separate_short_sounds_and_the_gap_do_not_add_up() {
    let turns = session();
    let turn = turns.register();
    turns.start(false);
    advance(Duration::from_millis(299)).await;
    turns.end(true);
    advance(Duration::from_secs(1)).await;
    turns.start(false);
    assert!(!turns.resolve(&turns.next_final().unwrap(), true));
    assert!(turns.held());
    advance(Duration::from_millis(100)).await;
    turns.end(true);
    assert!(!turns.resolve(&turns.next_final().unwrap(), true));
    assert!(!turns.held());
    assert!(!turn.superseded());
}

#[tokio::test(start_paused = true)]
async fn rejected_or_empty_speech_releases_only_its_own_hold() {
    let turns = session();
    let _turn = turns.register();
    turns.start(false);
    advance(Duration::from_secs(1)).await;
    turns.end(true);
    turns.start(false);
    turns.end(true);
    let first = turns.next_final().unwrap();
    let second = turns.next_final().unwrap();
    assert!(!turns.resolve(&first, false));
    assert!(turns.held());
    assert!(!turns.resolve(&second, false));
    assert!(!turns.held());
    turns.start(false);
    turns.end(false);
    assert!(turns.next_final().is_none());
    assert!(!turns.held());
}

#[tokio::test]
async fn only_the_matching_write_can_claim_audio_while_binding() {
    let turns = session();
    let registration = turns.register();
    let input = EventId::new("first").unwrap();
    let other = EventId::new("other").unwrap();
    let early = turns.first_audio(Some(&other)).unwrap();
    assert!(early.admit().now_or_never().is_none());
    registration.bind(Some(input.clone()), None);
    turns.start(false);
    assert!(early.admit().now_or_never().is_some());
    let own = turns.first_audio(Some(&input)).unwrap();
    assert!(own.admit().now_or_never().is_none());
    turns.end(false);
    assert!(own.admit().now_or_never().is_some());
}

#[tokio::test]
async fn audible_speech_and_unrelated_writes_are_never_held() {
    let turns = session();
    let turn = turns.register();
    let input = EventId::new("first").unwrap();
    turn.bind(Some(input.clone()), None);
    turns.start(true);
    assert!(!turns.held());
    turns.end(true);
    assert!(turns.next_final().is_none());
    assert!(turns.first_audio(None).is_none());
    assert!(
        turns
            .first_audio(Some(&EventId::new("other").unwrap()))
            .is_none()
    );
    turns.first_audio(Some(&input)).unwrap().admit().await;
    turns.start(false);
    assert!(!turns.held());
    turns.end(true);
    assert!(turns.next_final().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_late_final_and_discard_cannot_cancel_the_next_turn() {
    let turns = session();
    let old = turns.register();
    turns.start(false);
    advance(Duration::from_secs(1)).await;
    turns.end(true);
    let current = turns.register();
    turns.start(false);
    drop(old);
    assert!(!turns.resolve(&turns.next_final().unwrap(), true));
    assert!(!current.superseded());
    assert!(turns.held());
    turns.end(false);
    assert!(!turns.held());
}

#[tokio::test(start_paused = true)]
async fn a_short_second_turn_does_not_let_the_first_play_during_a_third() {
    let turns = session();
    let a = turns.register();
    let input = EventId::new("first").unwrap();
    a.bind(Some(input.clone()), None);
    let audio = turns.first_audio(Some(&input)).unwrap();

    turns.start(false);
    advance(Duration::from_millis(50)).await;
    turns.end(true);
    assert!(!turns.resolve(&turns.next_final().unwrap(), true));
    let b = turns.register();
    b.bind(Some(EventId::new("second").unwrap()), None);

    turns.start(false);
    assert!(audio.admit().now_or_never().is_none());
    let delayed = turns.first_audio(Some(&input)).unwrap();
    assert!(delayed.admit().now_or_never().is_none());
    turns.end(true);
    assert!(audio.admit().now_or_never().is_none());
    assert!(!turns.resolve(&turns.next_final().unwrap(), false));
    assert!(audio.admit().now_or_never().is_some());
}
