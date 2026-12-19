//! Classic input, commands, cancellation and room selection.

use std::io::BufRead;
use std::sync::atomic::{AtomicBool, Ordering};

use super::*;
use crate::cli::{input::Reader, run::Line};
use crate::model::Visibility;

// Python: test_command_failure_does_not_end_the_loop, test_command_is_awaited_by_the_loop,
// test_visibility_scopes_the_question_and_its_answer, test_address_hook_runs_after_content_factory
#[tokio::test]
async fn only_accepted_lines_are_sent_with_their_response_scope() {
    let (cli, output) = terminal();
    let mut lines = &b"   \nbad\n/do   something\nconsume\n hi \nEXIT\nafter\n"[..];
    let called = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&called);
    let mut options = CliRunOptions {
        sender_id: "person".into(),
        welcome: Some("Welcome!".into()),
        visibility: Some(Arc::new(|line| {
            Some(
                if line == "bad" {
                    "transport,agent"
                } else {
                    "transport"
                }
                .into(),
            )
        })),
        content_factory: Some(Arc::new(|line| {
            (line != "consume").then(|| TextContent::new(line).into())
        })),
        addressed_to: Some(Arc::new(|line| {
            assert_eq!(line, "hi");
            Some(vec![ChannelId::new("bot").unwrap()])
        })),
        ..CliRunOptions::default()
    };
    options.commands.get_or_insert_default().insert(
        "/do".into(),
        Arc::new(move |argument| {
            let flag = Arc::clone(&flag);
            Box::pin(async move {
                tokio::task::yield_now().await;
                assert_eq!(argument, "something");
                flag.store(true, Ordering::SeqCst);
                Err("command failed".into())
            })
        }),
    );
    let mut submitted = Vec::new();
    cli.read_lines(
        &Reader::new(move |line| lines.read_line(line)).unwrap(),
        &options,
        |message| {
            assert!(called.load(Ordering::SeqCst));
            submitted.push(message);
            ready(Ok(()))
        },
    )
    .await
    .unwrap();
    assert_eq!(submitted.len(), 1);
    let message = &submitted[0];
    assert_eq!(message.visibility, Visibility::Transport);
    assert_eq!(message.response_visibility, Some(Visibility::Transport));
    assert_eq!(
        message.addressed_to,
        Some(vec![ChannelId::new("bot").unwrap()])
    );
    assert_eq!(message.sender_id, "person");
    assert!(
        output
            .lock()
            .unwrap()
            .starts_with("Welcome!\nYou: You: \n(not sent: ")
    );
}

// Python: test_invalid_command_visibility_keeps_arguments_private
#[tokio::test]
async fn invalid_command_visibility_keeps_arguments_private() {
    let (cli, output) = terminal();
    let mut options = CliRunOptions {
        visibility: Some(Arc::new(|line| Some(format!("transport,{line}")))),
        ..CliRunOptions::default()
    };
    options.commands.get_or_insert_default().insert(
        "/do".into(),
        Arc::new(|_| panic!("invalid visibility must block the command")),
    );
    assert!(matches!(
        cli.prepare(&options, "/do private").unwrap(),
        Line::Skip
    ));
    let display = output.lock().unwrap();
    assert!(display.contains("not sent"));
    assert!(!display.contains("private"));
}

// Python: test_visibility_scopes_the_question_and_its_answer
#[tokio::test]
async fn a_list_of_channels_scopes_both_directions() {
    let (cli, _) = terminal();
    let options = CliRunOptions {
        visibility: Some(Arc::new(|_| Some("cli,bot".into()))),
        ..CliRunOptions::default()
    };
    let Line::Send(input) = cli.prepare(&options, "private").unwrap() else {
        panic!("expected a message")
    };
    let scope = Visibility::channels([cli.channel_id(), ChannelId::new("bot").unwrap()]).unwrap();
    assert_eq!(input.visibility, scope);
    assert_eq!(input.response_visibility, Some(scope));
}

#[tokio::test]
async fn a_visible_prompt_owns_its_line_before_another_reader_can_request_it() {
    let (mut cli, _) = terminal();
    let mut lines = &b"hello\nquit\nquit\n"[..];
    let input = Arc::new(Reader::new(move |buffer| lines.read_line(buffer)).unwrap());
    let shared = Arc::clone(&input);
    let (send, waiting) = tokio::sync::oneshot::channel();
    let send = Mutex::new(Some(send));
    cli.output = Arc::new(move |_| {
        // Simulate a second reader arriving as the first prompt is printed.
        if let Some(send) = send.lock().unwrap().take() {
            send.send(shared.request()?).unwrap();
        }
        Ok(())
    });
    let mut submitted = Vec::new();
    cli.read_lines(&input, &CliRunOptions::default(), |message| {
        submitted.push(message.content);
        ready(Ok(()))
    })
    .await
    .unwrap();
    let other = waiting.await.unwrap().await.unwrap().unwrap();
    assert_eq!(other.as_deref(), Some("quit\n"));
    assert_eq!(submitted, [EventContent::Text(TextContent::new("hello"))]);
}

#[tokio::test]
async fn eof_stops_the_reader() {
    let (cli, output) = terminal();
    cli.read_lines(
        &Reader::new(|_| Ok(0)).unwrap(),
        &CliRunOptions::default(),
        |_| ready(Err("unexpected submit".into())),
    )
    .await
    .unwrap();
    assert_eq!(&*output.lock().unwrap(), "You: \n");
}

// Python: test_run_routes_to_the_requested_room_when_the_terminal_is_shared
#[tokio::test]
async fn a_shared_terminal_sends_only_to_the_requested_room() {
    use crate::{
        AttachChannelOptions, CreateRoomOptions, GetTimelineOptions, RoomKit, RoomKitOptions,
    };
    let kit = RoomKit::new(RoomKitOptions::default());
    let (cli, _) = terminal();
    kit.register_channel(cli.clone()).unwrap();
    let first = RoomId::new("first").unwrap();
    let second = RoomId::new("second").unwrap();
    for room in [&first, &second] {
        kit.create_room(CreateRoomOptions {
            room_id: Some(room.clone()),
            ..CreateRoomOptions::default()
        })
        .await
        .unwrap();
        kit.attach_channel(room, &cli.channel_id(), AttachChannelOptions::default())
            .await
            .unwrap();
    }
    let mut input = &b"hello\nquit\n"[..];
    cli.run_with_reader(
        &kit,
        &second,
        &CliRunOptions::default(),
        &Reader::new(move |buffer| input.read_line(buffer)).unwrap(),
    )
    .await
    .unwrap();
    let options = CliRunOptions::default();
    assert!(
        cli.submit_line(&kit, &second, &options, "  next  ")
            .await
            .unwrap()
    );
    assert!(
        !cli.submit_line(&kit, &second, &options, " Quit ")
            .await
            .unwrap()
    );
    for (room, expected) in [
        (&first, vec![]),
        (&second, vec!["hello".to_owned(), "next".to_owned()]),
    ] {
        let events = kit
            .get_timeline(room, GetTimelineOptions::default())
            .await
            .unwrap();
        let messages: Vec<_> = events
            .iter()
            .filter(|row| row.r#type == EventType::Message)
            .map(CliChannel::extract_text)
            .collect();
        assert_eq!(messages, expected);
    }
    kit.close().await.unwrap();
}

#[tokio::test]
async fn queued_cli_input_captures_its_scope_and_recipient_at_entry() {
    let (cli, _) = terminal();
    let kit = crate::RoomKit::new(crate::RoomKitOptions::default());
    kit.register_channel(cli.clone()).unwrap();
    let room = kit
        .create_room(crate::CreateRoomOptions::default())
        .await
        .unwrap()
        .id;
    kit.attach_channel(
        &room,
        &cli.channel_id(),
        crate::AttachChannelOptions::default(),
    )
    .await
    .unwrap();
    let private = Arc::new(AtomicBool::new(true));
    let scope = Arc::clone(&private);
    let recipient = Arc::clone(&private);
    let options = CliRunOptions {
        visibility: Some(Arc::new(move |_| {
            scope.load(Ordering::SeqCst).then(|| "cli,bot".into())
        })),
        addressed_to: Some(Arc::new(move |_| {
            recipient
                .load(Ordering::SeqCst)
                .then(|| vec![ChannelId::new("bot").unwrap()])
        })),
        ..CliRunOptions::default()
    };
    let queued = cli.submit_line(&kit, &room, &options, "private");
    private.store(false, Ordering::SeqCst);
    assert!(queued.await.unwrap());
    let events = kit
        .get_timeline(&room, crate::GetTimelineOptions::default())
        .await
        .unwrap();
    let event = events
        .iter()
        .find(|row| row.r#type == EventType::Message)
        .unwrap();
    let bot = ChannelId::new("bot").unwrap();
    let scope = Visibility::channels([cli.channel_id(), bot.clone()]).unwrap();
    assert_eq!(event.visibility, scope);
    assert_eq!(event.response_visibility, Some(scope));
    assert_eq!(event.addressed_to, Some(vec![bot]));
    kit.close().await.unwrap();
}
