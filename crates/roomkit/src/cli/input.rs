//! A single reader owns stdin. A blocking read cannot be cancelled portably
//! and must not keep Tokio's blocking pool alive on shutdown.

use std::io;
use std::sync::{LazyLock, mpsc};

use tokio::sync::oneshot;

type Line = io::Result<Option<String>>;
type Reply = oneshot::Sender<Line>;

pub(super) struct Reader(mpsc::Sender<Reply>);

impl Reader {
    pub(super) fn stdin() -> io::Result<&'static Self> {
        static STDIN: LazyLock<io::Result<Reader>> =
            LazyLock::new(|| Reader::new(|line| io::stdin().read_line(line)));
        STDIN
            .as_ref()
            .map_err(|error| io::Error::new(error.kind(), error.to_string()))
    }

    pub(super) fn new(
        mut input: impl FnMut(&mut String) -> io::Result<usize> + Send + 'static,
    ) -> io::Result<Self> {
        let (send, requests) = mpsc::channel::<Reply>();
        std::thread::Builder::new()
            .name("cli-input".into())
            .spawn(move || {
                while let Ok(reply) = requests.recv() {
                    if reply.is_closed() {
                        continue;
                    }
                    let mut line = String::new();
                    let result = match input(&mut line) {
                        Ok(0) => Ok(None),
                        Ok(_) => Ok(Some(line)),
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(None),
                        Err(error) => Err(error),
                    };
                    deliver(&requests, reply, result);
                }
            })?;
        Ok(Self(send))
    }

    // Request one line per prompt so quit never consumes the next command.
    pub(super) fn request(&self) -> io::Result<oneshot::Receiver<Line>> {
        let (send, receive) = oneshot::channel();
        self.0
            .send(send)
            .map_err(|_| io::Error::other("terminal reader stopped"))?;
        Ok(receive)
    }
}

// A replacement prompt can already be waiting when the cancelled read
// returns. Never buffer orphaned text for a session that starts later.
fn deliver(requests: &mpsc::Receiver<Reply>, mut reply: Reply, mut line: Line) {
    while let Err(undelivered) = reply.send(line) {
        let Ok(next) = requests.try_recv() else {
            return;
        };
        reply = next;
        line = undelivered;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelling_a_prompt_does_not_consume_the_next_prompts_line() {
        let (started, reading) = oneshot::channel();
        let mut started = Some(started);
        let (write, input) = mpsc::channel::<String>();
        let reader = Reader::new(move |line| {
            if let Some(notify) = started.take() {
                notify.send(()).unwrap();
            }
            *line = input.recv().unwrap();
            Ok(line.len())
        })
        .unwrap();
        let first = reader.request().unwrap();
        reading.await.unwrap();
        drop(first);
        let second = reader.request().unwrap();
        write.send("hello".into()).unwrap();
        write.send("quit".into()).unwrap();
        assert_eq!(second.await.unwrap().unwrap().as_deref(), Some("hello"));
        assert_eq!(
            reader.request().unwrap().await.unwrap().unwrap().as_deref(),
            Some("quit")
        );
    }
}
