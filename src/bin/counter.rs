use std::time::Duration;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

use flyio::{Handle, Message};
use serde::{Deserialize, Serialize};

const SEQ_KV: &str = "seq-kv";
const VALUE_KEY: &str = "n";

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum CounterRequest {
    Add { delta: usize },
    Read,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum CounterResponse {
    AddOk,
    ReadOk { value: usize },
}

struct CounterHandler {
    last_seen: Arc<AtomicUsize>,
    accumulation: Arc<AtomicUsize>,
}

impl CounterHandler {
    fn new() -> Self {
        let last_seen = Arc::new(AtomicUsize::new(0));
        let accumulation = Arc::new(AtomicUsize::new(0));
        let sync_last_seen = Arc::clone(&last_seen);
        let sync_accumulation = Arc::clone(&accumulation);
        thread::spawn(move || {
            loop {
                let current = sync_last_seen.load(Ordering::Relaxed);
                let delta = sync_accumulation.load(Ordering::Relaxed);
                let to_add = delta != 0;
                let (from, to) = if to_add {
                    (current, current + delta)
                } else {
                    (0, 0)
                };
                flyio::node()
                    .request_once(
                        SEQ_KV.to_string(),
                        SeqKvRequest::Cas {
                            key: VALUE_KEY.to_string(),
                            from,
                            to,
                            create_if_not_exists: to_add,
                        },
                        SyncHandler {
                            last_seen: Arc::clone(&sync_last_seen),
                            accumulation: Arc::clone(&sync_accumulation),
                            current,
                            delta,
                        },
                    )
                    .unwrap();
                std::thread::sleep(Duration::from_millis(rand::random_range(200..=400)));
            }
        });
        Self {
            last_seen,
            accumulation,
        }
    }
}

impl Handle for CounterHandler {
    type Request = CounterRequest;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        let payload = self.convert(request.body.payload)?;
        let resp = match payload {
            CounterRequest::Add { delta } => {
                self.accumulation.fetch_add(delta, Ordering::Relaxed);
                CounterResponse::AddOk
            }
            CounterRequest::Read => CounterResponse::ReadOk {
                value: self.last_seen.load(Ordering::Relaxed),
            },
        };

        flyio::node().response(&request.src, request.body.id, Box::new(resp))?;

        Ok(())
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum SeqKvRequest {
    Cas {
        key: String,
        from: usize,
        to: usize,
        create_if_not_exists: bool,
    },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum SeqKvResponse {
    CasOk,
    Error { code: usize, text: String },
}

struct SyncHandler {
    last_seen: Arc<AtomicUsize>,
    accumulation: Arc<AtomicUsize>,
    current: usize,
    delta: usize,
}

impl Handle for SyncHandler {
    type Request = SeqKvResponse;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        let payload = self.convert(request.body.payload)?;
        match payload {
            SeqKvResponse::CasOk => {
                self.update_last_seen(self.current + self.delta);
                self.accumulation.fetch_sub(self.delta, Ordering::Relaxed);
            }
            SeqKvResponse::Error { code: 22, text } => {
                extract_current_from_precondition_error_message(&text)
                    .inspect(|&value| self.update_last_seen(value));
            }
            _ => {}
        }

        Ok(())
    }
}

impl SyncHandler {
    fn update_last_seen(&self, value: usize) {
        if let Err(actual) = self.last_seen.compare_exchange(
            self.current,
            value,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            eprintln!(
                "Request lagged behind: expected {}, but last_seen is now {}",
                self.current, actual
            );
        }
    }
}

fn extract_current_from_precondition_error_message(text: &str) -> Option<usize> {
    text.split_whitespace()
        .nth(2)
        .and_then(|s| s.parse::<usize>().ok())
}

fn main() {
    let handler = CounterHandler::new();
    flyio::serve(&handler).unwrap();
}
