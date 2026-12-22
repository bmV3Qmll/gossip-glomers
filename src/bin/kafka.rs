use anyhow::{Context, Ok};
use flyio::{Handle, Message};
use fnv::FnvHasher;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap, hash_map::Entry},
    hash::Hasher,
    sync::{Arc, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};

const FETCH_TIMEOUT: Duration = Duration::from_millis(300);
const LIN_KV: &str = "lin-kv";

type FetchResult = (String, Vec<usize>);
type FetchBatch = Vec<FetchResult>;
type ConcurrentLog = Arc<Mutex<HashMap<String, Vec<usize>>>>;
type ConcurrentCommit = Arc<Mutex<HashMap<String, usize>>>;

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum KafkaRequest {
    Send { key: String, msg: usize },
    Poll { offsets: BTreeMap<String, usize> },
    CommitOffsets { offsets: BTreeMap<String, usize> },
    ListCommittedOffsets { keys: Vec<String> },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum KafkaResponse {
    SendOk {
        offset: usize,
    },
    PollOk {
        msgs: BTreeMap<String, Vec<(usize, usize)>>,
    },
    CommitOffsetsOk,
    ListCommittedOffsetsOk {
        offsets: BTreeMap<String, usize>,
    },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum LeaderRequest {
    Send { key: String, msg: usize },
    Poll { offsets: BTreeMap<String, usize> },
}

struct KafkaHandler {
    logs: ConcurrentLog,
    commits: ConcurrentCommit,
}

impl Handle for KafkaHandler {
    type Request = KafkaRequest;

    fn handle(&self, request: Message<Value>) -> anyhow::Result<()> {
        let payload = self.convert(request.body.payload)?;
        match payload {
            KafkaRequest::Send { key, msg } => {
                let dst = request.src;
                let msg_id = request.body.id;
                let leader = leader_for(&key);
                let node = flyio::node();
                if leader == node.node_id {
                    let mut logs = self.logs.lock().unwrap();
                    let log = logs.entry(key).or_default();
                    let offset = log.len();
                    log.push(msg);

                    node.response(&dst, msg_id, Box::new(KafkaResponse::SendOk { offset }))?;
                } else {
                    node.request_once(
                        leader,
                        LeaderRequest::Send { key, msg },
                        ProxyHandler {
                            client: dst,
                            client_msg_id: msg_id,
                        },
                    )?;
                }

                Ok(())
            }
            KafkaRequest::Poll { offsets } => {
                let logs = Arc::clone(&self.logs);
                thread::spawn(move || {
                    let misses: BTreeMap<String, Vec<(String, usize)>> = {
                        let node_id = &flyio::node().node_id;
                        let logs = logs.lock().unwrap();
                        offsets
                            .keys()
                            .map(|key| (key, leader_for(key)))
                            .filter(|(key, leader)| leader != node_id && !logs.contains_key(*key))
                            .fold(BTreeMap::new(), |mut acc, (key, leader)| {
                                acc.entry(leader).or_default().push((key.clone(), 0));
                                acc
                            })
                    };

                    if !misses.is_empty() {
                        Self::fetch_from_leaders(&logs, misses);
                    }

                    let msgs = Self::build_poll_response(&logs, &offsets);
                    let resp = Box::new(KafkaResponse::PollOk { msgs });
                    let _ = flyio::node().response(&request.src, request.body.id, resp);
                });

                Ok(())
            }
            KafkaRequest::ListCommittedOffsets { keys } => {
                let commits = Arc::clone(&self.commits);
                thread::spawn(move || {
                    let offsets = thread::scope(|s| {
                        keys.iter()
                            .map(|k| {
                                let commits = Arc::clone(&commits);
                                let key = k.clone();
                                s.spawn(move || {
                                    Self::read_committed(&commits, &key)
                                        .map(|v| v.map(|v| (key, v)))
                                })
                            })
                            .collect::<Vec<_>>()
                            .into_iter()
                            .map(|h| {
                                h.join().unwrap_or_else(|_| {
                                    Err(anyhow::anyhow!("read worker panicked"))
                                })
                            })
                            .filter_map(Result::transpose) // drop keys with no value
                            .collect::<anyhow::Result<BTreeMap<_, _>>>()
                    })
                    .unwrap_or_default();
                    let resp = Box::new(KafkaResponse::ListCommittedOffsetsOk { offsets });
                    let _ = flyio::node().response(&request.src, request.body.id, resp);
                });

                Ok(())
            }
            KafkaRequest::CommitOffsets { offsets } => {
                let commits = Arc::clone(&self.commits);
                thread::spawn(move || {
                    if let Err(e) = thread::scope(|s| {
                        offsets
                            .iter()
                            .map(|(k, &n)| {
                                let commits = Arc::clone(&commits);
                                s.spawn(move || Self::commit_key(&commits, k, n))
                            })
                            .collect::<Vec<_>>()
                            .into_iter()
                            .map(|h| {
                                h.join().unwrap_or_else(|_| {
                                    Err(anyhow::anyhow!("commit worker panicked"))
                                })
                            })
                            .collect::<anyhow::Result<()>>()
                    }) {
                        eprintln!("fail to commit offsets: {e:#}");
                    }

                    let _ = flyio::node().response(
                        &request.src,
                        request.body.id,
                        Box::new(KafkaResponse::CommitOffsetsOk),
                    );
                });

                Ok(())
            }
        }
    }
}

impl KafkaHandler {
    fn new() -> Self {
        Self {
            logs: Arc::new(Mutex::new(HashMap::new())),
            commits: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn refresh_caches(logs: &ConcurrentLog) {
        let misses: BTreeMap<String, Vec<(String, usize)>> = {
            let node_id = &flyio::node().node_id;
            let logs = logs.lock().unwrap();
            logs.iter()
                .map(|(key, msgs)| (key, leader_for(key), msgs.len()))
                .filter(|(_key, leader, _offset)| leader != node_id)
                .fold(BTreeMap::new(), |mut acc, (key, leader, offset)| {
                    acc.entry(leader).or_default().push((key.clone(), offset));
                    acc
                })
        };

        Self::fetch_from_leaders(logs, misses);
    }

    fn fetch_from_leaders(logs: &ConcurrentLog, misses: BTreeMap<String, Vec<(String, usize)>>) {
        let (tx, rx) = mpsc::channel();
        let offsets = Self::dispatch_fetch_requests(misses, tx);
        let fetched = Self::collect_fetch_results(rx);
        Self::merge_fetched_logs(logs, offsets, fetched);
    }

    fn dispatch_fetch_requests(
        misses: BTreeMap<String, Vec<(String, usize)>>,
        tx: mpsc::Sender<FetchBatch>,
    ) -> BTreeMap<String, usize> {
        let node = flyio::node();
        let mut offsets = BTreeMap::new();
        for (leader, polls) in misses {
            let keys = polls.iter().map(|(key, _)| key.clone()).collect();
            offsets.extend(polls.iter().cloned());
            let payload = LeaderRequest::Poll {
                offsets: polls.into_iter().collect(),
            };

            let handler = FetchHandler {
                keys,
                done: tx.clone(),
            };

            let _ = node.request_once(leader, payload, handler);
        }

        // tx is dropped when this function returns.
        // The receiver closes after all handlers finish.
        offsets
    }

    fn collect_fetch_results(rx: mpsc::Receiver<FetchBatch>) -> Vec<FetchResult> {
        let deadline = Instant::now() + FETCH_TIMEOUT;
        let mut fetched = Vec::new();
        while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
            match rx.recv_timeout(remaining) {
                Result::Ok(batch) => fetched.extend(batch),
                Err(_) => break,
            }
        }

        fetched
    }

    fn merge_fetched_logs(
        logs: &ConcurrentLog,
        offsets: BTreeMap<String, usize>,
        fetched: Vec<FetchResult>,
    ) {
        for (key, run) in fetched {
            let Some(&offset) = offsets.get(&key) else {
                continue;
            };

            let mut logs = logs.lock().unwrap();
            match logs.entry(key) {
                Entry::Vacant(entry) => {
                    entry.insert(run);
                }
                Entry::Occupied(mut entry) => {
                    let current = entry.get_mut();
                    if current.is_empty() {
                        *current = run;
                        return;
                    }

                    // Cannot safely append if there is a gap.
                    if current.len() < offset {
                        return;
                    }

                    // Preserve data added concurrently while fetching.
                    let overlap = current.len() - offset;
                    if overlap <= run.len() && current[offset..] == run[..overlap] {
                        current.extend_from_slice(&run[overlap..]);
                    }
                }
            }
        }
    }

    fn build_poll_response(
        logs: &ConcurrentLog,
        offsets: &BTreeMap<String, usize>,
    ) -> BTreeMap<String, Vec<(usize, usize)>> {
        offsets
            .iter()
            .filter_map(|(key, &o)| {
                let msgs: Vec<(usize, usize)> = logs
                    .lock()
                    .unwrap()
                    .get(key)?
                    .get(o..)? // None when o is past the end
                    .iter()
                    .enumerate()
                    .map(|(i, &m)| (o + i, m))
                    .collect();
                (!msgs.is_empty()).then(|| (key.clone(), msgs))
            })
            .collect()
    }

    fn commit_key(commits: &ConcurrentCommit, key: &str, new_offset: usize) -> anyhow::Result<()> {
        loop {
            let cached_offset = commits
                .lock()
                .unwrap()
                .get(key)
                .copied()
                .unwrap_or_default();
            if new_offset <= cached_offset {
                return Ok(());
            }

            let cas = LinKvRequest::Cas {
                key: format!("commit/{key}"),
                from: cached_offset,
                to: new_offset,
                create_if_not_exists: cached_offset == 0,
            };

            if let Some(value) = Self::request_kv(cas)? {
                Self::raise_lb(commits, key, value);
            } else {
                Self::raise_lb(commits, key, new_offset);
                return Ok(());
            }
        }
    }

    fn raise_lb(commits: &ConcurrentCommit, key: &str, v: usize) {
        commits
            .lock()
            .unwrap()
            .entry(key.to_owned())
            .and_modify(|lb| *lb = (*lb).max(v))
            .or_insert(v);
    }

    fn request_kv(req: LinKvRequest) -> anyhow::Result<Option<usize>> {
        let (tx, rx) = mpsc::channel();
        let node = flyio::node();
        node.request_once(LIN_KV.to_string(), req, LinKvHandler { done: tx })?;
        let result = rx
            .recv_timeout(FETCH_TIMEOUT)
            .context("lin-kv request failed or timed out")?;

        Ok(result)
    }

    fn read_committed(commits: &ConcurrentCommit, key: &str) -> anyhow::Result<Option<usize>> {
        let req = LinKvRequest::Read {
            key: format!("commit/{key}"),
        };

        if let Some(value) = Self::request_kv(req)? {
            Self::raise_lb(commits, key, value);
            Ok(Some(value))
        } else {
            Ok(None)
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum LeaderSendResponse {
    SendOk { offset: usize },
}

struct ProxyHandler {
    client: String,
    client_msg_id: usize,
}

impl Handle for ProxyHandler {
    type Request = LeaderSendResponse;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        let LeaderSendResponse::SendOk { offset } = self.convert(request.body.payload)?;
        let node = flyio::node();
        node.response(
            &self.client,
            self.client_msg_id,
            Box::new(KafkaResponse::SendOk { offset }),
        )?;
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum LeaderPollResponse {
    PollOk {
        msgs: BTreeMap<String, Vec<(usize, usize)>>,
    },
}

/// One per leader. Dropping it (after `handle`, or if the request never goes out)
/// drops its Sender clone, which is how the main thread knows this leader is done.
struct FetchHandler {
    keys: Vec<String>,
    done: mpsc::Sender<FetchBatch>,
}

impl Handle for FetchHandler {
    type Request = LeaderPollResponse;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        let LeaderPollResponse::PollOk { mut msgs } = self.convert(request.body.payload)?;
        let runs = self
            .keys
            .iter()
            .map(|k| {
                // Missing key => empty entry
                let run = msgs
                    .remove(k)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|(_, m)| m)
                    .collect();
                (k.clone(), run)
            })
            .collect();
        self.done
            .send(runs)
            .map_err(|_| anyhow::anyhow!("poll already finished, dropping late fetch"))
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum LinKvRequest {
    Read {
        key: String,
    },
    Cas {
        key: String,
        from: usize,
        to: usize,
        create_if_not_exists: bool,
    },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum LinKvResponse {
    ReadOk { value: usize },
    CasOk,
    Error { code: usize, text: String },
}

struct LinKvHandler {
    done: mpsc::Sender<Option<usize>>,
}

impl Handle for LinKvHandler {
    type Request = LinKvResponse;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        let resp = self.convert(request.body.payload)?;
        let result = match resp {
            LinKvResponse::ReadOk { value } => Some(value),
            LinKvResponse::CasOk => None,
            LinKvResponse::Error { code: 22, text } => {
                extract_current_from_precondition_error_message(&text)
            }
            LinKvResponse::Error { code: 20, .. } => {
                eprint!("key does not exist");
                None
            }
            other => anyhow::bail!("unexpected lin-kv read response: {other:?}"),
        };

        self.done
            .send(result)
            .map_err(|_| anyhow::anyhow!("lin-kv caller timeout"))
    }
}

fn fnv_hash(key: &str) -> u64 {
    let mut hasher = FnvHasher::default();
    hasher.write(key.as_bytes());
    hasher.finish()
}

fn leader_for(key: &str) -> String {
    let node = flyio::node();
    let index = fnv_hash(key) as usize % node.node_ids.len();
    node.node_ids[index].clone()
}

fn extract_current_from_precondition_error_message(text: &str) -> Option<usize> {
    text.split_whitespace()
        .nth(2)
        .and_then(|s| s.parse::<usize>().ok())
}

fn main() {
    let handler = Arc::new(KafkaHandler::new());
    let logs = Arc::clone(&handler.logs);
    thread::spawn(move || {
        loop {
            thread::sleep(FETCH_TIMEOUT);
            KafkaHandler::refresh_caches(&logs);
        }
    });

    flyio::serve(handler.as_ref()).unwrap();
}
