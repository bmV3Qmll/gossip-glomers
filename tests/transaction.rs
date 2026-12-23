//! Drives the `transaction` binary over the Maelstrom JSON protocol. The test plays the
//! network: it sends `init` and client `txn` requests, and answers the node's `seq-kv`
//! requests from an in-memory store shared by every node it spawns.

use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    io::{BufRead, BufReader, Write},
    process::{Child, ChildStdin, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, Receiver},
    },
    thread,
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(10);

/// A linearizable stand-in for Maelstrom's `seq-kv`, with the same error codes and texts.
#[derive(Clone, Default)]
struct FakeKv {
    store: Arc<Mutex<HashMap<String, Value>>>,
    /// Keys that read as missing until revealed, simulating a record whose writer sits
    /// between CAS A and CAS B.
    hidden: Arc<Mutex<HashSet<String>>>,
}

impl FakeKv {
    fn seed(&self, key: &str, value: Value) {
        self.store.lock().unwrap().insert(key.to_owned(), value);
    }

    fn get(&self, key: &str) -> Option<Value> {
        self.store.lock().unwrap().get(key).cloned()
    }

    fn hide(&self, key: &str) {
        self.hidden.lock().unwrap().insert(key.to_owned());
    }

    fn reveal(&self, key: &str) {
        self.hidden.lock().unwrap().remove(key);
    }

    fn handle(&self, body: &Value) -> Value {
        let key = body["key"].as_str().expect("seq-kv request has a key");
        let missing = json!({"type": "error", "code": 20, "text": "key does not exist"});
        let mut store = self.store.lock().unwrap();

        match body["type"].as_str() {
            Some("read") => {
                if self.hidden.lock().unwrap().contains(key) {
                    return missing;
                }
                match store.get(key) {
                    Some(value) => json!({"type": "read_ok", "value": value}),
                    None => missing,
                }
            }
            Some("cas") => {
                let from = &body["from"];
                let to = body["to"].clone();
                match store.get(key) {
                    Some(current) if current == from => {
                        store.insert(key.to_owned(), to);
                        json!({"type": "cas_ok"})
                    }
                    Some(current) => json!({
                        "type": "error",
                        "code": 22,
                        "text": format!("current value {current} is not {from}"),
                    }),
                    None if body["create_if_not_exists"] == true => {
                        store.insert(key.to_owned(), to);
                        json!({"type": "cas_ok"})
                    }
                    None => missing,
                }
            }
            other => panic!("unsupported seq-kv request: {other:?}"),
        }
    }
}

struct Node {
    id: String,
    child: Child,
    stdin: Arc<Mutex<ChildStdin>>,
    replies: Receiver<Value>,
    next_msg_id: AtomicUsize,
}

fn write_line(stdin: &Mutex<ChildStdin>, msg: &Value) {
    let mut stdin = stdin.lock().unwrap();
    let _ = writeln!(stdin, "{msg}");
    let _ = stdin.flush();
}

impl Node {
    /// Starts the binary and completes the `init` handshake.
    fn spawn(kv: &FakeKv, id: &str, node_ids: &[&str]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_transaction"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("can start the transaction binary");
        let stdin = Arc::new(Mutex::new(child.stdin.take().unwrap()));
        let stdout = child.stdout.take().unwrap();
        let (tx, replies) = mpsc::channel();

        {
            let stdin = Arc::clone(&stdin);
            let kv = kv.clone();
            thread::spawn(move || {
                for line in BufReader::new(stdout).lines() {
                    let Ok(line) = line else { break };
                    let msg: Value = serde_json::from_str(&line).expect("node emits JSON lines");
                    if msg["dest"] == "seq-kv" {
                        let mut body = kv.handle(&msg["body"]);
                        body["in_reply_to"] = msg["body"]["msg_id"].clone();
                        write_line(
                            &stdin,
                            &json!({"src": "seq-kv", "dest": msg["src"], "body": body}),
                        );
                    } else {
                        let _ = tx.send(msg);
                    }
                }
            });
        }

        let node = Node {
            id: id.to_owned(),
            child,
            stdin,
            replies,
            next_msg_id: AtomicUsize::new(2),
        };

        write_line(
            &node.stdin,
            &json!({
                "src": "c0",
                "dest": id,
                "body": {
                    "type": "init",
                    "msg_id": 1,
                    "node_id": id,
                    "node_ids": node_ids,
                },
            }),
        );
        let init_ok = node.replies.recv_timeout(TIMEOUT).expect("init_ok");
        assert_eq!(init_ok["body"]["type"], "init_ok");
        assert_eq!(init_ok["body"]["in_reply_to"], 1);

        node
    }

    fn send_txn(&self, txn: Value) -> usize {
        let msg_id = self.next_msg_id.fetch_add(1, Ordering::Relaxed);
        write_line(
            &self.stdin,
            &json!({
                "src": "c1",
                "dest": self.id,
                "body": {"type": "txn", "msg_id": msg_id, "txn": txn},
            }),
        );
        msg_id
    }

    fn recv_txn(&self, msg_id: usize) -> Value {
        let reply = self
            .replies
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for txn_ok");
        assert_eq!(reply["body"]["type"], "txn_ok", "reply: {reply}");
        assert_eq!(reply["body"]["in_reply_to"], msg_id, "reply: {reply}");
        reply["body"]["txn"].clone()
    }

    fn txn(&self, txn: Value) -> Value {
        let msg_id = self.send_txn(txn);
        self.recv_txn(msg_id)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_nodes(kv: &FakeKv, count: usize) -> Vec<Node> {
    let ids: Vec<String> = (1..=count).map(|i| format!("n{i}")).collect();
    let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    ids.iter().map(|id| Node::spawn(kv, id, &id_refs)).collect()
}

#[test]
fn reads_missing_key_as_null() {
    let kv = FakeKv::default();
    let nodes = spawn_nodes(&kv, 1);
    let node = &nodes[0];

    assert_eq!(node.txn(json!([["r", 1, null]])), json!([["r", 1, null]]));
    // Read-only transactions never claim a commit position.
    assert_eq!(kv.get("idx"), None);
}

#[test]
fn read_your_writes_within_a_transaction() {
    let kv = FakeKv::default();
    let nodes = spawn_nodes(&kv, 1);
    let node = &nodes[0];

    let result = node.txn(json!([
        ["r", 1, null],
        ["w", 1, 6],
        ["w", 1, 7],
        ["r", 1, null],
        ["r", 2, null],
    ]));

    assert_eq!(
        result,
        json!([
            ["r", 1, null],
            ["w", 1, 6],
            ["w", 1, 7],
            ["r", 1, 7],
            ["r", 2, null]
        ])
    );
    assert_eq!(kv.get("idx"), Some(json!(1)));
    assert_eq!(kv.get("commit/1"), Some(json!([[1, 6], [1, 7]])));
}

#[test]
fn later_transactions_observe_earlier_writes() {
    let kv = FakeKv::default();
    let nodes = spawn_nodes(&kv, 1);
    let node = &nodes[0];

    node.txn(json!([["w", 1, 5], ["w", 2, 9]]));
    node.txn(json!([["w", 1, 6]]));

    assert_eq!(
        node.txn(json!([["r", 1, null], ["r", 2, null]])),
        json!([["r", 1, 6], ["r", 2, 9]])
    );
    assert_eq!(kv.get("idx"), Some(json!(2)));
}

#[test]
fn applies_existing_commits_before_reading() {
    let kv = FakeKv::default();
    kv.seed("idx", json!(2));
    kv.seed("commit/1", json!([[1, 10]]));
    kv.seed("commit/2", json!([[2, 20], [1, 11]]));
    let nodes = spawn_nodes(&kv, 1);
    let node = &nodes[0];

    assert_eq!(
        node.txn(json!([
            ["r", 1, null],
            ["r", 2, null],
            ["w", 1, 7],
            ["r", 1, null]
        ])),
        json!([["r", 1, 11], ["r", 2, 20], ["w", 1, 7], ["r", 1, 7]])
    );
    assert_eq!(kv.get("idx"), Some(json!(3)));
    assert_eq!(kv.get("commit/3"), Some(json!([[1, 7]])));
}

#[test]
fn write_skips_positions_that_are_already_taken() {
    // `idx` lags behind a published record, so CAS B conflicts at position 1.
    let kv = FakeKv::default();
    kv.seed("commit/1", json!([[1, 4]]));
    let nodes = spawn_nodes(&kv, 1);
    let node = &nodes[0];

    assert_eq!(
        node.txn(json!([["r", 1, null], ["w", 2, 9]])),
        json!([["r", 1, 4], ["w", 2, 9]])
    );
    assert_eq!(kv.get("commit/1"), Some(json!([[1, 4]])));
    assert_eq!(kv.get("commit/2"), Some(json!([[2, 9]])));
    assert_eq!(kv.get("idx"), Some(json!(2)));
}

#[test]
fn waits_for_a_record_that_is_not_yet_published() {
    let kv = FakeKv::default();
    kv.seed("idx", json!(1));
    kv.seed("commit/1", json!([[1, 5]]));
    kv.hide("commit/1");
    let nodes = spawn_nodes(&kv, 1);
    let node = &nodes[0];

    let msg_id = node.send_txn(json!([["r", 1, null]]));
    assert!(
        node.replies
            .recv_timeout(Duration::from_millis(300))
            .is_err(),
        "must not answer before commit/1 is visible"
    );

    kv.reveal("commit/1");
    assert_eq!(node.recv_txn(msg_id), json!([["r", 1, 5]]));
}

#[test]
fn nodes_share_one_log() {
    let kv = FakeKv::default();
    let nodes = spawn_nodes(&kv, 2);

    let mut previous = json!(null);
    for i in 1..=20 {
        // Alternate nodes so every transaction must catch up on the other node's commits.
        let node = &nodes[i % 2];
        let result = node.txn(json!([["r", 1, null], ["w", 1, i]]));
        assert_eq!(result, json!([["r", 1, previous], ["w", 1, i]]), "txn {i}");
        previous = json!(i);
    }

    assert_eq!(kv.get("idx"), Some(json!(20)));
}

#[test]
fn concurrent_writers_commit_distinct_positions() {
    let kv = FakeKv::default();
    let nodes = spawn_nodes(&kv, 2);

    let ids: Vec<usize> = (0..10)
        .map(|i| nodes[i % 2].send_txn(json!([["w", i, i]])))
        .collect();
    // Each node answers its own transactions in order.
    for (i, id) in ids.into_iter().enumerate() {
        nodes[i % 2].recv_txn(id);
    }

    let reads: Vec<Value> = (0..10).map(|k| json!(["r", k, null])).collect();
    let reader = nodes[0].txn(Value::Array(reads));
    let expected: Vec<Value> = (0..10).map(|k| json!(["r", k, k])).collect();
    assert_eq!(reader, Value::Array(expected));
    assert_eq!(kv.get("idx"), Some(json!(10)));
}
