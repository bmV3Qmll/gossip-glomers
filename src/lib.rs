use anyhow::Context;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::HashMap,
    io::{self, BufRead, Write},
    sync::{
        Mutex, Once, OnceLock,
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, Sender, TryRecvError},
    },
    thread::{self, JoinHandle},
};

#[derive(Debug, Serialize, Deserialize)]
pub struct Message<Payload> {
    pub src: String,
    #[serde(rename = "dest")]
    dst: String,
    pub body: MessageBody<Payload>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MessageBody<Payload> {
    #[serde(rename = "msg_id", default)]
    pub id: usize,
    pub in_reply_to: Option<usize>,

    #[serde(flatten)]
    pub payload: Payload,
}

type Output = Box<dyn erased_serde::Serialize + Send>;

pub trait Handle {
    type Request: DeserializeOwned;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()>;

    fn convert(&self, json: serde_json::Value) -> anyhow::Result<Self::Request> {
        serde_json::from_value(json).context("Unexpected message type for handler")
    }
}

#[derive(Debug)]
pub struct Node {
    pub node_id: String,
    pub node_ids: Vec<String>,
    _neighbor: Vec<String>,
    counter: AtomicUsize,
    sender: Sender<Message<Output>>,
    pending: Mutex<HashMap<usize, Sender<Message<serde_json::Value>>>>,
}

impl Node {
    fn new(
        metadata: Message<InitRequest>,
        sender: Sender<Message<Output>>,
    ) -> anyhow::Result<Self> {
        let InitRequest::Init {
            node_id,
            mut node_ids,
        } = metadata.body.payload;
        node_ids.sort();
        node_ids.dedup();
        let mut neighbors = node_ids.clone();
        neighbors.retain(|id| id != node_id.as_str());
        let node = Node {
            node_id: node_id.clone(),
            node_ids,
            _neighbor: neighbors,
            counter: AtomicUsize::new(0),
            sender,
            pending: Mutex::new(HashMap::new()),
        };

        node.response(
            &metadata.src,
            metadata.body.id,
            Box::new(InitResponse::InitOk),
        )?;
        Ok(node)
    }

    fn get_msg_id(&self) -> usize {
        self.counter.fetch_add(1, Ordering::Relaxed)
    }

    fn construct_message(
        &self,
        id: usize,
        dst: &str,
        in_reply_to: Option<usize>,
        payload: Output,
    ) -> Message<Output> {
        let body = MessageBody {
            id,
            in_reply_to,
            payload,
        };

        Message {
            src: self.node_id.clone(),
            dst: dst.to_string(),
            body,
        }
    }

    pub fn response(&self, dst: &str, in_reply_to: usize, payload: Output) -> anyhow::Result<()> {
        let msg = self.construct_message(self.get_msg_id(), dst, Some(in_reply_to), payload);
        self.sender
            .send(msg)
            .map_err(|_| anyhow::anyhow!("Failed to send message to writer thread"))?;
        Ok(())
    }

    pub fn request_retry<H, P>(
        &self,
        dst: String,
        payload: P,
        callback_handler: H,
    ) -> anyhow::Result<()>
    where
        H: Handle + Send + 'static,
        P: Serialize + Send + 'static + Clone,
    {
        let id = self.get_msg_id();
        let (tx, rx) = mpsc::channel::<Message<serde_json::Value>>();
        self.pending.lock().unwrap().insert(id, tx);
        thread::spawn(move || {
            loop {
                match rx.try_recv() {
                    Ok(resp) => {
                        callback_handler.handle(resp).unwrap();
                    }
                    Err(TryRecvError::Empty) => {
                        let payload: Output = Box::new(payload.clone());
                        let node = node();
                        let msg = node.construct_message(id, &dst, None, payload);
                        node.sender.send(msg).unwrap();
                    }
                    Err(TryRecvError::Disconnected) => break,
                }

                thread::sleep(std::time::Duration::from_millis(300));
            }
        });

        Ok(())
    }

    pub fn request_once<H, P>(
        &self,
        dst: String,
        payload: P,
        callback_handler: H,
    ) -> anyhow::Result<()>
    where
        H: Handle + Send + 'static,
        P: Serialize + Send + 'static,
    {
        let id = self.get_msg_id();
        let (tx, rx) = mpsc::channel::<Message<serde_json::Value>>();
        self.pending.lock().unwrap().insert(id, tx);
        thread::spawn(move || {
            let resp = rx.recv().unwrap();
            callback_handler.handle(resp).unwrap();
        });

        let payload: Output = Box::new(payload);
        let msg = self.construct_message(id, &dst, None, payload);
        self.sender
            .send(msg)
            .map_err(|_| anyhow::anyhow!("Failed to send message to writer thread"))?;

        Ok(())
    }

    fn run<H: Handle>(&self, msg: Message<serde_json::Value>, handler: &H) -> anyhow::Result<()> {
        if let Some(reply) = msg.body.in_reply_to {
            if let Some(tx) = self.pending.lock().unwrap().remove(&reply) {
                tx.send(msg)
                    .map_err(|_| anyhow::anyhow!("Failed to send message to callback handler"))?;
                drop(tx);
            }
        } else {
            handler.handle(msg)?;
        }

        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum InitRequest {
    Init {
        node_id: String,
        node_ids: Vec<String>,
    },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum InitResponse {
    InitOk,
}

static NODE: OnceLock<Node> = OnceLock::new();
static INIT: Once = Once::new();

fn ensure_init() {
    INIT.call_once(|| init_node().unwrap());
}

pub fn node() -> &'static Node {
    ensure_init();
    NODE.get()
        .expect("Initialized node just above, so this should never fail")
}

fn init_node() -> anyhow::Result<()> {
    let mut init_str = String::new();
    let _ = io::stdin().read_line(&mut init_str)?;
    let init_msg: Message<InitRequest> =
        serde_json::from_str(&init_str).context("First request is always init")?;
    let (tx, _) = spawn_writer();
    NODE.set(Node::new(init_msg, tx)?)
        .expect("Node is initialized once here only");
    Ok(())
}

pub fn serve<H: Handle>(handler: &H) -> anyhow::Result<()> {
    ensure_init();
    for line in io::stdin().lock().lines() {
        let msg = line.context("Can't read message from stdin")?;
        eprintln!("Received: {msg}");
        let request: Message<serde_json::Value> =
            serde_json::from_str(&msg).context("Can't deserialize message to JSON")?;
        node().run(request, handler)?;
    }

    Ok(())
}

fn spawn_writer() -> (Sender<Message<Output>>, JoinHandle<io::Result<()>>) {
    let (tx, rx) = mpsc::channel::<Message<Output>>();
    let handle = thread::spawn(move || {
        let mut output = io::stdout().lock();
        for msg in rx {
            serde_json::to_writer(&mut output, &msg)?;
            output.write_all(b"\n")?;
            output.flush()?;
        }

        Ok(())
    });

    (tx, handle)
}
