use anyhow::Context;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{
    io::{self, BufRead, Write},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, Sender},
        OnceLock,
    },
    thread::{self, JoinHandle},
};

#[derive(Debug, Serialize, Deserialize)]
struct Message<Payload> {
    src: String,
    #[serde(rename = "dest")]
    dst: String,
    body: MessageBody<Payload>,
}

#[derive(Debug, Serialize, Deserialize)]
struct MessageBody<Payload> {
    #[serde(rename = "msg_id")]
    id: usize,
    in_reply_to: Option<usize>,

    #[serde(flatten)]
    payload: Payload,
}

type Response = Box<dyn erased_serde::Serialize + Send>;

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum InitRequest {
    Init {
        node_id: String,
        node_ids: Option<Vec<String>>,
    },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum InitResponse {
    InitOk,
}

#[derive(Debug)]
pub struct Node {
    node_id: String,
    pub other_ids: Vec<String>,
    counter: AtomicUsize,
    sender: Sender<Message<Response>>,
}

impl Node {
    fn new(metadata: &mut InitRequest, sender: Sender<Message<Response>>) -> Self {
        let InitRequest::Init { node_id, node_ids } = metadata;
        let mut other_ids = node_ids.take().expect("Node ids are always sent");
        other_ids.retain(|id| id != node_id);
        return Node {
            node_id: node_id.clone(),
            other_ids,
            counter: AtomicUsize::new(0),
            sender,
        };
    }

    fn get_msg_id(&self) -> usize {
        self.counter.fetch_add(1, Ordering::Relaxed)
    }

    pub fn send(&self, in_reply_to: Option<usize>, dst: String, payload: Response) {
        let body = MessageBody {
            id: self.get_msg_id(),
            in_reply_to,
            payload,
        };

        let msg = Message {
            src: self.node_id.clone(),
            dst,
            body,
        };

        self.sender.send(msg).unwrap();
    }

    fn run<H: Handle>(&self, msg: Message<H::PayloadRequest>, handler: &H) {
        for payload in handler.handle(msg.body.payload) {
            self.send(Some(msg.body.id), msg.src.clone(), Box::new(payload));
        }
    }
}

pub trait Handle {
    type PayloadRequest: DeserializeOwned;
    type PayloadResponse: Serialize + Send + 'static;

    fn handle(&self, request: Self::PayloadRequest) -> Vec<Self::PayloadResponse>;
}

struct InitHanlder;

impl Handle for InitHanlder {
    type PayloadRequest = InitRequest;
    type PayloadResponse = InitResponse;

    fn handle(&self, _: Self::PayloadRequest) -> Vec<Self::PayloadResponse> {
        vec![InitResponse::InitOk]
    }
}

const INIT_HANDLER: InitHanlder = InitHanlder;

static NODE: OnceLock<Node> = OnceLock::new();

pub fn node() -> &'static Node {
    NODE.get().expect("Node not initialized")
}

pub fn serve<H: Handle>(handler: &H) -> anyhow::Result<()> {
    let mut input = io::stdin().lock().lines();
    // TODO: handle writer thread termination?
    let (tx, _) = spawn_writer();

    let mut init_msg: Message<InitRequest> =
        serde_json::from_str(&input.next().expect("No message received")?)
            .context("First request is always init")?;
    NODE.set(Node::new(&mut init_msg.body.payload, tx))
        .expect("Node is initialized once here only");
    let node = node();
    node.run(init_msg, &INIT_HANDLER);

    for line in input {
        let msg = line.context("Can't read message")?;
        let request: Message<H::PayloadRequest> =
            serde_json::from_str(&msg).context("Can't deserialize message")?;
        node.run(request, handler)
    }

    Ok(())
}

fn spawn_writer() -> (Sender<Message<Response>>, JoinHandle<io::Result<()>>) {
    let (tx, rx) = mpsc::channel::<Message<Response>>();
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
