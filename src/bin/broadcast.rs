use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, OnceLock, RwLock},
};

use flyio::{Handle, Message};
use serde::{Deserialize, Serialize};

struct ValueStore {
    values: Arc<RwLock<HashSet<usize>>>,
}

impl ValueStore {
    fn add(&self, value: usize) -> bool {
        let mut writer = self.values.write().unwrap();
        return writer.insert(value);
    }

    fn read(&self) -> Arc<RwLock<HashSet<usize>>> {
        return Arc::clone(&self.values);
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum BroadcastRequest {
    Broadcast {
        message: usize,
    },
    Read,
    Topology {
        topology: HashMap<String, Vec<String>>,
    },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum BroadcastResponse {
    BroadcastOk,
    ReadOk { messages: MessageReference },
    TopologyOk,
}

#[derive(Debug, Clone)]
struct MessageReference {
    data: Arc<RwLock<HashSet<usize>>>,
}

impl Serialize for MessageReference {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let reader = self.data.read().map_err(serde::ser::Error::custom)?;
        reader.serialize(serializer)
    }
}

static NEIGHBORS: OnceLock<Vec<String>> = OnceLock::new();

struct BroadcastHandler<'a> {
    store: &'a ValueStore,
    gossip_handler: GossipHandler<'a>,
}

impl<'a> BroadcastHandler<'a> {
    fn new(store: &'a ValueStore) -> Self {
        Self {
            store,
            gossip_handler: GossipHandler { store },
        }
    }
}

impl Handle for BroadcastHandler<'_> {
    type Request = BroadcastRequest;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        if request.body.payload.get("type") == Some(&serde_json::Value::String("gossip".into())) {
            self.gossip_handler.handle(request)?;
            return Ok(());
        }

        let payload = self.convert(request.body.payload)?;
        let resp = match payload {
            BroadcastRequest::Broadcast { message } => {
                self.store.add(message);
                gossip_to_neighbors(message, request.src.as_str())?;
                BroadcastResponse::BroadcastOk
            }
            BroadcastRequest::Read => BroadcastResponse::ReadOk {
                messages: MessageReference {
                    data: self.store.read(),
                },
            },
            BroadcastRequest::Topology { topology } => {
                let node_id = flyio::node().node_id.as_str();
                if let Some(neighbors) = topology.get(node_id) {
                    NEIGHBORS
                        .set(neighbors.clone())
                        .expect("Only one topology message is sent on startup");
                }

                BroadcastResponse::TopologyOk
            }
        };

        flyio::node().response(&request.src, request.body.id, Box::new(resp))?;

        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum GossipRequest {
    Gossip { message: usize },
}

struct GossipHandler<'a> {
    store: &'a ValueStore,
}

impl Handle for GossipHandler<'_> {
    type Request = GossipRequest;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        let src = request.src.as_str();
        let value = request.body.payload["message"]
            .as_u64()
            .expect("Gossip value must be a u64") as usize;

        if self.store.add(value) {
            gossip_to_neighbors(value, src)?;
        }

        flyio::node().response(src, request.body.id, Box::new(()))?;
        Ok(())
    }
}

fn gossip_to_neighbors(value: usize, src: &str) -> anyhow::Result<()> {
    let node = flyio::node();
    let neighbors = NEIGHBORS
        .get()
        .into_iter()
        .flatten()
        .map(String::as_str)
        .filter(|&id| id != src);
    for neighbor in neighbors {
        node.request_retry(
            neighbor.to_string(),
            GossipRequest::Gossip { message: value },
            EmptyHandler,
        )?;
    }
    Ok(())
}

struct EmptyHandler;

impl Handle for EmptyHandler {
    type Request = ();

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        eprint!(
            "Received gossip response from {} for msg_id {}",
            request.src,
            request.body.in_reply_to.unwrap_or(0)
        );
        Ok(())
    }
}

fn main() {
    let store = ValueStore {
        values: Arc::new(RwLock::new(HashSet::new())),
    };
    let handler = BroadcastHandler::new(&store);
    flyio::serve(&handler).unwrap();
}
