use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

use flyio::Handle;
use serde::{Deserialize, Serialize};

struct ValueStore {
    values: Arc<RwLock<Vec<usize>>>,
}

impl ValueStore {
    fn add(&self, value: usize) {
        let mut writer = self.values.write().unwrap();
        writer.push(value);
    }

    fn read(&self) -> Arc<RwLock<Vec<usize>>> {
        return Arc::clone(&self.values);
    }
}

#[derive(Debug, Serialize, Deserialize)]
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

#[derive(Debug)]
struct MessageReference {
    data: Arc<RwLock<Vec<usize>>>,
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

struct BroadcastHandler {
    store: ValueStore,
}

impl Handle for BroadcastHandler {
    type PayloadRequest = BroadcastRequest;
    type PayloadResponse = BroadcastResponse;

    fn handle(&self, req: Self::PayloadRequest) -> Vec<Self::PayloadResponse> {
        let resp = match req {
            BroadcastRequest::Broadcast { message } => {
                self.store.add(message);
                BroadcastResponse::BroadcastOk
            }
            BroadcastRequest::Read => BroadcastResponse::ReadOk {
                messages: MessageReference {
                    data: self.store.read(),
                },
            },
            BroadcastRequest::Topology { .. } => BroadcastResponse::TopologyOk,
        };

        vec![resp]
    }
}

fn main() {
    let store = ValueStore {
        values: Arc::new(RwLock::new(Vec::with_capacity(1000))),
    };
    let handler = BroadcastHandler { store };
    flyio::serve(&handler).unwrap();
}
