use flyio::Handle;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum EchoRequest {
    Echo { echo: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum EchoResponse {
    EchoOk { echo: String },
}

struct EchoHandler;

impl Handle for EchoHandler {
    type PayloadRequest = EchoRequest;
    type PayloadResponse = EchoResponse;

    fn handle(&self, request: Self::PayloadRequest) -> Vec<Self::PayloadResponse> {
        let EchoRequest::Echo { echo } = request;
        vec![EchoResponse::EchoOk { echo }]
    }
}

fn main() {
    let handler = EchoHandler;
    flyio::serve(&handler).unwrap();
}
