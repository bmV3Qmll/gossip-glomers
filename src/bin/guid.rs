use flyio::Handle;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum GuidRequest {
    Generate,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum GuidResponse {
    GenerateOk { id: String },
}

struct GuidHandler;

impl Handle for GuidHandler {
    type PayloadRequest = GuidRequest;
    type PayloadResponse = GuidResponse;

    fn handle(&self, _: Self::PayloadRequest) -> Vec<Self::PayloadResponse> {
        vec![GuidResponse::GenerateOk {
            id: uuid::Uuid::now_v7().to_string(),
        }]
    }
}

fn main() {
    let handler = GuidHandler;
    flyio::serve(&handler).unwrap();
}
