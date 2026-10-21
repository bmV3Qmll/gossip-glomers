use flyio::{Handle, Message};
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
    type Request = GuidRequest;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        let GuidRequest::Generate = self.convert(request.body.payload)?;
        flyio::node().response(
            &request.src,
            request.body.id,
            Box::new(GuidResponse::GenerateOk {
                id: uuid::Uuid::now_v7().to_string(),
            }),
        )?;

        Ok(())
    }
}

fn main() {
    let handler = GuidHandler;
    flyio::serve(&handler).unwrap();
}
