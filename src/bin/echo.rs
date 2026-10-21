use flyio::{Handle, Message};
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
    type Request = EchoRequest;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        let EchoRequest::Echo { echo } = self.convert(request.body.payload)?;
        flyio::node().response(
            &request.src,
            request.body.id,
            Box::new(EchoResponse::EchoOk { echo }),
        )?;

        Ok(())
    }
}

fn main() {
    let handler = EchoHandler;
    flyio::serve(&handler).unwrap();
}
