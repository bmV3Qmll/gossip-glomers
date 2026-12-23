//! Client of the seq-kv commit log: the global index (`idx`) and immutable WAL records
//! (`commit/{n}`).

use anyhow::{Context, Result, anyhow, bail};
use flyio::{Handle, Message};
use serde::{Deserialize, Serialize};
use std::{sync::mpsc, thread, time::Duration};

const RECORD_RETRY: Duration = Duration::from_millis(50);
const SEQ_KV: &str = "seq-kv";
const INDEX_KEY: &str = "idx";

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum KvRequest {
    Read {
        key: String,
    },
    Cas {
        key: String,
        from: serde_json::Value,
        to: serde_json::Value,
        create_if_not_exists: bool,
    },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum KvResponse {
    ReadOk { value: serde_json::Value },
    CasOk,
    Error { code: usize, text: String },
}

/// Forwards the seq-kv reply to the thread blocked on it.
struct KvReplyHandler {
    done: mpsc::Sender<KvResponse>,
}

impl Handle for KvReplyHandler {
    type Request = KvResponse;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        let resp = self.convert(request.body.payload)?;
        self.done
            .send(resp)
            .map_err(|_| anyhow!("seq-kv caller is gone"))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CasOutcome<T> {
    Success,
    Conflict(T),
}

pub(crate) struct CommitAttempt {
    /// On conflict, the current global index.
    pub(crate) index_cas: CasOutcome<usize>,
    /// On conflict, another transaction owns the commit position.
    pub(crate) record_cas: CasOutcome<()>,
}

/// Stateless client of the commit log kept in seq-kv.
pub(crate) struct CommitHandler;

impl CommitHandler {
    fn send(&self, req: KvRequest) -> Result<mpsc::Receiver<KvResponse>> {
        let (tx, rx) = mpsc::channel();
        flyio::node().request_once(SEQ_KV.to_owned(), req, KvReplyHandler { done: tx })?;
        Ok(rx)
    }

    fn call(&self, req: KvRequest) -> Result<KvResponse> {
        self.send(req)?.recv().context("no reply from seq-kv")
    }

    pub(crate) fn read_index(&self) -> Result<usize> {
        let resp = self.call(KvRequest::Read {
            key: INDEX_KEY.to_owned(),
        })?;
        match resp {
            KvResponse::ReadOk { value } => Ok(serde_json::from_value(value)?),
            KvResponse::Error { code: 20, .. } => Ok(0),
            other => bail!("unexpected seq-kv response reading index: {other:?}"),
        }
    }

    fn read_commit(&self, index: usize) -> Result<Option<Vec<(usize, usize)>>> {
        let resp = self.call(KvRequest::Read {
            key: commit_key(index),
        })?;
        match resp {
            KvResponse::ReadOk { value } => Ok(Some(serde_json::from_value(value)?)),
            KvResponse::Error { code: 20, .. } => Ok(None),
            other => bail!("unexpected seq-kv response reading commit {index}: {other:?}"),
        }
    }

    /// Reads a commit record at or below the global index. The record can be briefly
    /// unpublished (its writer is between CAS A and CAS B), so wait for it to appear.
    pub(crate) fn fetch_commit(&self, index: usize) -> Result<Vec<(usize, usize)>> {
        loop {
            if let Some(record) = self.read_commit(index)? {
                return Ok(record);
            }
            thread::sleep(RECORD_RETRY);
        }
    }

    /// Issues CAS A (advance index) and CAS B (publish record) concurrently.
    pub(crate) fn try_commit(
        &self,
        nxt: usize,
        writes: &[(usize, usize)],
    ) -> Result<CommitAttempt> {
        let index_rx = self.send(KvRequest::Cas {
            key: INDEX_KEY.to_owned(),
            from: (nxt - 1).into(),
            to: nxt.into(),
            create_if_not_exists: nxt == 1,
        })?;
        let record_rx = self.send(KvRequest::Cas {
            key: commit_key(nxt),
            from: 0usize.into(),
            to: serde_json::to_value(writes)?,
            create_if_not_exists: true,
        })?;

        let index_cas = match index_rx.recv().context("no reply from seq-kv")? {
            KvResponse::CasOk => CasOutcome::Success,
            KvResponse::Error { code: 22, text } => CasOutcome::Conflict(
                extract_current_from_precondition_error_message(&text)
                    .ok_or_else(|| anyhow!("can't parse index from: {text}"))?,
            ),
            KvResponse::Error { code: 20, .. } => CasOutcome::Conflict(0),
            other => bail!("unexpected seq-kv response advancing index: {other:?}"),
        };
        let record_cas = match record_rx.recv().context("no reply from seq-kv")? {
            KvResponse::CasOk => CasOutcome::Success,
            KvResponse::Error { code: 22, .. } => CasOutcome::Conflict(()),
            other => bail!("unexpected seq-kv response publishing commit {nxt}: {other:?}"),
        };

        Ok(CommitAttempt {
            index_cas,
            record_cas,
        })
    }
}

fn commit_key(index: usize) -> String {
    format!("commit/{index}")
}

fn extract_current_from_precondition_error_message(text: &str) -> Option<usize> {
    text.split_whitespace()
        .nth(2)
        .and_then(|s| s.parse::<usize>().ok())
}
