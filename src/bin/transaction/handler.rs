//! H: accepts client requests and sends responses. Also hosts the types shared by the
//! pipeline stages and the idle-time Syncer.

use crate::plan::{TransactionPlan, TxnOp};
use anyhow::{Result, anyhow};
use flyio::{Handle, Message};
use serde::{Deserialize, Serialize};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::Sender,
    },
    thread,
    time::{Duration, Instant},
};

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum TransactionRequest {
    Txn { txn: Vec<TxnOp> },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum TransactionResponse {
    TxnOk { txn: Vec<TxnOp> },
}

/// Correlation tuple reserved for background synchronization requests.
const LOOPBACK_SRC: &str = "loopback";
const LOOPBACK_ID: usize = 0;

/// How long the node must be quiet before the Syncer refreshes the local view.
const SYNC_IDLE: Duration = Duration::from_millis(500);
const SYNC_POLL: Duration = Duration::from_millis(500);

/// Work item sent from H to W.
pub(crate) struct TransactionWork {
    pub(crate) src: String,
    pub(crate) id: usize,
    pub(crate) plan: TransactionPlan,
}

/// Work item sent from W to U.
pub(crate) struct UpdateRequest {
    /// Database state immediately preceding this transaction's commit
    /// (or the required view position for read-only transactions).
    pub(crate) pre_commit: usize,
    pub(crate) plan: TransactionPlan,
    pub(crate) src: String,
    pub(crate) id: usize,
}

pub(crate) struct ResolvedTransaction {
    pub(crate) src: String,
    pub(crate) id: usize,
    pub(crate) txn: Vec<TxnOp>,
}

/// Tracks load so the Syncer only runs when the node is idle.
pub(crate) struct Activity {
    inflight: AtomicUsize,
    last_request: Mutex<Instant>,
    sync_pending: AtomicBool,
}

impl Activity {
    pub(crate) fn new() -> Self {
        Self {
            inflight: AtomicUsize::new(0),
            last_request: Mutex::new(Instant::now()),
            sync_pending: AtomicBool::new(false),
        }
    }

    pub(crate) fn request_started(&self) {
        self.inflight.fetch_add(1, Ordering::Relaxed);
        *self.last_request.lock().unwrap() = Instant::now();
    }

    pub(crate) fn request_finished(&self, src: &str, id: usize) {
        if is_loopback(src, id) {
            self.sync_pending.store(false, Ordering::Relaxed);
        } else {
            self.inflight.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Returns true at most once per outstanding sync request.
    pub(crate) fn try_begin_sync(&self) -> bool {
        self.inflight.load(Ordering::Relaxed) == 0
            && self.last_request.lock().unwrap().elapsed() >= SYNC_IDLE
            && !self.sync_pending.swap(true, Ordering::Relaxed)
    }
}

fn is_loopback(src: &str, id: usize) -> bool {
    src == LOOPBACK_SRC && id == LOOPBACK_ID
}

/// H: parses client requests and hands them to W without waiting for completion.
pub(crate) struct TransactionHandler {
    pub(crate) work: Sender<TransactionWork>,
    pub(crate) activity: Arc<Activity>,
}

impl TransactionHandler {
    /// Sends the response for a resolved transaction. Background syncs are discarded.
    pub(crate) fn respond(resolved: ResolvedTransaction) -> Result<()> {
        if is_loopback(&resolved.src, resolved.id) {
            return Ok(());
        }

        flyio::node().response(
            &resolved.src,
            resolved.id,
            Box::new(TransactionResponse::TxnOk { txn: resolved.txn }),
        )
    }
}

impl Handle for TransactionHandler {
    type Request = TransactionRequest;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        let TransactionRequest::Txn { txn } = self.convert(request.body.payload)?;
        let plan = TransactionPlan::new(&txn);
        self.activity.request_started();
        self.work
            .send(TransactionWork {
                src: request.src,
                id: request.body.id,
                plan,
            })
            .map_err(|_| anyhow!("writer thread is gone"))
    }
}

/// Syncer: when idle, submits an empty transaction so U keeps its view fresh.
pub(crate) fn run_syncer(work: Sender<TransactionWork>, activity: Arc<Activity>) -> Result<()> {
    loop {
        thread::sleep(SYNC_POLL);
        if activity.try_begin_sync() {
            work.send(TransactionWork {
                src: LOOPBACK_SRC.to_owned(),
                id: LOOPBACK_ID,
                plan: TransactionPlan::new(&[]),
            })
            .map_err(|_| anyhow!("writer thread is gone"))?;
        }
    }
}
