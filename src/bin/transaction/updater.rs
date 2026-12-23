//! U: sole owner of the local database view.

use crate::handler::{Activity, ResolvedTransaction, TransactionHandler, UpdateRequest};
use crate::kv::CommitHandler;
use anyhow::{Result, anyhow, ensure};
use std::{
    collections::HashMap,
    sync::{Arc, mpsc::Receiver},
    thread,
};

const CATCH_UP_BATCH: usize = 32;

#[derive(Default)]
struct DbState {
    last_commit: usize,
    view: HashMap<usize, usize>,
}

impl DbState {
    fn apply_commit(&mut self, ops: impl IntoIterator<Item = (usize, usize)>, no_commits: usize) {
        self.view.extend(ops);
        self.last_commit += no_commits;
    }

    /// Fetches commits concurrently in batches, and applies them in ascending order.
    fn catch_up(&mut self, commit: &CommitHandler, target: usize) -> Result<()> {
        let positions: Vec<usize> = (self.last_commit + 1..=target).collect();
        for batch in positions.chunks(CATCH_UP_BATCH) {
            let ops = thread::scope(|s| {
                batch
                    .iter()
                    .map(|&index| s.spawn(move || commit.fetch_commit(index)))
                    .collect::<Vec<_>>()
                    .into_iter()
                    .map(|h| h.join().map_err(|_| anyhow!("fetch worker panicked")))
                    .collect::<Result<Vec<_>>>()
            })?
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten();

            self.apply_commit(ops, batch.len());
        }

        Ok(())
    }
}

/// U: sole owner of the local database view; resolves plans in order.
pub(crate) fn run_view_updater(
    updates: Receiver<UpdateRequest>,
    activity: Arc<Activity>,
) -> Result<()> {
    let commit = CommitHandler;
    let mut state = DbState::default();
    for UpdateRequest {
        pre_commit,
        mut plan,
        src,
        id,
    } in updates
    {
        state.catch_up(&commit, pre_commit)?;
        ensure!(
            state.last_commit == pre_commit,
            "view is at commit {}, expected {pre_commit}",
            state.last_commit
        );

        // Queries observe the state before this transaction's own commit.
        let writes = std::mem::take(&mut plan.writes);
        let query_values = plan
            .query
            .iter()
            .map(|(_, key)| state.view.get(key).copied())
            .collect();
        let txn = plan.finish(query_values)?;

        if !writes.is_empty() {
            state.view.extend(writes);
            state.last_commit = pre_commit + 1;
        }

        activity.request_finished(&src, id);
        TransactionHandler::respond(ResolvedTransaction { src, id, txn })?;
    }

    Ok(())
}
