//! W: serializes commit coordination against seq-kv.

use crate::handler::{TransactionWork, UpdateRequest};
use crate::kv::{CasOutcome, CommitHandler};
use anyhow::{Result, anyhow};
use std::sync::mpsc::{Receiver, Sender};

/// Claims the first free commit position at or after `nxt`. CAS B decides ownership.
fn commit_writes(
    commit: &CommitHandler,
    mut nxt: usize,
    writes: &[(usize, usize)],
) -> Result<usize> {
    loop {
        let attempt = commit.try_commit(nxt, writes)?;
        match (attempt.index_cas, attempt.record_cas) {
            (_, CasOutcome::Success) => return Ok(nxt),
            (CasOutcome::Success, CasOutcome::Conflict(())) => nxt += 1,
            (CasOutcome::Conflict(global_idx), CasOutcome::Conflict(())) => {
                // The index can lag behind positions already published, never move backwards.
                // TODO: ask updater to prefetch till this global_idx
                nxt = (nxt + 1).max(global_idx + 1);
            }
        }
    }
}

/// W: serializes commit coordination and forwards plans to U with nondecreasing `pre_commit`.
pub(crate) fn run_writer(
    work: Receiver<TransactionWork>,
    updates: Sender<UpdateRequest>,
) -> Result<()> {
    let commit = CommitHandler;
    let mut frontier = commit.read_index()?;
    for TransactionWork { src, id, plan } in work {
        let pre_commit = if plan.writes.is_empty() {
            frontier = frontier.max(commit.read_index()?);
            frontier
        } else {
            let nxt = commit_writes(&commit, frontier + 1, &plan.writes)?;
            frontier = nxt;
            nxt - 1
        };

        updates
            .send(UpdateRequest {
                pre_commit,
                plan,
                src,
                id,
            })
            .map_err(|_| anyhow!("view updater thread is gone"))?;
    }

    Ok(())
}
