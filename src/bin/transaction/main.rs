mod handler;
mod kv;
mod plan;
mod updater;
mod writer;

use anyhow::Result;
use handler::{Activity, TransactionHandler, run_syncer};
use std::{
    sync::{Arc, mpsc},
    thread,
};
use updater::run_view_updater;
use writer::run_writer;

/// Runs a worker thread; a failure leaves transactions unanswered, so exit loudly.
fn spawn_worker(name: &'static str, f: impl FnOnce() -> Result<()> + Send + 'static) {
    thread::spawn(move || {
        if let Err(e) = f() {
            eprintln!("{name} failed: {e:#}");
            std::process::exit(1);
        }
    });
}

fn main() {
    let activity = Arc::new(Activity::new());
    let (work_tx, work_rx) = mpsc::channel();
    let (update_tx, update_rx) = mpsc::channel();

    spawn_worker("writer", move || run_writer(work_rx, update_tx));
    spawn_worker("view updater", {
        let activity = Arc::clone(&activity);
        move || run_view_updater(update_rx, activity)
    });
    spawn_worker("syncer", {
        let work_tx = work_tx.clone();
        let activity = Arc::clone(&activity);
        move || run_syncer(work_tx, activity)
    });

    let handler = TransactionHandler {
        work: work_tx,
        activity,
    };
    flyio::serve(&handler).unwrap();
}
