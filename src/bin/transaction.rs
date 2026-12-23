use flyio::{Handle, Message};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use anyhow::{anyhow, ensure, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Op {
    #[serde(rename = "r")] Read,
    #[serde(rename = "w")] Write
}

type TxnOp = (Op, usize, Option<usize>);

#[derive(Debug)]
struct TransactionPlan {
    // (operation index, key)
    query: Vec<(usize, usize)>,

    // (key, value)
    writes: Vec<(usize, usize)>,

    // (operation index, original operation with its resolved value)
    resolution: Vec<(usize, TxnOp)>,

    txn_len: usize,
}

impl TransactionPlan {

    fn new(txn: &[TxnOp]) -> Self {
        let mut query = Vec::new();
        let mut writes = Vec::new();
        let mut resolution = Vec::new();

        // Tracks the latest value written to each key within this transaction.
        let mut local_writes: HashMap<usize, usize> = HashMap::new();
        for (index, (op, key, value)) in txn.iter().copied().enumerate() {
            match op {
                Op::Read => {
                    assert!(
                        value.is_none(),
                        "Read operation at index {index} must have no value"
                    );

                    match local_writes.get(&key).copied() {
                        // A preceding write in this transaction satisfies the read.
                        Some(value) => resolution.push((index, (Op::Read, key, Some(value)))),

                        // No preceding write: resolve from the DB snapshot.
                        None => query.push((index, key))
                    }
                }

                Op::Write => {
                    let value = value.expect("Write operation at index {index} must have a value");

                    // Add this operation to the WAL batch.
                    writes.push((key, value));

                    // Update the transaction-local view.
                    // Subsequent reads of this key must observe this value.
                    local_writes.insert(key, value);

                    // The write operation itself is already known.
                    resolution.push((index, (Op::Write, key, Some(value))));
                }
            }
        }

        TransactionPlan {
            query,
            writes,
            resolution,
            txn_len: txn.len(),
        }
    }

    fn finish(self, query_values: Vec<Option<usize>>) -> Result<Vec<TxnOp>> {
        ensure!(
            query_values.len() == self.query.len(),
            "Expected {} query results, got {}",
            self.query.len(),
            query_values.len()
        );

        // Each slot represents the corresponding original transaction operation.
        let mut resolved: Vec<Option<TxnOp>> = vec![None; self.txn_len];

        // Restore operations already resolved during planning.
        for (index, operation) in self.resolution {
            ensure!(index < self.txn_len, "Invalid operation index: {index}");
            ensure!(
                resolved[index].is_none(),
                "Operation at index {index} was resolved more than once"
            );

            resolved[index] = Some(operation);
        }

        // Fill the remaining slots using DB query results.
        for ((index, key), value) in self.query.into_iter().zip(query_values) {
            ensure!(index < self.txn_len, "Invalid query index: {index}");
            ensure!(
                resolved[index].is_none(),
                "Operation at index {index} was resolved more than once"
            );

            resolved[index] = Some((Op::Read, key, value));
        }

        // Return operations in their original order.
        resolved
            .into_iter()
            .enumerate()
            .map(|(index, operation)| {
                operation.ok_or_else(|| {
                    anyhow!("Operation at index {index} was not resolved")
                })
            })
            .collect()
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum TransactionRequest {
    Txn { txn: Vec<(Op, usize, Option<usize>)> },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum TransactionResponse {
    TxnOk { txn: Vec<(Op, usize, Option<usize>)> },
}

struct TransactionHandler;

impl Handle for TransactionHandler {
    type Request = TransactionRequest;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        let TransactionRequest::Txn { txn } = self.convert(request.body.payload)?;
        let plan = TransactionPlan::new(&txn);
        todo!();
    }
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum KvRequest {
    Read {
        key: String,
    },
    Cas {
        key: String,
        from: usize,
        to: usize,
        create_if_not_exists: bool,
    },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum KvResponse {
    ReadOk { value: usize },
    CasOk,
    Error { code: usize, text: String },
}

struct CommitHandler;

impl Handle for CommitHandler {
    type Request = KvResponse;

    fn handle(&self, request: Message<serde_json::Value>) -> anyhow::Result<()> {
        let resp = self.convert(request.body.payload)?;
        let result = match resp {
            KvResponse::ReadOk { value } => Some(value),
            KvResponse::CasOk => None,
            KvResponse::Error { code: 22, text } => {
                extract_current_from_precondition_error_message(&text)
            }
            KvResponse::Error { code: 20, .. } => {
                eprint!("key does not exist");
                None
            }
            other => anyhow::bail!("unexpected kv read response: {other:?}"),
        };

        todo!();
    }
}

fn extract_current_from_precondition_error_message(text: &str) -> Option<usize> {
    text.split_whitespace()
        .nth(2)
        .and_then(|s| s.parse::<usize>().ok())
}

fn main() {
    let handler = TransactionHandler;
    flyio::serve(&handler).unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(key: usize) -> TxnOp {
        (Op::Read, key, None)
    }

    fn write(key: usize, value: usize) -> TxnOp {
        (Op::Write, key, Some(value))
    }

    #[test]
    fn test_new_partitions_transaction() {
        let txn = vec![
            read(1),
            write(1, 6),
            write(2, 9),
            read(3),
            read(1),
        ];

        let plan = TransactionPlan::new(&txn);

        // Reads not satisfied by preceding writes.
        assert_eq!(
            plan.query,
            vec![
                (0, 1),
                (3, 3),
            ]
        );

        // All writes must be included in the WAL batch.
        assert_eq!(
            plan.writes,
            vec![
                (1, 6),
                (2, 9),
            ]
        );

        // Writes and locally-resolved reads.
        assert_eq!(
            plan.resolution,
            vec![
                (1, write(1, 6)),
                (2, write(2, 9)),
                (4, (Op::Read, 1, Some(6))),
            ]
        );

        assert_eq!(plan.txn_len, 5);
    }

    #[test]
    fn test_new_uses_latest_local_write() {
        let txn = vec![
            write(1, 6),
            write(1, 7),
            read(1),
        ];

        let plan = TransactionPlan::new(&txn);

        // All reads are satisfied by preceding writes.
        assert!(plan.query.is_empty());

        // Both writes must still be persisted.
        assert_eq!(
            plan.writes,
            vec![
                (1, 6),
                (1, 7),
            ]
        );

        // The read observes the latest write.
        assert_eq!(
            plan.resolution,
            vec![
                (0, write(1, 6)),
                (1, write(1, 7)),
                (2, (Op::Read, 1, Some(7))),
            ]
        );
    }

    #[test]
    fn test_finish_merges_query_results() {
        let txn = vec![
            read(1),
            write(1, 6),
            write(2, 9),
            read(3),
            read(1),
        ];

        let plan = TransactionPlan::new(&txn);

        // DB results correspond to plan.query order:
        // key 1 does not exist; key 3 contains 3.
        let query_values = vec![
            None,
            Some(3),
        ];

        let result = plan.finish(query_values).unwrap();

        assert_eq!(
            result,
            vec![
                read(1),
                write(1, 6),
                write(2, 9),
                (Op::Read, 3, Some(3)),
                (Op::Read, 1, Some(6)),
            ]
        );
    }

    #[test]
    fn test_finish_rejects_wrong_query_result_count() {
        let txn = vec![
            read(1),
            read(2),
        ];

        let plan = TransactionPlan::new(&txn);

        // Two queries, but only one DB result.
        let result = plan.finish(vec![Some(10)]);

        assert!(result.is_err());
    }
}
