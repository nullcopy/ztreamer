//! Mempool requests: submitting transactions, streaming the mempool, and compact mempool
//! transactions.

mod cache;

use std::collections::HashSet;

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;
use tracing::Instrument as _;
use zakura_chain::{serialization::ZcashDeserialize as _, transaction::Transaction};
use zakura_rpc::server::error::LegacyCode;
use ztreamer_backend::{Rejection, Submission};
use ztreamer_protocol::proto;

pub(crate) use self::cache::MempoolCache;
use self::cache::MempoolSnapshot;
use super::{CompactService, RpcStream, ensure_tip_ready, work_limit::WorkClass};
use crate::project::{PoolSelection, compact_mempool_tx_slices};

/// The largest raw transaction that `SendTransaction` takes, in bytes.
///
/// A transaction cannot be larger than a block, so a larger one can never be mined. Thus the
/// service refuses it before it parses it, as `lightwalletd` does since GHSA-6ppp-r2gc-9q6v.
pub(crate) const MAX_RAW_TRANSACTION_BYTES: usize = 2_000_000;

impl CompactService {
    /// Submits a raw transaction to the node, as `lightwalletd` does.
    ///
    /// Empty data and data over [`MAX_RAW_TRANSACTION_BYTES`] fail with `INVALID_ARGUMENT`. A
    /// node that refuses the transaction gives a `SendResponse` with its code and message. Bytes
    /// that are not a transaction give the answer of Zakura's `sendrawtransaction` for them:
    /// code -22 and the parse error. An accepted transaction gives code 0 and its txid.
    pub(crate) async fn send_transaction(
        &self,
        request: proto::RawTransaction,
    ) -> Result<proto::SendResponse, Status> {
        if request.data.is_empty() {
            return Err(Status::invalid_argument("bad transaction data"));
        }
        if request.data.len() > MAX_RAW_TRANSACTION_BYTES {
            return Err(Status::invalid_argument(format!(
                "transaction is too large: {} bytes (limit {MAX_RAW_TRANSACTION_BYTES})",
                request.data.len()
            )));
        }
        let _permit = self.work_limit(WorkClass::SendTransaction).admit().await?;
        // Zakura answers `sendrawtransaction` for bytes that do not parse with this code and
        // the parse error, and `lightwalletd` passes that on.
        let submission = match Transaction::zcash_deserialize(request.data.as_slice()) {
            Ok(transaction) => self.backend.submit_transaction(transaction).await?,
            Err(error) => Submission::Rejected(Rejection::new(
                LegacyCode::Deserialization.into(),
                error.to_string(),
            )),
        };
        Ok(send_response(submission))
    }

    pub(crate) async fn mempool_stream(&self) -> Result<RpcStream<proto::RawTransaction>, Status> {
        let permit = self.work_limit(WorkClass::MempoolStream).admit().await?;
        let mut snapshots = self.subscribe();
        let tip = {
            let snapshot = snapshots.borrow();
            ensure_tip_ready(&snapshot)?;
            snapshot.visible_tip
        };
        let (mut current, mut feed) = self.mempool.subscribe(tip).await?;
        // Reserve the last slot for a terminal error. Even with a buffered transaction,
        // ending a subscription never waits for the client to read.
        let (sender, receiver) = mpsc::channel(2);
        let terminal = sender.clone().try_reserve_owned().expect("the new channel is empty");
        let producer = async move {
            let _permit = permit;
            // The stream ends when the head follower publishes a new visible tip. While the head
            // is stale or in deep reorg recovery, no new tip comes. Thus the stream fails.
            let tip_changed = async move {
                let snapshot = snapshots
                    .wait_for(|snapshot| {
                        snapshot.visible_tip != tip || ensure_tip_ready(snapshot).is_err()
                    })
                    .await
                    .map_err(|_| Status::unavailable("the service stopped"))?;
                ensure_tip_ready(&snapshot)
            };
            tokio::pin!(tip_changed);
            let mut seen = HashSet::new();
            loop {
                for entry in &current.transactions {
                    if !seen.insert(entry.id) {
                        continue;
                    }
                    let transaction = proto::RawTransaction { data: entry.raw.clone(), height: 0 };
                    tokio::select! {
                        biased;
                        changed = &mut tip_changed => {
                            drop(feed);
                            if let Err(status) = changed {
                                terminal.send(Err(status));
                            }
                            return;
                        }
                        result = sender.send(Ok(transaction)) => {
                            if result.is_err() {
                                return;
                            }
                        }
                    }
                }

                current = tokio::select! {
                    biased;
                    changed = &mut tip_changed => {
                        drop(feed);
                        if let Err(status) = changed {
                            terminal.send(Err(status));
                        }
                        return;
                    }
                    // Stop when the client closes the stream. An idle stream sends nothing, thus
                    // no send can find the closed channel.
                    () = sender.closed() => return,
                    next = feed.next_snapshot(current.generation) => match next {
                        Ok(snapshot) => snapshot,
                        Err(status) => {
                            drop(feed);
                            terminal.send(Err(status));
                            return;
                        }
                    },
                };
            }
        };
        tokio::spawn(producer.in_current_span());
        Ok(Box::pin(ReceiverStream::new(receiver)))
    }

    pub(crate) async fn mempool_tx(
        &self,
        request: proto::GetMempoolTxRequest,
    ) -> Result<RpcStream<proto::CompactTx>, Status> {
        let pools =
            PoolSelection::from_mempool_request(&request.pool_types, self.pq_compact_support)?;
        let permit = self.work_limit(WorkClass::Mempool).admit().await?;
        let tip = self.snapshots.borrow().visible_tip;
        let snapshot = self.mempool.snapshot(tip).await?;
        if snapshot.transactions.is_empty() {
            return Ok(Box::pin(tokio_stream::iter(std::iter::empty())));
        }
        // Move the permit into the blocking conversion so cancelled requests keep their slot until
        // compaction exits, and release it once the response is materialized so slow readers
        // cannot pin mempool permits via HTTP/2 backpressure.
        let compact = permit
            .into_spawn_blocking(move || {
                mempool_compact(&snapshot, pools, &request.exclude_txid_suffixes)
            })
            .await
            .map_err(|error| Status::internal(format!("mempool conversion failed: {error}")))??;
        Ok(Box::pin(tokio_stream::iter(compact.into_iter().map(Ok))))
    }
}

/// The `SendResponse` for the answer of the node: code 0 and the txid, or the code and the
/// message of a rejection.
fn send_response(submission: Submission) -> proto::SendResponse {
    match submission {
        Submission::Accepted(txid) => {
            proto::SendResponse { error_code: 0, error_message: txid.to_string() }
        }
        Submission::Rejected(Rejection { code, message }) => {
            tracing::debug!(code, %message, "the node rejected a transaction");
            proto::SendResponse { error_code: code, error_message: message }
        }
    }
}

fn mempool_compact(
    snapshot: &MempoolSnapshot,
    pools: PoolSelection,
    exclude_txid_suffixes: &[Vec<u8>],
) -> Result<Vec<proto::CompactTx>, Status> {
    let entries: Vec<(&[u8], _)> =
        snapshot.transactions.iter().map(|entry| (entry.raw.as_slice(), entry.txid)).collect();
    compact_mempool_tx_slices(&entries, pools, exclude_txid_suffixes)
}

#[cfg(test)]
mod tests;
