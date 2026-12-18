//! Mined PQ history through one best-chain block, independent of the compact index.

use std::{collections::HashSet, ops::RangeInclusive, sync::Arc};

use futures_util::stream;
use tonic::Status;
use zakura_chain::{
    block::{Hash, Height},
    transaction,
};
use ztreamer_backend::{BackendError, StateBackend, TransparentAddress};
use ztreamer_protocol::{RpcStream, proto};

/// A read that straddles a change above the pinned end can be repeated at the same bounds.
const READ_ATTEMPTS: usize = 4;

struct History {
    backend: Arc<dyn StateBackend>,
    heights: RangeInclusive<Height>,
    end_hash: Hash,
    tip: (Height, Hash),
}

impl History {
    async fn check_end(&self) -> Result<(), Status> {
        let end = *self.heights.end();
        if self.backend.pq_indexed_hash(end).await? != self.end_hash {
            return Err(Status::unavailable("PQ history end block changed"));
        }
        Ok(())
    }

    // Zakura's individual reads use the best chain, but don't return a snapshot token.
    // Fence each read with the full tip identity. If it changes, discard that read and
    // check the pinned end before retrying: even a return to the original branch at H
    // can otherwise hide a read on a temporary fork.
    async fn read<T, F>(&mut self, fetch: impl Fn() -> F) -> Result<T, Status>
    where
        F: Future<Output = Result<T, BackendError>>,
    {
        for _ in 0..READ_ATTEMPTS {
            let result = fetch().await?;
            let tip = self.backend.pq_history_tip().await?;
            if tip == self.tip {
                return Ok(result);
            }
            let end = *self.heights.end();
            if tip.0 < end || (tip.0 == end && tip.1 != self.end_hash) {
                return Err(Status::unavailable("PQ history end block changed"));
            }
            self.tip = tip;
            self.check_end().await?;
        }
        Err(Status::unavailable("Zakura tip kept changing during PQ history read"))
    }

    async fn transaction(
        &mut self,
        id: transaction::Hash,
    ) -> Result<proto::RawTransaction, Status> {
        // The compact transaction cache follows a different snapshot and can lag a reorg.
        let backend = Arc::clone(&self.backend);
        let heights = self.heights.clone();
        self.read(|| async {
            let tx = backend
                .raw_transaction(id)
                .await?
                .ok_or_else(|| BackendError::Unavailable("missing mined PQ transaction".into()))?;
            if tx.height.0 == 0 || !heights.contains(&tx.height) || tx.data.is_empty() {
                return Err(BackendError::Unavailable(
                    "invalid or out-of-range mined PQ transaction".into(),
                ));
            }
            if let Some(hash) = tx.block_hash
                && backend.pq_indexed_hash(tx.height).await? != hash
            {
                return Err(BackendError::Unavailable(
                    "PQ transaction is not on the indexed chain".into(),
                ));
            }
            Ok(proto::RawTransaction { data: tx.data, height: u64::from(tx.height.0) })
        })
        .await
    }
}

pub(crate) async fn pq_history(
    backend: Arc<dyn StateBackend>,
    address: TransparentAddress,
    start: u32,
    end: Option<u32>,
) -> Result<RpcStream<proto::RawTransaction>, Status> {
    let explicit = end.filter(|&height| height != 0);
    if explicit.is_some_and(|height| start > height) {
        return Err(Status::invalid_argument("range.start exceeds range.end"));
    }
    backend.check_transparent_address(&address)?;
    let tip = backend.pq_history_tip().await?;
    let end = explicit.map_or(tip.0, Height);
    if end > tip.0 {
        return Err(Status::unavailable("PQ history exceeds Zakura tip"));
    }
    let heights = Height(start)..=end;
    let end_hash = backend.pq_indexed_hash(end).await?;
    if end == tip.0 && end_hash != tip.1 {
        return Err(Status::unavailable("PQ index disagrees with Zakura tip"));
    }
    let mut history =
        History { backend: Arc::clone(&backend), heights: heights.clone(), end_hash, tip };
    let mut ids = if heights.is_empty() {
        Vec::new()
    } else {
        history.read(|| backend.address_transaction_ids(address, heights.clone())).await?
    };
    let mut seen = HashSet::new();
    ids.retain(|id| seen.insert(*id));

    // The final check runs only when polled past the last row, including for empty streams.
    Ok(Box::pin(stream::try_unfold(
        (history, ids.into_iter()),
        |(mut history, mut ids)| async move {
            let Some(id) = ids.next() else {
                history.check_end().await?;
                return Ok(None);
            };
            let tx = history.transaction(id).await?;
            Ok(Some((tx, (history, ids))))
        },
    )))
}
