//! A verbose `getrawtransaction` answer.

use zakura_chain::{
    block,
    transaction::{self, Transaction},
};
use zakura_rpc::client::{GetRawTransactionResponse, TransactionObject};
use ztreamer_backend::BackendError;

use super::node_bytes::FromNodeBytes;

/// A verbose `getrawtransaction` answer for one transaction id.
pub(crate) struct FetchedTransaction {
    id: transaction::Hash,
    object: Box<TransactionObject>,
}

impl FetchedTransaction {
    /// Reads the answer of the node for `id`. Returns [`BackendError::Unexpected`] if the answer
    /// is not verbose.
    pub(crate) fn from_response(
        id: transaction::Hash,
        response: GetRawTransactionResponse,
    ) -> Result<Self, BackendError> {
        let GetRawTransactionResponse::Object(object) = response else {
            return Err(BackendError::Unexpected(
                "remote zakura sent a raw transaction for a verbose request".into(),
            ));
        };
        Ok(Self { id, object })
    }

    /// Returns the best-chain height of the transaction, or `None` for a mempool transaction.
    /// The node gives the height -1 for a side chain. That is not the best chain, so the
    /// result is also `None`.
    pub(crate) fn height(&self) -> Option<block::Height> {
        self.object.height().and_then(|height| u32::try_from(height).ok()).map(block::Height)
    }

    /// Returns the hash of the block that contains the transaction, when the node included it.
    pub(crate) fn block_hash(&self) -> Option<block::Hash> {
        self.object.block_hash()
    }

    /// Decodes the transaction. Its id must be the id of the request.
    pub(crate) async fn decode(self) -> Result<Transaction, BackendError> {
        let transaction = Transaction::from_node_bytes(self.object.hex().as_ref().to_vec()).await?;
        if transaction.hash() != self.id {
            return Err(BackendError::Unexpected(format!(
                "remote zakura sent transaction {} for {}",
                transaction.hash(),
                self.id
            )));
        }
        Ok(transaction)
    }

    /// Verifies that the raw transaction bytes decode completely to `self.id` without trailing
    /// bytes and returns those raw bytes without re-serializing the decoded transaction.
    pub(crate) async fn verify_raw(self) -> Result<Vec<u8>, BackendError> {
        const MAX_TRANSACTION_BYTES: usize = 2_000_000;

        let raw_slice = self.object.hex().as_ref();
        if raw_slice.len() > MAX_TRANSACTION_BYTES {
            return Err(BackendError::Unexpected(format!(
                "remote zakura sent oversized transaction ({} bytes)",
                raw_slice.len()
            )));
        }
        let raw = raw_slice.to_vec();
        let expected = self.id;
        let span = tracing::Span::current();
        tokio::task::spawn_blocking(move || {
            span.in_scope(|| {
                let mut cursor = std::io::Cursor::new(raw.as_slice());
                let transaction =
                    zakura_chain::serialization::ZcashDeserialize::zcash_deserialize(&mut cursor)
                        .map_err(|error| {
                        BackendError::Unexpected(format!(
                            "remote zakura sent invalid transaction bytes: {error}"
                        ))
                    })?;
                if cursor.position() as usize != raw.len() {
                    return Err(BackendError::Unexpected(format!(
                        "remote zakura sent {} trailing bytes after transaction {expected}",
                        raw.len() - cursor.position() as usize
                    )));
                }
                let actual = Transaction::hash(&transaction);
                if actual != expected {
                    return Err(BackendError::Unexpected(format!(
                        "remote zakura sent transaction {actual} for {expected}"
                    )));
                }
                Ok(raw)
            })
        })
        .await
        .map_err(|error| BackendError::Unavailable(format!("decode task failed: {error}")))?
    }
}
