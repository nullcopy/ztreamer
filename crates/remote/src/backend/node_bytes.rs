//! Values that the node sends in the Zcash serialization.

use zakura_chain::{
    block::Block,
    serialization::{ZcashDeserialize, ZcashDeserializeInto as _},
    transaction::Transaction,
};
use ztreamer_backend::BackendError;

use crate::methods::decode_hex;

/// A value that the node sends in the Zcash serialization: a block or a transaction.
pub(crate) trait FromNodeBytes: ZcashDeserialize + Send + 'static {
    /// The name of the value in errors.
    const WHAT: &'static str;

    /// Decodes hex with SIMD [`const_hex::decode`] and deserializes on a blocking thread, because
    /// a large block or transaction can use milliseconds of CPU time. The thread runs in the
    /// tracing span of the caller.
    fn from_node_hex(hex: String) -> impl Future<Output = Result<Self, BackendError>> + Send {
        let span = tracing::Span::current();
        async move {
            tokio::task::spawn_blocking(move || {
                span.in_scope(|| {
                    let bytes = decode_hex(&hex).map_err(|error| {
                        BackendError::Unexpected(format!(
                            "remote zakura sent bad {} hex: {error}",
                            Self::WHAT
                        ))
                    })?;
                    bytes.zcash_deserialize_into::<Self>().map_err(|error| {
                        BackendError::Unexpected(format!(
                            "remote zakura sent a bad {}: {error}",
                            Self::WHAT
                        ))
                    })
                })
            })
            .await
            .map_err(|error| BackendError::Unavailable(format!("decode task failed: {error}")))?
        }
    }
}

impl FromNodeBytes for Block {
    const WHAT: &'static str = "block";
}

impl FromNodeBytes for Transaction {
    const WHAT: &'static str = "transaction";
}
