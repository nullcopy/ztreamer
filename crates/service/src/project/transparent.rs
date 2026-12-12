//! On-demand legacy and post-quantum transparent overlays for [`proto::CompactBlock`] and
//! [`proto::CompactTx`].

use tonic::Status;
use zakura_chain::{transaction, transparent};
use ztreamer_chain::types::v7_compact_fee;
use ztreamer_protocol::proto;

/// Which transparent sections of a full transaction to copy into [`proto::CompactTx`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TransparentOverlay {
    /// Include legacy `vin` and `vout`.
    pub(crate) legacy: bool,
    /// Include v7 post-quantum `pq_vin` and `pq_vout`.
    pub(crate) pq: bool,
}

impl TransparentOverlay {
    /// Only v7 post-quantum transparent inputs and outputs (`pq_vin`, `pq_vout`).
    #[cfg(test)]
    pub(crate) const PQ_ONLY: Self = Self { legacy: false, pq: true };

    /// Returns `true` when neither legacy nor post-quantum transparent data is selected.
    pub(crate) const fn is_empty(self) -> bool {
        !self.legacy && !self.pq
    }
}

/// Overlays the selected transparent data from `transactions` onto `block`, merging any
/// transparent-only transactions in block-index order in linear time.
pub(crate) fn add_transparent_txs<'a>(
    block: &mut proto::CompactBlock,
    transactions: impl IntoIterator<Item = &'a transaction::Transaction>,
    overlay: TransparentOverlay,
) -> Result<(), Status> {
    if overlay.is_empty() {
        return Ok(());
    }
    let existing = std::mem::take(&mut block.vtx);
    let mut merged = Vec::with_capacity(existing.len());
    let mut existing = existing.into_iter().peekable();
    for (index, tx) in transactions.into_iter().enumerate() {
        let index = index as u64;
        while existing.peek().is_some_and(|compact| compact.index < index) {
            merged.push(existing.next().expect("peeked transaction exists"));
        }
        let existing_tx = existing.next_if(|compact| compact.index == index);
        let (vin, vout) =
            if overlay.legacy { legacy_transparent_io(tx) } else { (Vec::new(), Vec::new()) };
        let (pq_vin, pq_vout) =
            if overlay.pq { pq_transparent_io(tx)? } else { (Vec::new(), Vec::new()) };
        if vin.is_empty() && vout.is_empty() && pq_vin.is_empty() && pq_vout.is_empty() {
            if let Some(compact) = existing_tx {
                merged.push(compact);
            }
            continue;
        }
        let fee = match tx {
            transaction::Transaction::V7 { v7_fields, .. } => {
                v7_compact_fee(i64::from(v7_fields.value_deltas.fee), tx.is_coinbase())
            }
            _ => 0,
        };
        let mut compact = existing_tx.unwrap_or_else(|| proto::CompactTx {
            index,
            txid: tx.hash().0.to_vec(),
            fee,
            ..Default::default()
        });
        if compact.fee == 0 {
            compact.fee = fee;
        }
        if overlay.legacy {
            compact.vin = vin;
            compact.vout = vout;
        }
        if overlay.pq {
            compact.pq_vin = pq_vin;
            compact.pq_vout = pq_vout;
        }
        merged.push(compact);
    }
    merged.extend(existing);
    block.vtx = merged;
    Ok(())
}

/// Extracts legacy transparent inputs and outputs for `CompactTx.{vin, vout}`.
///
/// Reads `inputs()` rather than `spent_outpoints()` because `spent_outpoints()` chains v7
/// post-quantum inputs after legacy inputs, and `CompactTx.vin` carries legacy transparent inputs
/// only.
pub(crate) fn legacy_transparent_io(
    tx: &transaction::Transaction,
) -> (Vec<proto::CompactTxIn>, Vec<proto::TxOut>) {
    let vin = tx
        .inputs()
        .iter()
        .filter_map(transparent::Input::outpoint)
        .map(|outpoint| proto::CompactTxIn {
            prevout_txid: outpoint.hash.0.to_vec(),
            prevout_index: outpoint.index,
        })
        .collect();
    let vout = tx
        .outputs()
        .iter()
        .map(|output| proto::TxOut {
            value: output.value.into(),
            script_pub_key: output.lock_script.as_raw_bytes().to_vec(),
        })
        .collect();
    (vin, vout)
}

/// Extracts v7 post-quantum transparent inputs and outputs for `CompactTx.{pq_vin, pq_vout}`.
///
/// PQ output `j` has outpoint index `n + j`, where `n` is the number of legacy outputs of the
/// transaction's transparent bundle, regardless of whether `vout` is also included.
pub(crate) fn pq_transparent_io(
    tx: &transaction::Transaction,
) -> Result<(Vec<proto::CompactTxIn>, Vec<proto::CompactPqTxOut>), Status> {
    let transaction::Transaction::V7 { outputs, v7_fields, .. } = tx else {
        return Ok((Vec::new(), Vec::new()));
    };
    let pq_vin = v7_fields
        .pq_inputs
        .iter()
        .map(|input| proto::CompactTxIn {
            prevout_txid: input.outpoint.hash.0.to_vec(),
            prevout_index: input.outpoint.index,
        })
        .collect();
    let legacy_count = outputs.len();
    let pq_vout = v7_fields
        .pq_outputs
        .iter()
        .enumerate()
        .map(|(offset, output)| {
            let index = legacy_count
                .checked_add(offset)
                .and_then(|index| u32::try_from(index).ok())
                .ok_or_else(|| Status::data_loss("PQ output index exceeds u32::MAX"))?;
            Ok(proto::CompactPqTxOut {
                value: output.value.into(),
                format: u32::from(output.lock.parameters.format()),
                scheme: u32::from(output.lock.parameters.scheme()),
                commitment: output.lock.commitment.to_vec(),
                index,
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    Ok((pq_vin, pq_vout))
}
