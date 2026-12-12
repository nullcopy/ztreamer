//! Transparent address requests: transaction lookups, balances, and UTXOs.

use std::{collections::HashSet, ops::RangeInclusive};

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;
use tracing::Instrument;
use zakura_chain::{block, transaction};
use ztreamer_backend::{AddressUtxo, AddressUtxoOutput, TransparentAddress};
use ztreamer_protocol::proto;

use super::{CompactService, RpcStream};

const MAX_UTXO_ADDRESSES: usize = 1_000;

impl CompactService {
    pub(crate) async fn taddress_transactions(
        &self,
        request: proto::TransparentAddressBlockFilter,
    ) -> Result<RpcStream<proto::RawTransaction>, Status> {
        let address = self.parse_address_syntax(&request.address)?;
        let range =
            request.range.ok_or_else(|| Status::invalid_argument("block range is required"))?;
        let endpoint = |endpoint: Option<proto::BlockId>| -> Result<Option<u32>, Status> {
            endpoint
                .map(|block| {
                    u32::try_from(block.height)
                        .map_err(|_| Status::invalid_argument("block height exceeds u32"))
                })
                .transpose()
        };
        let raw_start = endpoint(range.start)?;
        let raw_end = endpoint(range.end)?;
        if address.is_pq() && !self.backend.supports_pq_transparent() {
            return Err(Status::unimplemented(
                "post-quantum transparent addresses are not supported by this backend",
            ));
        }
        let tip = self.zakura_tip().await?;
        let Some(heights) = resolve_history_range(raw_start, raw_end, tip) else {
            return Ok(Box::pin(tokio_stream::empty()));
        };
        let transactions = deduplicate_txids(
            self.backend
                .address_transaction_ids(
                    address,
                    block::Height(*heights.start())..=block::Height(*heights.end()),
                )
                .await?,
        );
        if transactions.is_empty() {
            return Ok(Box::pin(tokio_stream::empty()));
        }

        let allowed_heights = u64::from(*heights.start())..=u64::from(*heights.end());
        let service = self.clone();
        let (sender, receiver) = mpsc::channel(1);
        let producer = async move {
            for hash in transactions {
                match service.mined_transaction(hash).await {
                    Ok(Some(transaction)) if !allowed_heights.contains(&transaction.height) => {
                        let _ = sender
                            .send(Err(Status::unavailable(format!(
                                "transaction height {} fell outside requested range {}..={}; retry from a fresh tip",
                                transaction.height,
                                heights.start(),
                                heights.end(),
                            ))))
                            .await;
                        return;
                    }
                    Ok(Some(transaction)) => {
                        if sender.send(Ok(transaction)).await.is_err() {
                            return;
                        }
                    }
                    Ok(None) => {
                        let _ = sender
                            .send(Err(Status::unavailable(
                                "Zakura address index referenced a missing transaction",
                            )))
                            .await;
                        return;
                    }
                    Err(error) => {
                        let _ = sender.send(Err(error)).await;
                        return;
                    }
                }
            }
        };
        tokio::spawn(producer.in_current_span());
        Ok(Box::pin(ReceiverStream::new(receiver)))
    }

    pub(crate) async fn taddress_balance(
        &self,
        addresses: Vec<String>,
    ) -> Result<proto::Balance, Status> {
        self.taddress_balance_parsed(self.parse_addresses(addresses)?).await
    }

    pub(crate) async fn taddress_balance_parsed(
        &self,
        addresses: HashSet<TransparentAddress>,
    ) -> Result<proto::Balance, Status> {
        let balance = self.backend.address_balance(addresses).await?;
        Ok(proto::Balance {
            value_zat: i64::try_from(u64::from(balance))
                .map_err(|_| Status::out_of_range("transparent balance exceeds i64"))?,
        })
    }

    pub(crate) async fn address_utxos(
        &self,
        request: proto::GetAddressUtxosArg,
    ) -> Result<Vec<proto::GetAddressUtxosReply>, Status> {
        if request.addresses.len() > MAX_UTXO_ADDRESSES {
            return Err(Status::invalid_argument(format!(
                "too many addresses: {} exceeds {MAX_UTXO_ADDRESSES}",
                request.addresses.len()
            )));
        }
        let addresses = self.parse_addresses(request.addresses)?;
        let utxos = self.backend.address_utxos(addresses).await?;
        let limit = usize::try_from(request.max_entries).unwrap_or(usize::MAX);
        utxos
            .into_iter()
            .filter(|utxo| u64::from(utxo.height.0) >= request.start_height)
            .take(if limit == 0 { usize::MAX } else { limit })
            .map(utxo_reply)
            .collect()
    }

    fn parse_addresses(
        &self,
        addresses: impl IntoIterator<Item = String>,
    ) -> Result<HashSet<TransparentAddress>, Status> {
        let parsed: HashSet<TransparentAddress> = addresses
            .into_iter()
            .map(|address| self.parse_address_syntax(&address))
            .collect::<Result<_, _>>()?;
        if !self.backend.supports_pq_transparent() && parsed.iter().any(TransparentAddress::is_pq) {
            return Err(Status::unimplemented(
                "post-quantum transparent addresses are not supported by this backend",
            ));
        }
        Ok(parsed)
    }

    pub(crate) fn parse_address_syntax(&self, address: &str) -> Result<TransparentAddress, Status> {
        TransparentAddress::parse(address, &self.backend.network())
            .map_err(|error| Status::invalid_argument(error.to_string()))
    }

    async fn zakura_tip(&self) -> Result<u32, Status> {
        self.backend
            .tip_height()
            .await?
            .map(|height| height.0)
            .ok_or_else(|| Status::unavailable("Zakura chain is empty"))
    }
}

/// Resolves `TransparentAddressBlockFilter.range` against the node `tip`.
///
/// An omitted `start` defaults to `0`, and an omitted or zero `end` means through `tip`.
/// Explicit reversed ranges are normalized and clamped to `tip`. Returns `None` when the
/// requested range lies entirely above `tip`.
fn resolve_history_range(
    raw_start: Option<u32>,
    raw_end: Option<u32>,
    tip: u32,
) -> Option<RangeInclusive<u32>> {
    match (raw_start, raw_end) {
        (start, None | Some(0)) => {
            let start = start.unwrap_or(0);
            (start <= tip).then_some(start..=tip)
        }
        (start, Some(end)) => {
            let start = start.unwrap_or(0);
            let (low, high) = if start <= end { (start, end) } else { (end, start) };
            (low <= tip).then_some(low..=high.min(tip))
        }
    }
}

/// Deduplicates transaction IDs while preserving first-seen chain order.
fn deduplicate_txids(txids: Vec<transaction::Hash>) -> Vec<transaction::Hash> {
    let mut seen = HashSet::with_capacity(txids.len());
    txids.into_iter().filter(|hash| seen.insert(*hash)).collect()
}

fn utxo_reply(utxo: AddressUtxo) -> Result<proto::GetAddressUtxosReply, Status> {
    let index = i32::try_from(utxo.outpoint.index)
        .map_err(|_| Status::data_loss("transparent output index exceeds i32"))?;
    let value_zat = i64::try_from(u64::from(utxo.output.value()))
        .map_err(|_| Status::out_of_range("transparent output value exceeds i64"))?;
    let (script, pq) = match utxo.output {
        AddressUtxoOutput::Legacy(output) => (output.lock_script.as_raw_bytes().to_vec(), None),
        AddressUtxoOutput::Pq { lock, .. } => (
            Vec::new(),
            Some(proto::PqOutputData {
                format: u32::from(lock.format),
                scheme: u32::from(lock.scheme),
                commitment: lock.commitment.to_vec(),
            }),
        ),
    };
    Ok(proto::GetAddressUtxosReply {
        address: utxo.address.to_string(),
        txid: utxo.outpoint.hash.0.to_vec(),
        index,
        script,
        value_zat,
        height: u64::from(utxo.height.0),
        pq,
    })
}

#[cfg(test)]
mod tests;
