//! Transparent address requests: transaction lookups, balances, and UTXOs.

use std::{collections::HashSet, sync::Arc};

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;
use tracing::Instrument;
use zakura_chain::block;
use ztreamer_backend::{AddressUtxo, AddressUtxoOutput, TransparentAddress};
use ztreamer_protocol::proto;

use super::{CompactService, RpcStream, work_limit::WorkClass};

const MAX_UTXO_ADDRESSES: usize = 1_000;

/// Bound retained replies across all connections separately from active address queries.
/// The default gives buffered UTXOs the same memory allowance as the transaction cache.
pub(crate) const UTXO_BUFFER_BYTES: usize = 64 * 1024 * 1024;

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
        // Client backpressure can retain a history producer, but must not block balance reads.
        let history = self.work_limit(WorkClass::AddressHistory).admit().await?;
        let query = self.work_limit(WorkClass::Address).admit().await?;
        let tip = self.zakura_tip().await?;
        let mut start = raw_start.map_or(0, |height| height.min(tip));
        let mut end = raw_end.map_or(tip, |height| height.min(tip));
        if end == 0 {
            end = tip;
        }
        if start > end {
            std::mem::swap(&mut start, &mut end);
        }
        let transactions = self
            .backend
            .address_transaction_ids(address, block::Height(start)..=block::Height(end))
            .await?;

        drop(query);

        let service = self.clone();
        let (sender, receiver) = mpsc::channel(1);
        let producer = async move {
            let _history = history;
            for hash in transactions {
                let outcome = tokio::select! {
                    biased;
                    () = sender.closed() => return,
                    outcome = service.mined_transaction(hash) => outcome,
                };
                match outcome {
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
        self.check_address_support(&addresses)?;
        let _permit = self.work_limit(WorkClass::Address).admit().await?;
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
        self.check_address_support(&addresses)?;
        let _permit = self.work_limit(WorkClass::Address).admit().await?;
        let utxos = self.backend.address_utxos(addresses).await?;
        let limit = usize::try_from(request.max_entries).unwrap_or(usize::MAX);
        utxos
            .into_iter()
            .filter(|utxo| u64::from(utxo.height.0) >= request.start_height)
            .take(if limit == 0 { usize::MAX } else { limit })
            .map(utxo_reply)
            .collect()
    }

    pub(crate) async fn address_utxos_stream(
        &self,
        request: proto::GetAddressUtxosArg,
    ) -> Result<RpcStream<proto::GetAddressUtxosReply>, Status> {
        let replies = self.address_utxos(request).await?;
        // Account for the backing vector and the allocations owned by each reply. A slow
        // reader holds this reservation until the last reply or disconnect, never a query slot.
        let mut bytes = replies.capacity() * size_of::<proto::GetAddressUtxosReply>();
        for reply in &replies {
            bytes += reply.address.capacity() + reply.txid.capacity() + reply.script.capacity();
            if let Some(pq) = &reply.pq {
                bytes += pq.commitment.capacity();
            }
        }
        let bytes = u32::try_from(bytes)
            .map_err(|_| Status::resource_exhausted("UTXO response too large"))?;
        let reservation = Arc::clone(&self.utxo_buffer_bytes)
            .try_acquire_many_owned(bytes)
            .map_err(|_| Status::resource_exhausted("UTXO stream buffer budget exceeded"))?;
        let mut pending = Some((reservation, replies.into_iter()));
        Ok(Box::pin(tokio_stream::iter(std::iter::from_fn(move || {
            let (_, replies) = pending.as_mut()?;
            let next = replies.next();
            if replies.len() == 0 {
                pending = None;
            }
            next.map(Ok)
        }))))
    }

    fn parse_addresses(
        &self,
        addresses: impl IntoIterator<Item = String>,
    ) -> Result<HashSet<TransparentAddress>, Status> {
        addresses.into_iter().map(|address| self.parse_address_syntax(&address)).collect()
    }

    fn check_address_support(&self, parsed: &HashSet<TransparentAddress>) -> Result<(), Status> {
        if !self.backend.supports_pq_transparent() && parsed.iter().any(TransparentAddress::is_pq) {
            return Err(Status::unimplemented(
                "post-quantum transparent addresses are not supported by this backend",
            ));
        }
        Ok(())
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
