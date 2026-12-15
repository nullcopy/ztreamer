//! Transparent address requests: transaction lookups, balances, and UTXOs.

use std::{collections::HashSet, sync::Arc, time::Duration};

use tokio::sync::mpsc;
use tokio_stream::{Stream, StreamExt, wrappers::ReceiverStream};
use tonic::Status;
use tracing::Instrument;
use zakura_chain::block;
use ztreamer_backend::{AddressUtxo, AddressUtxoOutput, TransparentAddress};
use ztreamer_protocol::proto;

use super::{
    CompactService, RpcStream,
    work_limit::{WorkClass, WorkPermit},
};

const MAX_BALANCE_STREAM_ADDRESSES: usize = 10_000;
const BALANCE_INPUT_IDLE: Duration = Duration::from_secs(30);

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

    pub(crate) async fn taddress_balance_stream(
        &self,
        mut input: impl Stream<Item = Result<proto::Address, Status>> + Unpin,
    ) -> Result<proto::Balance, Status> {
        // Bound sets held by unfinished streams separately from backend reads. Count
        // repeated messages too, even though the balance query uses each address once.
        let ingestion = self.work_limit(WorkClass::BalanceInput).admit().await?;
        let mut seen = HashSet::new();
        for count in 0..=MAX_BALANCE_STREAM_ADDRESSES {
            let Some(address) = tokio::time::timeout(BALANCE_INPUT_IDLE, input.next())
                .await
                .map_err(|_| Status::deadline_exceeded("balance input idle"))?
            else {
                break;
            };
            if count == MAX_BALANCE_STREAM_ADDRESSES {
                return Err(Status::resource_exhausted(format!(
                    "too many addresses (limit {MAX_BALANCE_STREAM_ADDRESSES})"
                )));
            }
            seen.insert(self.parse_address_syntax(&address?.address)?);
        }
        drop(ingestion);
        if seen.is_empty() {
            return Ok(proto::Balance::default());
        }
        // Check support only after parsing all addresses so syntax errors take precedence.
        self.taddress_balance_parsed(seen).await
    }

    async fn taddress_balance_parsed(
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
        let (utxos, _permit) = self.query_utxos(request).await?;
        utxos.into_iter().map(utxo_reply).collect()
    }

    async fn query_utxos(
        &self,
        request: proto::GetAddressUtxosArg,
    ) -> Result<(Vec<AddressUtxo>, WorkPermit), Status> {
        if request.addresses.len() > MAX_UTXO_ADDRESSES {
            return Err(Status::invalid_argument(format!(
                "too many addresses: {} exceeds {MAX_UTXO_ADDRESSES}",
                request.addresses.len()
            )));
        }
        let addresses = self.parse_addresses(request.addresses)?;
        self.check_address_support(&addresses)?;
        let permit = self.work_limit(WorkClass::Address).admit().await?;
        let mut utxos = self.backend.address_utxos(addresses).await?;
        utxos.retain(|utxo| u64::from(utxo.height.0) >= request.start_height);
        if request.max_entries != 0 {
            utxos.truncate(usize::try_from(request.max_entries).unwrap_or(usize::MAX));
        }
        Ok((utxos, permit))
    }

    pub(crate) async fn address_utxos_stream(
        &self,
        request: proto::GetAddressUtxosArg,
    ) -> Result<RpcStream<proto::GetAddressUtxosReply>, Status> {
        let (utxos, _permit) = self.query_utxos(request).await?;
        // Reserve before allocating the reply vector or copying any scripts. The backend
        // owns the original UTXO storage. Drop the reservation on every conversion error.
        let reserve = |bytes: usize| {
            let bytes = u32::try_from(bytes)
                .map_err(|_| Status::resource_exhausted("UTXO response too large"))?;
            Arc::clone(&self.utxo_buffer_bytes)
                .try_acquire_many_owned(bytes)
                .map_err(|_| Status::resource_exhausted("UTXO stream buffer budget exceeded"))
        };
        let mut reservation =
            reserve(utxos.len().saturating_mul(size_of::<proto::GetAddressUtxosReply>()))?;
        let mut replies = Vec::with_capacity(utxos.len());
        for utxo in utxos {
            let address = utxo.address.to_string();
            let payload = match &utxo.output {
                AddressUtxoOutput::Legacy(output) => output.lock_script.as_raw_bytes().len(),
                AddressUtxoOutput::Pq { lock, .. } => lock.commitment.len(),
            };
            reservation.merge(reserve(address.capacity() + utxo.outpoint.hash.0.len() + payload)?);
            replies.push(utxo_reply_with_address(utxo, address)?);
        }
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
    let address = utxo.address.to_string();
    utxo_reply_with_address(utxo, address)
}

fn utxo_reply_with_address(
    utxo: AddressUtxo,
    address: String,
) -> Result<proto::GetAddressUtxosReply, Status> {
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
        address,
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
