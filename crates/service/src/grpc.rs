//! gRPC adapter for [`crate::CompactService`].

use std::collections::HashSet;

use tokio_stream::StreamExt;
use tonic::{Request, Response, Status};
use ztreamer_protocol::{
    EncodedBlockRangeFrames, EncodedCompactBlock, EncodedRangeFrames, RpcStream, proto,
    wire::compact_tx_streamer_server::CompactTxStreamer,
};

use crate::CompactService;

// Bound per-request stream messages and the deduplication set.
const MAX_BALANCE_STREAM_ADDRESSES: usize = 10_000;

#[tonic::async_trait]
impl CompactTxStreamer for CompactService {
    type GetBlockRangeStream = RpcStream<EncodedCompactBlock>;
    type GetBlockRangeNullifiersStream = RpcStream<EncodedCompactBlock>;
    type GetTaddressTxidsStream = RpcStream<proto::RawTransaction>;
    type GetTaddressTransactionsStream = RpcStream<proto::RawTransaction>;
    type GetMempoolTxStream = RpcStream<proto::CompactTx>;
    type GetMempoolStreamStream = RpcStream<proto::RawTransaction>;
    type GetSubtreeRootsStream = RpcStream<proto::SubtreeRoot>;
    type GetAddressUtxosStreamStream = RpcStream<proto::GetAddressUtxosReply>;

    async fn get_latest_block(
        &self,
        _request: Request<proto::ChainSpec>,
    ) -> Result<Response<proto::BlockId>, Status> {
        Ok(Response::new(self.latest_block()?))
    }

    async fn get_block(
        &self,
        request: Request<proto::BlockId>,
    ) -> Result<Response<EncodedCompactBlock>, Status> {
        Ok(Response::new(self.encoded_block(request.into_inner(), false).await?))
    }

    async fn get_block_nullifiers(
        &self,
        request: Request<proto::BlockId>,
    ) -> Result<Response<EncodedCompactBlock>, Status> {
        Ok(Response::new(self.encoded_block(request.into_inner(), true).await?))
    }

    async fn get_block_range(
        &self,
        request: Request<proto::BlockRange>,
    ) -> Result<Response<Self::GetBlockRangeStream>, Status> {
        Ok(Response::new(self.encoded_range(request.into_inner(), false).await?))
    }

    async fn get_block_range_nullifiers(
        &self,
        request: Request<proto::BlockRange>,
    ) -> Result<Response<Self::GetBlockRangeNullifiersStream>, Status> {
        Ok(Response::new(self.encoded_range(request.into_inner(), true).await?))
    }

    async fn get_transaction(
        &self,
        request: Request<proto::TxFilter>,
    ) -> Result<Response<proto::RawTransaction>, Status> {
        Ok(Response::new(self.transaction(request.into_inner()).await?))
    }

    async fn get_tree_state(
        &self,
        request: Request<proto::BlockId>,
    ) -> Result<Response<proto::TreeState>, Status> {
        Ok(Response::new(self.tree_state(request.into_inner()).await?))
    }

    async fn get_latest_tree_state(
        &self,
        _request: Request<proto::Empty>,
    ) -> Result<Response<proto::TreeState>, Status> {
        Ok(Response::new(self.latest_tree_state().await?))
    }

    async fn get_subtree_roots(
        &self,
        request: Request<proto::GetSubtreeRootsArg>,
    ) -> Result<Response<Self::GetSubtreeRootsStream>, Status> {
        Ok(Response::new(self.subtree_roots(request.into_inner()).await?))
    }

    async fn get_lightd_info(
        &self,
        _request: Request<proto::Empty>,
    ) -> Result<Response<proto::LightdInfo>, Status> {
        Ok(Response::new(self.lightd_info()))
    }

    async fn get_standard_fee(
        &self,
        _request: Request<proto::Empty>,
    ) -> Result<Response<proto::StandardFee>, Status> {
        Ok(Response::new(self.standard_fee().await?))
    }

    async fn ping(
        &self,
        _request: Request<proto::Duration>,
    ) -> Result<Response<proto::PingResponse>, Status> {
        Ok(Response::new(self.ping()?))
    }

    /// Submits a raw transaction to the node, with the answers of `lightwalletd`.
    ///
    /// The call fails with `INVALID_ARGUMENT` for empty data and for data over 2,000,000 bytes,
    /// and with `UNAVAILABLE` when the node cannot take transactions now. Otherwise it succeeds:
    /// `error_code` 0 and the txid in hex in `error_message` for an accepted transaction, or the
    /// JSON-RPC error code and message of the node's `sendrawtransaction` for a refused one.
    async fn send_transaction(
        &self,
        request: Request<proto::RawTransaction>,
    ) -> Result<Response<proto::SendResponse>, Status> {
        Ok(Response::new(self.send_transaction(request.into_inner()).await?))
    }

    async fn get_taddress_txids(
        &self,
        request: Request<proto::TransparentAddressBlockFilter>,
    ) -> Result<Response<Self::GetTaddressTxidsStream>, Status> {
        Ok(Response::new(self.taddress_transactions(request.into_inner()).await?))
    }

    async fn get_taddress_transactions(
        &self,
        request: Request<proto::TransparentAddressBlockFilter>,
    ) -> Result<Response<Self::GetTaddressTransactionsStream>, Status> {
        Ok(Response::new(self.taddress_transactions(request.into_inner()).await?))
    }

    async fn get_taddress_balance(
        &self,
        request: Request<proto::AddressList>,
    ) -> Result<Response<proto::Balance>, Status> {
        Ok(Response::new(self.taddress_balance(request.into_inner().addresses).await?))
    }

    async fn get_taddress_balance_stream(
        &self,
        request: Request<tonic::Streaming<proto::Address>>,
    ) -> Result<Response<proto::Balance>, Status> {
        let mut request = request.into_inner();
        let mut total_messages = 0usize;
        let mut seen = HashSet::new();
        while let Some(address) = request.next().await {
            if total_messages >= MAX_BALANCE_STREAM_ADDRESSES {
                return Err(Status::resource_exhausted(format!(
                    "too many addresses (limit {MAX_BALANCE_STREAM_ADDRESSES})"
                )));
            }
            total_messages += 1;
            seen.insert(self.parse_address_syntax(&address?.address)?);
        }
        // One backend read keeps all addresses at the same tip. Syntax errors above
        // still take precedence over unsupported address types.
        if seen.is_empty() {
            return Ok(Response::new(proto::Balance::default()));
        }
        Ok(Response::new(self.taddress_balance_parsed(seen).await?))
    }

    async fn get_mempool_tx(
        &self,
        request: Request<proto::GetMempoolTxRequest>,
    ) -> Result<Response<Self::GetMempoolTxStream>, Status> {
        Ok(Response::new(self.mempool_tx(request.into_inner()).await?))
    }

    async fn get_mempool_stream(
        &self,
        _request: Request<proto::Empty>,
    ) -> Result<Response<Self::GetMempoolStreamStream>, Status> {
        Ok(Response::new(self.mempool_stream().await?))
    }

    async fn get_address_utxos(
        &self,
        request: Request<proto::GetAddressUtxosArg>,
    ) -> Result<Response<proto::GetAddressUtxosReplyList>, Status> {
        Ok(Response::new(proto::GetAddressUtxosReplyList {
            address_utxos: self.address_utxos(request.into_inner()).await?,
        }))
    }

    async fn get_address_utxos_stream(
        &self,
        request: Request<proto::GetAddressUtxosArg>,
    ) -> Result<Response<Self::GetAddressUtxosStreamStream>, Status> {
        let utxos = self.address_utxos(request.into_inner()).await?;
        Ok(Response::new(Box::pin(tokio_stream::iter(utxos.into_iter().map(Ok)))))
    }
}

#[tonic::async_trait]
impl EncodedBlockRangeFrames for CompactService {
    async fn get_block_range_frames(
        &self,
        request: Request<proto::BlockRange>,
    ) -> Result<EncodedRangeFrames, Status> {
        self.encoded_range_frames(request, false).await
    }

    async fn get_block_range_nullifiers_frames(
        &self,
        request: Request<proto::BlockRange>,
    ) -> Result<EncodedRangeFrames, Status> {
        self.encoded_range_frames(request, true).await
    }
}
