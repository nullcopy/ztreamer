//! Typed calls for the zakura methods that `ztreamerd` uses with a remote node.
//!
//! Most request and response types come from `zakura_rpc::client`, so this client and the node
//! use the same code to encode and decode them. `zakura_rpc` does not export the answer of
//! `getstandardfee`, so this module decodes it with a copy of its fields, and
//! [`crate::RemoteBackend`] uses a streaming metadata decoder for `getrawtransaction` that keeps
//! only `hex`, `height`, and `blockhash`.

use std::{fmt, time::Duration};

use http::Uri;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, DeserializeOwned, DeserializeSeed, IgnoredAny, MapAccess, Visitor},
};
use zakura_rpc::{
    client::{
        GetAddressBalanceRequest, GetAddressBalanceResponse, GetAddressTxIdsRequest,
        GetAddressUtxosResponse, GetBlockHashResponse, GetBlockchainInfoResponse, GetInfoResponse,
        GetRawMempoolResponse, GetRawTransactionResponse, GetSubtreesByIndexResponse,
        GetTreestateResponse, HexData, SendRawTransactionResponse,
        zakura_chain::{block, subtree::NoteCommitmentSubtreeIndex, transaction},
    },
    methods::GetAddressUtxosRequest,
};
use zakura_state::HashOrHeight;

use ztreamer_backend::StandardFee;
use ztreamer_blocking::BlockingTask;
use ztreamer_chain::types::RawIndexBlock;
use ztreamer_jsonrpc::{Retries, RpcClient, RpcConfig, RpcError};

use crate::FetchAtHeightError;

/// A zakura JSON-RPC method that [`ZakuraClient`] calls.
///
/// [`Self::name`] is the name on the wire. [`ZakuraClient`], its default timeouts and the mock
/// chain in `test_utils` use this type, thus each name has one spelling.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Method {
    /// `getinfo`.
    GetInfo,
    /// `getblockchaininfo`.
    GetBlockchainInfo,
    /// `getblockcount`.
    GetBlockCount,
    /// `getblockhash`.
    GetBlockHash,
    /// `getblock`.
    GetBlock,
    /// `z_gettreestate`.
    ZGetTreestate,
    /// `z_getsubtreesbyindex`.
    ZGetSubtreesByIndex,
    /// `getrawmempool`.
    GetRawMempool,
    /// `getrawtransaction`.
    GetRawTransaction,
    /// `sendrawtransaction`.
    SendRawTransaction,
    /// `getaddresstxids`.
    GetAddressTxIds,
    /// `getaddressbalance`.
    GetAddressBalance,
    /// `getaddressutxos`.
    GetAddressUtxos,
    /// `getstandardfee`.
    GetStandardFee,
}

impl Method {
    /// The name of the method on the wire.
    pub const fn name(self) -> &'static str {
        match self {
            Self::GetInfo => "getinfo",
            Self::GetBlockchainInfo => "getblockchaininfo",
            Self::GetBlockCount => "getblockcount",
            Self::GetBlockHash => "getblockhash",
            Self::GetBlock => "getblock",
            Self::ZGetTreestate => "z_gettreestate",
            Self::ZGetSubtreesByIndex => "z_getsubtreesbyindex",
            Self::GetRawMempool => "getrawmempool",
            Self::GetRawTransaction => "getrawtransaction",
            Self::SendRawTransaction => "sendrawtransaction",
            Self::GetAddressTxIds => "getaddresstxids",
            Self::GetAddressBalance => "getaddressbalance",
            Self::GetAddressUtxos => "getaddressutxos",
            Self::GetStandardFee => "getstandardfee",
        }
    }
}

impl fmt::Display for Method {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Timeouts for the methods that can be slower than the client default.
///
/// [`ZakuraClient::config`] applies them. The other methods use the default timeout of
/// [`RpcConfig`].
const DEFAULT_METHOD_TIMEOUTS: [(Method, Duration); 7] = [
    (Method::GetBlock, Duration::from_secs(30)),
    (Method::GetRawTransaction, Duration::from_secs(30)),
    (Method::ZGetTreestate, Duration::from_secs(30)),
    (Method::ZGetSubtreesByIndex, Duration::from_secs(30)),
    (Method::GetAddressBalance, Duration::from_secs(30)),
    (Method::GetAddressTxIds, Duration::from_secs(60)),
    (Method::GetAddressUtxos, Duration::from_secs(60)),
];

/// Typed calls to one zakura node, on an [`RpcClient`].
///
/// ```no_run
/// use ztreamer_remote::{RpcClient, ZakuraClient};
///
/// # async fn demo() -> Result<(), ztreamer_remote::RpcError> {
/// let config = ZakuraClient::config("http://127.0.0.1:8232".parse().unwrap());
/// let node = ZakuraClient::new(RpcClient::new(config)?);
/// let info = node.get_blockchain_info().await?;
/// # let _ = info;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct ZakuraClient {
    rpc: RpcClient,
}

impl ZakuraClient {
    /// A configuration for `url` with a longer timeout for each slow method: 60 s for the
    /// address lists, 30 s for blocks, transactions, tree states, subtrees and balances. A later
    /// [`RpcConfig::with_method_timeout`] call for the same method replaces the default.
    pub fn config(url: Uri) -> RpcConfig {
        DEFAULT_METHOD_TIMEOUTS
            .into_iter()
            .fold(RpcConfig::new(url), |config, (method, timeout)| {
                config.with_method_timeout(method.name(), timeout)
            })
    }

    /// Wraps a client.
    pub const fn new(rpc: RpcClient) -> Self {
        Self { rpc }
    }

    /// The client below the typed calls.
    pub const fn rpc(&self) -> &RpcClient {
        &self.rpc
    }

    async fn call<P: Serialize, R: DeserializeOwned>(
        &self,
        method: Method,
        params: P,
    ) -> Result<R, RpcError> {
        self.rpc.call(method.name(), params).await
    }

    /// `getinfo`: the build and the user agent of the node.
    pub async fn get_info(&self) -> Result<GetInfoResponse, RpcError> {
        self.call(Method::GetInfo, ()).await
    }

    /// `getblockchaininfo`: the chain, the tip and the value pools.
    pub async fn get_blockchain_info(&self) -> Result<GetBlockchainInfoResponse, RpcError> {
        self.call(Method::GetBlockchainInfo, ()).await
    }

    /// `getblockcount`: the height of the tip. This is the cheapest call that gives the tip.
    pub async fn get_block_count(&self) -> Result<block::Height, RpcError> {
        self.call(Method::GetBlockCount, ()).await.map(block::Height)
    }

    /// `getblockhash`: the hash of the best-chain block at `height`.
    pub async fn get_block_hash(
        &self,
        height: block::Height,
    ) -> Result<GetBlockHashResponse, RpcError> {
        self.call(Method::GetBlockHash, (height.0,)).await
    }

    /// `getblock` with verbosity 0: the serialized block.
    ///
    /// Decodes the hex payload on the blocking thread pool with SIMD [`const_hex::decode`].
    pub async fn get_block_raw(&self, block: HashOrHeight) -> Result<HexData, RpcError> {
        let hex = self.get_block_hex(block).await?;
        let bytes = BlockingTask::spawn(move || decode_hex_rpc(Method::GetBlock, &hex))
            .join()
            .await
            .map_err(|error| RpcError::Transport {
                method: Method::GetBlock.name().to_owned(),
                source: Box::new(error),
            })??;
        Ok(HexData(bytes))
    }

    /// `getblock` with verbosity 0, returning the raw hex string without decoding it on the
    /// Tokio async worker thread.
    pub(crate) async fn get_block_hex(&self, block: HashOrHeight) -> Result<String, RpcError> {
        self.call(Method::GetBlock, (block.to_string(), 0)).await
    }

    /// The best-chain block at `height` from one `getblock` call with verbosity 0. It decodes
    /// the hex payload and block on the blocking thread pool, with
    /// [`RawIndexBlock::from_bytes_at_height`].
    pub async fn block_at_height(&self, height: u32) -> Result<RawIndexBlock, FetchAtHeightError> {
        let hex = self.get_block_hex(HashOrHeight::Height(block::Height(height))).await?;
        BlockingTask::spawn(move || {
            let bytes = decode_hex_rpc(Method::GetBlock, &hex)?;
            Ok(RawIndexBlock::from_bytes_at_height(bytes, height)?)
        })
        .join()
        .await?
    }

    /// `z_gettreestate`: the note commitment tree states after `block`.
    pub async fn z_get_treestate(
        &self,
        block: HashOrHeight,
    ) -> Result<GetTreestateResponse, RpcError> {
        self.call(Method::ZGetTreestate, (block.to_string(),)).await
    }

    /// `z_getsubtreesbyindex`: the completed subtree roots of `pool` from `start`.
    ///
    /// `pool` is `sapling`, `orchard` or `ironwood`. With no `limit`, the node returns all
    /// subtrees from `start`.
    pub async fn z_get_subtrees_by_index(
        &self,
        pool: &str,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<GetSubtreesByIndexResponse, RpcError> {
        match limit {
            Some(limit) => self.call(Method::ZGetSubtreesByIndex, (pool, start, limit)).await,
            None => self.call(Method::ZGetSubtreesByIndex, (pool, start)).await,
        }
    }

    /// `getrawmempool`: the ids of the mempool transactions.
    pub async fn get_raw_mempool(&self) -> Result<GetRawMempoolResponse, RpcError> {
        self.call(Method::GetRawMempool, (false,)).await
    }

    /// `getrawtransaction` with verbose 1: a mempool or best-chain transaction, its decoded
    /// fields and, for a mined transaction, its block height.
    pub async fn get_raw_transaction(
        &self,
        txid: transaction::Hash,
    ) -> Result<GetRawTransactionResponse, RpcError> {
        self.call(Method::GetRawTransaction, (txid.to_string(), 1)).await
    }

    /// `getrawtransaction` with verbose 1, extracting only `hex`, `height`, and `blockhash` so
    /// unused verbose fields are skipped and hex decoding stays off the async worker thread.
    pub(crate) async fn get_raw_transaction_meta(
        &self,
        txid: transaction::Hash,
    ) -> Result<RawTransactionMeta, RpcError> {
        self.call(Method::GetRawTransaction, (txid.to_string(), 1)).await
    }

    /// `sendrawtransaction`: sends a serialized transaction to the mempool of the node.
    ///
    /// This call retries only when the request did not reach the node
    /// ([`RpcError::is_unsent`]). After a timeout, the node can have the transaction already,
    /// and a second attempt then gets the error "transaction already exists in mempool".
    pub async fn send_raw_transaction(
        &self,
        transaction: &[u8],
    ) -> Result<SendRawTransactionResponse, RpcError> {
        let params = (const_hex::encode(transaction),);
        self.rpc.call_with(Method::SendRawTransaction.name(), params, Retries::Unsent).await
    }

    /// `getaddresstxids`: the ids of the transactions that touch the addresses.
    pub async fn get_address_tx_ids(
        &self,
        request: &GetAddressTxIdsRequest,
    ) -> Result<Vec<String>, RpcError> {
        self.call(Method::GetAddressTxIds, (request,)).await
    }

    /// `getaddressbalance`: the transparent balance of the addresses.
    pub async fn get_address_balance(
        &self,
        request: &GetAddressBalanceRequest,
    ) -> Result<GetAddressBalanceResponse, RpcError> {
        self.call(Method::GetAddressBalance, (request,)).await
    }

    /// `getaddressutxos`: the unspent transparent outputs of the addresses.
    pub async fn get_address_utxos(
        &self,
        request: &GetAddressUtxosRequest,
    ) -> Result<GetAddressUtxosResponse, RpcError> {
        self.call(Method::GetAddressUtxos, (request,)).await
    }

    /// `getstandardfee`: the fee per logical action that the node recommends.
    pub async fn get_standard_fee(&self) -> Result<StandardFee, RpcError> {
        self.call(Method::GetStandardFee, ()).await.map(|answer: GetStandardFeeResponse| {
            StandardFee {
                zatoshis_per_action: answer.standard_fee,
                estimator_version: answer.version,
            }
        })
    }
}

/// Minimal `getrawtransaction` response for [`crate::RemoteBackend`], streaming past unused
/// verbose fields without buffering a DOM and deferring SIMD hex decoding off the async worker
/// thread.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum RawTransactionMeta {
    /// Verbosity 0 raw hex string (unexpected for a verbosity 1 request).
    Raw,
    /// Verbosity 1 object with only the fields needed by `RemoteBackend`.
    Object { hex: String, height: Option<i32>, block_hash: Option<block::Hash> },
}

impl<'de> Deserialize<'de> for RawTransactionMeta {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        enum MetaField {
            Hex,
            Height,
            BlockHash,
            Ignore,
        }

        impl<'de> Deserialize<'de> for MetaField {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct FieldVisitor;

                impl Visitor<'_> for FieldVisitor {
                    type Value = MetaField;

                    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                        formatter.write_str("a transaction object field name")
                    }

                    fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                        Ok(match value {
                            "hex" => MetaField::Hex,
                            "height" => MetaField::Height,
                            "blockhash" => MetaField::BlockHash,
                            _ => MetaField::Ignore,
                        })
                    }
                }

                deserializer.deserialize_identifier(FieldVisitor)
            }
        }

        struct OptHexBlockHash;

        impl<'de> DeserializeSeed<'de> for OptHexBlockHash {
            type Value = Option<block::Hash>;

            fn deserialize<D: Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> Result<Self::Value, D::Error> {
                zakura_rpc::methods::opthex::deserialize(deserializer)
            }
        }

        struct MetaVisitor;

        impl<'de> Visitor<'de> for MetaVisitor {
            type Value = RawTransactionMeta;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a raw transaction hex string or verbose transaction object")
            }

            fn visit_str<E: de::Error>(self, _value: &str) -> Result<Self::Value, E> {
                Ok(RawTransactionMeta::Raw)
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut hex: Option<String> = None;
                let mut height: Option<Option<i32>> = None;
                let mut block_hash: Option<Option<block::Hash>> = None;

                while let Some(field) = map.next_key::<MetaField>()? {
                    match field {
                        MetaField::Hex => {
                            if hex.is_some() {
                                return Err(de::Error::duplicate_field("hex"));
                            }
                            hex = Some(map.next_value()?);
                        }
                        MetaField::Height => {
                            if height.is_some() {
                                return Err(de::Error::duplicate_field("height"));
                            }
                            height = Some(map.next_value()?);
                        }
                        MetaField::BlockHash => {
                            if block_hash.is_some() {
                                return Err(de::Error::duplicate_field("blockhash"));
                            }
                            block_hash = Some(map.next_value_seed(OptHexBlockHash)?);
                        }
                        MetaField::Ignore => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }

                let hex = hex.ok_or_else(|| de::Error::missing_field("hex"))?;
                Ok(RawTransactionMeta::Object {
                    hex,
                    height: height.flatten(),
                    block_hash: block_hash.flatten(),
                })
            }
        }

        deserializer.deserialize_any(MetaVisitor)
    }
}

/// The answer of `getstandardfee`, with the fields of the `GetStandardFeeResponse` of
/// `zakura_rpc`, which that crate does not export.
#[derive(Debug, Deserialize)]
struct GetStandardFeeResponse {
    /// The fee per logical action, in zatoshis.
    standard_fee: u64,
    /// The version of the fee estimator.
    version: u32,
}

/// Decodes a hex string using SIMD [`const_hex::decode`], rejecting `0x`/`0X` prefixes for
/// parity with `hex::decode`.
pub(crate) fn decode_hex(hex: &str) -> Result<Vec<u8>, const_hex::FromHexError> {
    let bytes = hex.as_bytes();
    if bytes.starts_with(b"0x") || bytes.starts_with(b"0X") {
        return Err(const_hex::FromHexError::InvalidHexCharacter { c: bytes[1] as char, index: 1 });
    }
    const_hex::decode(bytes)
}

/// Decodes a hex RPC payload with [`decode_hex`], mapping failures to [`RpcError::Decode`].
pub(crate) fn decode_hex_rpc(method: Method, hex: &str) -> Result<Vec<u8>, RpcError> {
    decode_hex(hex).map_err(|error| RpcError::decode_custom(method.name(), error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_applies_default_timeouts() {
        let rpc =
            RpcClient::new(ZakuraClient::config("http://127.0.0.1:8232".parse().unwrap())).unwrap();
        for (method, timeout) in DEFAULT_METHOD_TIMEOUTS {
            assert_eq!(rpc.timeout_for(method.name()), timeout, "{method}");
        }
        assert_eq!(rpc.timeout_for("getbestblockhash"), Duration::from_secs(15));
    }

    #[test]
    fn method_names_round_trip() {
        for method in Method::ALL {
            assert_eq!(Method::from_name(method.name()), Some(method));
            assert_eq!(method.to_string(), method.name());
        }
        assert_eq!(Method::GetBlockchainInfo.name(), "getblockchaininfo");
        assert_eq!(Method::ZGetSubtreesByIndex.name(), "z_getsubtreesbyindex");
        assert_eq!(Method::from_name("getpeerinfo"), None);
    }

    #[test]
    fn explicit_method_timeout_replaces_the_default() {
        let config = ZakuraClient::config("http://127.0.0.1:8232".parse().unwrap())
            .with_method_timeout("getblock", Duration::from_secs(5));
        let rpc = RpcClient::new(config).unwrap();
        assert_eq!(rpc.timeout_for("getblock"), Duration::from_secs(5));
    }

    #[test]
    fn decode_hex_matches_hex_crate_and_rejects_prefixes() {
        for payload in
            [Vec::new(), vec![0x00, 0xab, 0xcd, 0xef], (0u8..=255).cycle().take(4096).collect()]
        {
            let lower = hex::encode(&payload);
            let upper = lower.to_uppercase();
            assert_eq!(decode_hex(&lower).unwrap(), payload);
            assert_eq!(decode_hex(&upper).unwrap(), payload);
        }

        for invalid in ["0x1234", "0X1234", "abc", "zzzz"] {
            assert!(hex::decode(invalid).is_err(), "{invalid:?}");
            assert!(decode_hex(invalid).is_err(), "{invalid:?}");
            assert!(matches!(
                decode_hex_rpc(Method::GetBlock, invalid),
                Err(RpcError::Decode { ref method, .. }) if method == "getblock"
            ));
        }
    }

    #[test]
    fn raw_transaction_meta_streams_real_verbose_fixture_and_edge_cases() {
        let fixture = include_str!("../tests/vectors/getrawtransaction_verbose.json");
        let parsed: RawTransactionMeta = serde_json::from_str(fixture).unwrap();
        let expected_hash: block::Hash =
            "00000000007bacdb373ca240dc6f044f0a816a407bc1924f82a2d84ebfa6103f".parse().unwrap();
        match parsed {
            RawTransactionMeta::Object { hex, height, block_hash } => {
                assert!(!hex.is_empty());
                assert_eq!(height, Some(2_222_000));
                assert_eq!(block_hash, Some(expected_hash));
            }
            RawTransactionMeta::Raw => panic!("expected verbose object"),
        }

        // Mempool object: no height, no blockhash.
        let mempool: RawTransactionMeta =
            serde_json::from_str(r#"{"hex":"deadbeef","confirmations":0}"#).unwrap();
        assert_eq!(
            mempool,
            RawTransactionMeta::Object { hex: "deadbeef".into(), height: None, block_hash: None }
        );

        // Explicit null optional fields.
        let nulls: RawTransactionMeta =
            serde_json::from_str(r#"{"hex":"00","height":null,"blockhash":null}"#).unwrap();
        assert_eq!(
            nulls,
            RawTransactionMeta::Object { hex: "00".into(), height: None, block_hash: None }
        );

        // Side-chain object: negative height with a display-order blockhash.
        let sidechain: RawTransactionMeta = serde_json::from_str(&format!(
            r#"{{"hex":"00","height":-1,"blockhash":"{expected_hash}"}}"#
        ))
        .unwrap();
        assert_eq!(
            sidechain,
            RawTransactionMeta::Object {
                hex: "00".into(),
                height: Some(-1),
                block_hash: Some(expected_hash),
            }
        );

        // Raw hex string (verbosity 0).
        let raw: RawTransactionMeta = serde_json::from_str(r#""deadbeef""#).unwrap();
        assert_eq!(raw, RawTransactionMeta::Raw);

        // Reject malformed blockhash, wrong types, duplicate fields, and missing hex.
        for bad in [
            r#"{"hex":"00","blockhash":"nothex"}"#,
            r#"{"hex":"00","blockhash":"0000"}"#,
            r#"{"hex":"00","blockhash":[0,0,0,0]}"#,
            r#"{"hex":"00","blockhash":null,"blockhash":null}"#,
            r#"{"height":1}"#,
            r#"123"#,
        ] {
            assert!(serde_json::from_str::<RawTransactionMeta>(bad).is_err(), "{bad}");
        }
    }
}
