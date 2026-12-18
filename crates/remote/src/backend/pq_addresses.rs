//! Post-quantum transparent address probing and UTXO decoding for a remote Zakura node.
//!
//! An indexed Zakura node serves PQ transparent coins as canonical `tu` addresses with an empty
//! `script` field in `getaddressutxos`.

use std::collections::HashSet;

use crate::{RpcError, ZakuraClient};
use zakura_chain::{amount::Amount, parameters::Network, transparent};
use zakura_rpc::{
    client::{GetAddressBalanceRequest, GetAddressTxIdsRequest, Utxo},
    methods::{GetAddressUtxosRequest, UtxoAddress},
};
use ztreamer_backend::{AddressUtxo, AddressUtxoOutput, BackendError, PqLock, TransparentAddress};

/// Public zero-commitment Bonsai lock used to probe whether the node's address index accepts PQ
/// transparent addresses.
const PROBE_LOCK: PqLock = PqLock { format: 0, scheme: 1, commitment: [0; 32] };

/// Probes whether `node` indexes PQ transparent addresses on `network`.
///
/// A non-retryable JSON-RPC error response indicates the node does not support PQ address lookups
/// and resolves to `Ok(false)`. Transport, warm-up, and decode failures propagate to the caller.
pub(crate) async fn probe(node: &ZakuraClient, network: &Network) -> Result<bool, RpcError> {
    let addresses = vec![TransparentAddress::pq(network, PROBE_LOCK).to_string()];
    // Each pair of gRPC methods uses a distinct Zakura RPC. A listener may expose only
    // a subset. Bound the history probe to one height, even on a long-running chain.
    let result = async {
        node.get_address_balance(&GetAddressBalanceRequest::new(addresses.clone())).await?;
        node.get_address_tx_ids(&GetAddressTxIdsRequest::new(addresses.clone(), Some(1), Some(1)))
            .await?;
        node.get_address_utxos(&GetAddressUtxosRequest::new(addresses, false)).await?;
        Ok(())
    }
    .await;
    match result {
        Ok(()) => Ok(true),
        Err(error @ RpcError::Rpc { .. }) if !error.is_retryable() => {
            tracing::info!(
                %error,
                "remote zakura does not index post-quantum transparent addresses"
            );
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

/// Converts a `getaddressutxos` entry into an [`AddressUtxo`], validating that any PQ coin uses
/// an empty legacy script, matches `network`, carries a defined lock, and belongs to `requested`.
pub(crate) fn indexed_coin(
    utxo: &Utxo,
    network: &Network,
    requested: &HashSet<TransparentAddress>,
) -> Result<AddressUtxo, BackendError> {
    let (address, hash, index, lock_script, zatoshis, height) = utxo.into_parts();
    let value = Amount::try_from(zatoshis)?;
    let (address, output) = match address {
        UtxoAddress::Transparent(address) => (
            TransparentAddress::Legacy(address),
            AddressUtxoOutput::Legacy(transparent::Output { value, lock_script }),
        ),
        UtxoAddress::Pq(address) => {
            if !lock_script.as_raw_bytes().is_empty() || address.network_kind() != network.kind() {
                return Err(BackendError::Unexpected(
                    "remote zakura sent a PQ UTXO with a legacy script or wrong network".into(),
                ));
            }
            let coin = address.lock().ok_or_else(|| {
                BackendError::Unexpected("remote zakura sent an unknown PQ scheme".into())
            })?;
            let lock =
                PqLock::new(coin.parameters.format(), coin.parameters.scheme(), coin.commitment)
                    .ok_or_else(|| {
                        BackendError::Unexpected(format!(
                            "remote zakura sent an undefined PQ lock ({}, {})",
                            coin.parameters.format(),
                            coin.parameters.scheme(),
                        ))
                    })?;
            (TransparentAddress::pq(network, lock), AddressUtxoOutput::Pq { value, lock })
        }
    };
    if !requested.contains(&address) {
        return Err(BackendError::Unexpected(format!(
            "remote zakura returned an unrequested address {address}"
        )));
    }
    Ok(AddressUtxo {
        address,
        output,
        outpoint: transparent::OutPoint { hash, index: index.index() },
        height,
    })
}
