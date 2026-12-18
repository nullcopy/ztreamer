//! Transparent query addresses for legacy (`t1…`/`t3…`) and post-quantum (`tu1…`) outputs.
//!
//! Post-quantum transparent lookup addresses use ZIP 316 Revision 2 `tu` Unified Addresses
//! (`tu` on Mainnet, `tutest` on Testnet, `turegtest` on Regtest) containing a single PQ receiver
//! item (`0x04`, 32-byte commitment). Lookup accepts optional valid metadata (including Address
//! Expiry `0xE0`/`0xE1`), while [`fmt::Display`] emits the canonical lowercase, metadata-free
//! single-receiver `tu` string for the served network.

mod ua;

use std::fmt;

use zakura_chain::{parameters::Network, transparent};

/// Format 0 (32-byte BLAKE2b-256 script body commitment personalized with `"ZcashIP273Script"`).
const PQ_FORMAT_0: u8 = 0;
/// Scheme 1 within format 0: Bonsai (ZPQ-B2SB-160).
#[cfg(test)]
const PQ_SCHEME_BONSAI: u8 = 1;

/// A transparent address accepted by `CompactTxStreamer` address RPCs: either a legacy
/// P2PKH/P2SH address (`t1…`/`t3…`) or a ZIP 316 Revision 2 `tu` Unified Address carrying a
/// single post-quantum transparent receiver (`tu1…` on Mainnet).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TransparentAddress {
    /// A legacy P2PKH or P2SH transparent address.
    Legacy(transparent::Address),
    /// A ZIP 316 Revision 2 single-PQ-receiver `tu` Unified Address, stored in decoded canonical
    /// form so bare and expiry-bearing spellings deduplicate to one lock.
    Pq {
        /// Canonical lowercase HRP for the served network (`tu`, `tutest`, or `turegtest`).
        hrp: &'static str,
        /// The decoded `(format, scheme, commitment)` lock.
        lock: PqLock,
    },
}

impl TransparentAddress {
    /// Parses a legacy transparent address or a ZIP 316 Revision 2 single-PQ-receiver `tu`
    /// Unified Address for `network`.
    ///
    /// Legacy addresses must use the network's transparent prefix (shared by Testnet and Regtest).
    /// PQ lookup strings must be at most 256 characters, carry the served network's canonical
    /// `tu` HRP, pass Bech32m / F4Jumble / 16-byte HRP-padding validation, contain exactly one
    /// data item (a format-0 PQ receiver with any 1-byte scheme and 32-byte commitment), and carry
    /// only valid expiry (`0xE0`/`0xE1`) or SHOULD-understand (`0xC0..=0xDF`) metadata items.
    pub fn parse(address: &str, network: &Network) -> Result<Self, ParseTransparentAddressError> {
        if let Ok(legacy) = address.parse::<transparent::Address>() {
            if legacy.network_kind() != network.t_addr_kind() {
                return Err(ParseTransparentAddressError::Invalid);
            }
            return Ok(Self::Legacy(legacy));
        }
        if let Some((hrp, lock)) = ua::parse_pq_tu_lookup(address, network)? {
            return Ok(Self::Pq { hrp, lock });
        }
        Err(ParseTransparentAddressError::Invalid)
    }

    /// Constructs a canonical post-quantum transparent lookup address for `network` and `lock`.
    pub fn pq(network: &Network, lock: PqLock) -> Self {
        Self::Pq { hrp: ua::canonical_pq_hrp(network), lock }
    }

    /// Returns `true` if this is a post-quantum transparent address.
    pub const fn is_pq(&self) -> bool {
        matches!(self, Self::Pq { .. })
    }

    /// Returns the decoded [`PqLock`] if this is a post-quantum transparent address.
    pub const fn pq_lock(&self) -> Option<PqLock> {
        match self {
            Self::Legacy(_) => None,
            Self::Pq { lock, .. } => Some(*lock),
        }
    }
}

impl From<transparent::Address> for TransparentAddress {
    fn from(address: transparent::Address) -> Self {
        Self::Legacy(address)
    }
}

impl fmt::Display for TransparentAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Legacy(address) => fmt::Display::fmt(address, f),
            Self::Pq { hrp, lock } => f.write_str(&ua::encode_pq_tu_canonical(hrp, *lock)),
        }
    }
}

/// What a v7 post-quantum transparent output is locked to: a parameter set header
/// `(format, scheme)` and a 32-byte commitment to its spending script body.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PqLock {
    /// One-byte output format (`0` for format 0: BLAKE2b-256 commitment personalized with
    /// `"ZcashIP273Script"`).
    pub format: u8,
    /// One-byte signature scheme within `format` (`1` for Bonsai / ZPQ-B2SB-160).
    pub scheme: u8,
    /// 32-byte commitment to the spending script body (`BLAKE2b-256("ZcashIP273Script", body)`
    /// for format 0).
    pub commitment: [u8; 32],
}

impl PqLock {
    /// Constructs a [`PqLock`] if `format` names a defined output format.
    ///
    /// Format `0` accepts any syntactically valid 1-byte signature `scheme` so backends that do
    /// not index an unrecognized scheme can report `UNIMPLEMENTED` rather than `INVALID_ARGUMENT`.
    pub const fn new(format: u8, scheme: u8, commitment: [u8; 32]) -> Option<Self> {
        match format {
            PQ_FORMAT_0 => Some(Self { format, scheme, commitment }),
            _ => None,
        }
    }
}

/// Error returned when parsing a transparent address string fails.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ParseTransparentAddressError {
    /// The string is neither a valid legacy transparent address nor a valid PQ lookup address.
    #[error("not a valid legacy or post-quantum transparent address")]
    Invalid,
    /// The `tu` HRP of a post-quantum transparent lookup address does not match the served network.
    #[error("post-quantum address HRP {hrp:?} is not valid for this network")]
    WrongNetwork {
        /// The human-readable part found in the address.
        hrp: String,
    },
}

#[cfg(test)]
mod tests;
