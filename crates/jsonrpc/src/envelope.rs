//! JSON-RPC 2.0 request and response bodies.

use serde::{Deserialize, Serialize, Serializer, de::DeserializeOwned};
use serde_json::value::RawValue;

use crate::{RpcError, RpcErrorObject};

/// Pre-encoded JSON-RPC `params` payload, avoiding `serde_json::Value` DOM construction.
pub(crate) enum Params<'a> {
    /// Empty positional parameter list (`[]`).
    Empty,
    /// Pre-serialized JSON parameter value.
    Raw(&'a RawValue),
}

impl Serialize for Params<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Empty => [(); 0].serialize(serializer),
            Self::Raw(raw) => raw.serialize(serializer),
        }
    }
}

#[derive(Serialize)]
pub(crate) struct Request<'a> {
    pub jsonrpc: &'static str,
    pub id: u64,
    pub method: &'a str,
    pub params: Params<'a>,
}

impl<'a> Request<'a> {
    pub(crate) const fn new(id: u64, method: &'a str, params: Option<&'a RawValue>) -> Self {
        let params = match params {
            Some(raw) => Params::Raw(raw),
            None => Params::Empty,
        };
        Self { jsonrpc: "2.0", id, method, params }
    }
}

/// Serializes request `params` once into raw JSON, normalizing `null` (such as `()`) to `[]`.
pub(crate) fn encode_params<P: Serialize>(
    method: &str,
    params: &P,
) -> Result<Option<Box<RawValue>>, RpcError> {
    let raw = serde_json::value::to_raw_value(params).map_err(|error| RpcError::Protocol {
        method: method.to_owned(),
        detail: format!("cannot serialize params: {error}"),
    })?;
    // `()` serializes as null; zcash clients send an empty positional list instead.
    Ok((raw.get() != "null").then_some(raw))
}

#[derive(Deserialize)]
#[serde(bound(deserialize = "R: Deserialize<'de>"))]
struct Response<'a, R> {
    #[serde(default)]
    result: Option<R>,
    #[serde(default)]
    error: Option<RpcErrorObject>,
    #[serde(default, borrow)]
    id: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct RawResponse<'a> {
    #[serde(default, borrow)]
    result: Option<&'a RawValue>,
    #[serde(default)]
    error: Option<RpcErrorObject>,
    #[serde(default, borrow)]
    id: Option<&'a RawValue>,
}

/// Parses a response body directly into `R` for `expected_id`, without building a DOM.
pub(crate) fn parse_response<R: DeserializeOwned>(
    method: &str,
    expected_id: u64,
    body: &[u8],
) -> Result<R, RpcError> {
    if let Ok(response) = serde_json::from_slice::<Response<'_, R>>(body) {
        if let Some(error) = response.error {
            return Err(RpcError::from_object(method, error));
        }
        check_id(method, expected_id, response.id)?;
        return match response.result {
            Some(result) => Ok(result),
            None => serde_json::from_str("null")
                .map_err(|source| RpcError::Decode { method: method.to_owned(), source }),
        };
    }

    // Slow path: separate malformed envelopes, RPC errors with unexpected result shapes, and
    // mismatched ids from `result` decode errors.
    let response: RawResponse<'_> =
        serde_json::from_slice(body).map_err(|error| RpcError::Protocol {
            method: method.to_owned(),
            detail: format!("not a JSON-RPC response: {error}"),
        })?;
    if let Some(error) = response.error {
        return Err(RpcError::from_object(method, error));
    }
    check_id(method, expected_id, response.id)?;
    let raw = response.result.map_or("null", RawValue::get);
    serde_json::from_str(raw)
        .map_err(|source| RpcError::Decode { method: method.to_owned(), source })
}

fn check_id(method: &str, expected_id: u64, id: Option<&RawValue>) -> Result<(), RpcError> {
    if id.and_then(|raw| raw.get().parse::<u64>().ok()) == Some(expected_id) {
        return Ok(());
    }
    Err(RpcError::Protocol {
        method: method.to_owned(),
        detail: format!("response id {id:?} does not match request id {expected_id}"),
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::RpcCode;

    #[test]
    fn request_is_strict_2_0() {
        let params = encode_params("getblock", &("5", 0)).unwrap();
        let request = Request::new(7, "getblock", params.as_deref());
        assert_eq!(
            serde_json::to_value(&request).unwrap(),
            json!({"jsonrpc": "2.0", "id": 7, "method": "getblock", "params": ["5", 0]})
        );

        let empty = encode_params("getblockcount", &()).unwrap();
        let request = Request::new(8, "getblockcount", empty.as_deref());
        assert_eq!(
            serde_json::to_value(&request).unwrap(),
            json!({"jsonrpc": "2.0", "id": 8, "method": "getblockcount", "params": []})
        );
    }

    #[test]
    fn result_and_error_shapes() {
        let ok = br#"{"jsonrpc":"2.0","result":{"a":1},"id":3}"#;
        assert_eq!(parse_response::<Value>("m", 3, ok).unwrap(), json!({"a": 1}));

        let null = br#"{"jsonrpc":"2.0","result":null,"id":3}"#;
        assert_eq!(parse_response::<Value>("m", 3, null).unwrap(), Value::Null);
        assert_eq!(parse_response::<Option<u32>>("m", 3, null).unwrap(), None);
        assert!(matches!(parse_response::<u32>("m", 3, null), Err(RpcError::Decode { .. })));

        let missing_result = br#"{"jsonrpc":"2.0","id":3}"#;
        assert_eq!(parse_response::<Value>("m", 3, missing_result).unwrap(), Value::Null);

        let bitcoind_style = br#"{"result":null,"error":{"code":-8,"message":"bad"},"id":3}"#;
        match parse_response::<u32>("m", 3, bitcoind_style).unwrap_err() {
            RpcError::Rpc { code, message, .. } => {
                assert_eq!(code, RpcCode(-8));
                assert_eq!(message, "bad");
            }
            other => panic!("unexpected {other:?}"),
        }

        let error_with_wrong_result_type =
            br#"{"result":"wrong","error":{"code":-8,"message":"bad"},"id":null}"#;
        assert!(matches!(
            parse_response::<u32>("m", 3, error_with_wrong_result_type),
            Err(RpcError::Rpc { code: RpcCode(-8), .. })
        ));

        let wrong_id = br#"{"jsonrpc":"2.0","result":1,"id":4}"#;
        assert!(matches!(parse_response::<u32>("m", 3, wrong_id), Err(RpcError::Protocol { .. })));

        let wrong_id_and_bad_result = br#"{"jsonrpc":"2.0","result":"nope","id":4}"#;
        assert!(matches!(
            parse_response::<u32>("m", 3, wrong_id_and_bad_result),
            Err(RpcError::Protocol { .. })
        ));

        let bad_result_type = br#"{"jsonrpc":"2.0","result":"nope","id":3}"#;
        assert!(matches!(
            parse_response::<u32>("m", 3, bad_result_type),
            Err(RpcError::Decode { .. })
        ));

        let string_id = br#"{"jsonrpc":"2.0","result":1,"id":"3"}"#;
        assert!(matches!(parse_response::<u32>("m", 3, string_id), Err(RpcError::Protocol { .. })));

        let float_id = br#"{"jsonrpc":"2.0","result":1,"id":3.0}"#;
        assert!(matches!(parse_response::<u32>("m", 3, float_id), Err(RpcError::Protocol { .. })));

        let garbage = b"<html>";
        assert!(matches!(parse_response::<Value>("m", 3, garbage), Err(RpcError::Protocol { .. })));
    }
}
