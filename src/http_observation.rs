//! Bounded, response-authored HTTP evidence. No credentials or request bodies.
use crate::types::Address;
use reqwest::{Method, StatusCode};

#[derive(Debug, Clone)]
pub struct ResponseMetadata {
    pub(crate) method: Method,
    pub(crate) path: String,
    pub(crate) request_origin: String,
    pub(crate) response_origin: String,
    pub(crate) response_path: String,
    pub(crate) status: StatusCode,
    pub(crate) signer: Option<Address>,
    pub(crate) content_type: Option<String>,
    pub(crate) retry_after: Option<String>,
    pub(crate) remaining: Option<String>,
    pub(crate) reset: Option<String>,
    pub(crate) tier: Option<String>,
    pub(crate) body_hash: Option<[u8; 32]>,
}
impl ResponseMetadata {
    pub fn method(&self) -> &Method {
        &self.method
    }
    pub fn path(&self) -> &str {
        &self.path
    }
    pub fn request_origin(&self) -> &str {
        &self.request_origin
    }
    pub fn response_origin(&self) -> &str {
        &self.response_origin
    }
    pub fn response_path(&self) -> &str {
        &self.response_path
    }
    pub fn status(&self) -> StatusCode {
        self.status
    }
    pub fn authenticated_signer(&self) -> Option<Address> {
        self.signer
    }
    pub fn content_type(&self) -> Option<&str> {
        self.content_type.as_deref()
    }
    pub fn retry_after(&self) -> Option<&str> {
        self.retry_after.as_deref()
    }
    pub fn rate_remaining(&self) -> Option<&str> {
        self.remaining.as_deref()
    }
    pub fn rate_reset(&self) -> Option<&str> {
        self.reset.as_deref()
    }
    pub fn rate_tier(&self) -> Option<&str> {
        self.tier.as_deref()
    }
    pub fn same_endpoint(&self) -> bool {
        self.request_origin == self.response_origin && self.path == self.response_path
    }
    pub fn matches_body(&self, body: &str) -> bool {
        use sha2::{Digest, Sha256};
        Some(<[u8; 32]>::from(Sha256::digest(body.as_bytes()))) == self.body_hash
    }
}

#[derive(Debug)]
pub struct ObservedResponse<T> {
    pub data: T,
    pub observation: Option<ResponseMetadata>,
}

#[derive(Clone, Debug, serde::Deserialize)]
pub struct RateLimitTier {
    pub tier: String,
    pub tier_details: RateLimitTierDetails,
    pub period: u64,
    /// Sent by the venue (seen 9 Nov and 4 Dec 2026, e.g. 30000); not used. Declared so the reply carries no
    /// unknown field. Any JSON value or its absence is accepted, so a change of its type cannot fail the tier read.
    #[serde(default)]
    pub next_tier_threshold: Option<serde_json::Value>,
    /// Sent by the venue next to the tier's own limits (seen first on 17 Dec 2026, equal to `tier_details`'s four
    /// limits). Its meaning is not verified. Read when it has that shape; absent, null or another shape is `None`
    /// and never fails the tier read.
    #[serde(default, deserialize_with = "effective_limits")]
    pub effective_limits: Option<EffectiveLimits>,
    /// Sent by the venue (seen first on 17 Dec 2026, value 1). Its meaning is not verified. Any JSON number reads;
    /// absent, null or another type is `None` and never fails the tier read.
    #[serde(default, deserialize_with = "rate_limit_multiplier")]
    pub rate_limit_multiplier: Option<f64>,
}
/// The four limits of the tier reply's `effective_limits` object.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
pub struct EffectiveLimits {
    pub order_rate_per_sec: u64,
    pub order_burst: u64,
    pub cancel_rate_per_sec: u64,
    pub cancel_burst: u64,
}
fn effective_limits<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<EffectiveLimits>, D::Error> {
    lenient(
        deserializer,
        "effective_limits",
        serde_json::Value::is_object,
    )
}
fn rate_limit_multiplier<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<f64>, D::Error> {
    lenient(
        deserializer,
        "rate_limit_multiplier",
        serde_json::Value::is_number,
    )
}
/// Reads a declared part of the tier reply that nothing depends on: `Some` when the value is of the JSON type
/// `declared_type` accepts and has the declared shape, `None` when it is null or anything else (an array is not read
/// as an object's fields by position). Never an error of its own, so a change of this part cannot fail the tier
/// read. With `tracing`, a value that is not read is logged as a warning with the value, and unknown fields inside
/// a value that is read are logged as the reply's own unknown fields are.
fn lenient<'de, D, T>(
    deserializer: D,
    field: &'static str,
    declared_type: fn(&serde_json::Value) -> bool,
) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::de::DeserializeOwned,
{
    let value = <serde_json::Value as serde::Deserialize>::deserialize(deserializer)?;
    if value.is_null() {
        return Ok(None);
    }
    #[cfg(feature = "tracing")]
    {
        let mut unknown = Vec::new();
        let read = if declared_type(&value) {
            serde_ignored::deserialize::<_, _, T>(value.clone(), |path| {
                unknown.push(path.to_string());
            })
            .map_err(|error| error.to_string())
        } else {
            Err("not the declared JSON type".to_owned())
        };
        match read {
            Ok(read) => {
                for path in unknown {
                    tracing::warn!(
                        type_name = %std::any::type_name::<T>(),
                        field = %format_args!("{field}.{path}"),
                        value = %value.get(&path).unwrap_or(&serde_json::Value::Null),
                        "unknown field in API response"
                    );
                }
                Ok(Some(read))
            }
            Err(error) => {
                tracing::warn!(
                    field = %field,
                    value = %value,
                    error = %error,
                    "rate-limit tier field has another shape than declared; not read"
                );
                Ok(None)
            }
        }
    }
    #[cfg(not(feature = "tracing"))]
    {
        let _: &str = field;
        Ok(declared_type(&value)
            .then(|| serde_json::from_value(value).ok())
            .flatten())
    }
}
#[derive(Clone, Debug, serde::Deserialize)]
pub struct RateLimitTierDetails {
    pub order_rate_per_sec: u64,
    pub order_burst: u64,
    pub cancel_rate_per_sec: u64,
    pub cancel_burst: u64,
    pub allow_negative: bool,
    pub volume_threshold: u64,
    /// Sent by the venue (seen 9 Nov and 4 Dec 2026, e.g. "standard"); not used. Declared so the reply carries no
    /// unknown field. Any JSON value or its absence is accepted, so a change of its type cannot fail the tier read.
    #[serde(default)]
    pub name: Option<serde_json::Value>,
}
