//! Time-to-live (TTL) types and conversions.

use std::time::Duration;

use crate::error::Error;

/// Expiration policy for cache write and read-with-expire operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ttl {
    /// Expire after the given positive duration.
    ///
    /// Uses millisecond precision (`PX`). Non-zero sub-millisecond durations are clamped up
    /// to `1ms` so they never become `PX 0`. [`Duration::ZERO`] is rejected with
    /// [`Error::InvalidTtl`].
    Duration(Duration),

    /// Store permanently (no expiration), or clear expiration in `get_and_expire`.
    Persist,

    /// Preserve any existing TTL when overwriting a key (`SET ... KEEPTTL`).
    ///
    /// Not valid for `get_and_expire` or `mset_with_ttl` (returns [`Error::InvalidTtl`]).
    Keep,
}

impl From<Duration> for Ttl {
    fn from(d: Duration) -> Self {
        Self::Duration(d)
    }
}

impl From<Option<Duration>> for Ttl {
    fn from(opt: Option<Duration>) -> Self {
        match opt {
            Some(d) => Self::Duration(d),
            None => Self::Persist,
        }
    }
}

/// Normalized TTL instruction passed to [`crate::backend::RedisBackend`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RawTtl {
    /// Expire after the specified positive number of milliseconds (`PX`).
    DurationMs(u64),
    /// No expiration (`PERSIST` or plain `SET`).
    Persist,
    /// Preserve existing expiration (`KEEPTTL`).
    Keep,
}

/// Convert a positive [`Duration`] into milliseconds suitable for Redis `PX` / `PEXPIRE`.
///
/// Rejects [`Duration::ZERO`], clamps non-zero sub-millisecond durations to `1ms`,
/// and guards against `u64` millisecond overflow.
pub(crate) fn duration_to_px_ms(duration: Duration) -> Result<u64, Error> {
    if duration.is_zero() {
        return Err(Error::InvalidTtl("TTL duration must be greater than zero"));
    }
    let millis = duration.as_millis();
    if millis == 0 {
        return Ok(1);
    }
    u64::try_from(millis).map_err(|_| Error::InvalidTtl("TTL duration exceeds u64 milliseconds"))
}

impl Ttl {
    /// Validate and convert into a [`RawTtl`] for the backend.
    pub(crate) fn to_raw_ttl(self, allow_keep: bool) -> Result<RawTtl, Error> {
        match self {
            Self::Duration(d) => Ok(RawTtl::DurationMs(duration_to_px_ms(d)?)),
            Self::Persist => Ok(RawTtl::Persist),
            Self::Keep => {
                if allow_keep {
                    Ok(RawTtl::Keep)
                } else {
                    Err(Error::InvalidTtl(
                        "Ttl::Keep is not supported for this operation",
                    ))
                }
            }
        }
    }
}

/// Remaining time-to-live status returned by [`crate::Cache::ttl`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TtlStatus {
    /// Key does not exist (`PTTL == -2`).
    Missing,
    /// Key exists with no expiration (`PTTL == -1`).
    Persistent,
    /// Key exists and expires after the given remaining duration (`PTTL >= 0`).
    ExpiresIn(Duration),
}

impl TtlStatus {
    /// Convert a Redis `PTTL` integer reply (`-2`, `-1`, or `>= 0` ms) into [`TtlStatus`].
    pub(crate) fn from_pttl_ms(pttl: i64) -> Self {
        match pttl {
            ms if ms >= 0 => Self::ExpiresIn(Duration::from_millis(ms as u64)),
            -1 => Self::Persistent,
            _ => Self::Missing,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ttl_from_conversions() {
        assert_eq!(
            Ttl::from(Duration::from_secs(5)),
            Ttl::Duration(Duration::from_secs(5))
        );
        assert_eq!(
            Ttl::from(Some(Duration::from_secs(5))),
            Ttl::Duration(Duration::from_secs(5))
        );
        assert_eq!(Ttl::from(None), Ttl::Persist);
    }

    #[test]
    fn duration_to_raw_ttl_rejects_zero() {
        assert!(matches!(
            Ttl::Duration(Duration::ZERO).to_raw_ttl(true),
            Err(Error::InvalidTtl(_))
        ));
    }

    #[test]
    fn sub_millisecond_non_zero_clamps_to_1ms() {
        assert_eq!(
            Ttl::Duration(Duration::from_nanos(1))
                .to_raw_ttl(true)
                .unwrap(),
            RawTtl::DurationMs(1)
        );
        assert_eq!(
            Ttl::Duration(Duration::from_micros(999))
                .to_raw_ttl(true)
                .unwrap(),
            RawTtl::DurationMs(1)
        );
        assert_eq!(
            Ttl::Duration(Duration::from_millis(1500))
                .to_raw_ttl(true)
                .unwrap(),
            RawTtl::DurationMs(1500)
        );
    }

    #[test]
    fn duration_overflow_is_rejected() {
        assert!(matches!(
            Ttl::Duration(Duration::MAX).to_raw_ttl(true),
            Err(Error::InvalidTtl(_))
        ));
    }

    #[test]
    fn keep_respects_allow_keep_flag() {
        assert_eq!(Ttl::Keep.to_raw_ttl(true).unwrap(), RawTtl::Keep);
        assert!(matches!(
            Ttl::Keep.to_raw_ttl(false),
            Err(Error::InvalidTtl(_))
        ));
    }

    #[test]
    fn ttl_status_from_pttl_ms() {
        assert_eq!(TtlStatus::from_pttl_ms(-2), TtlStatus::Missing);
        assert_eq!(TtlStatus::from_pttl_ms(-1), TtlStatus::Persistent);
        assert_eq!(
            TtlStatus::from_pttl_ms(0),
            TtlStatus::ExpiresIn(Duration::from_millis(0))
        );
        assert_eq!(
            TtlStatus::from_pttl_ms(4200),
            TtlStatus::ExpiresIn(Duration::from_millis(4200))
        );
    }
}
