use laravel::config::Section;

pub const MIN_RESERVATION_TTL_SECS: i64 = 10;
pub const MAX_RESERVATION_TTL_SECS: i64 = 86_400;
pub const MAX_ALLOWED_SINGLE_OP: i64 = 1_000_000_000;

#[derive(Debug, Clone, Section)]
#[non_exhaustive]
pub struct AiCreditsConfig {
    /// Default reservation hold lifetime in seconds before stale sweeps can release it.
    #[env("AI_CREDITS_RESERVATION_TTL_SECS", default = 900)]
    pub default_reservation_ttl_secs: i64,

    /// Maximum single credit grant amount (1..=1_000_000_000).
    #[env("AI_CREDITS_MAX_SINGLE_GRANT", default = 1_000_000)]
    pub max_single_grant: i64,

    /// Maximum single credit reservation amount (1..=1_000_000_000).
    #[env("AI_CREDITS_MAX_SINGLE_RESERVATION", default = 100_000)]
    pub max_single_reservation: i64,

    /// Maximum outbox delivery attempts before marking an event `failed`.
    #[env("AI_CREDITS_MAX_OUTBOX_ATTEMPTS", default = 8)]
    pub max_outbox_attempts: i32,

    /// Base backoff delay in seconds between outbox retries (doubles per attempt, capped at 1h).
    #[env("AI_CREDITS_OUTBOX_BACKOFF_SECS", default = 15)]
    pub outbox_backoff_base_secs: i64,

    /// Outbox worker claim lease in seconds (must exceed `outbox_sink_timeout_secs`).
    #[env("AI_CREDITS_OUTBOX_LEASE_SECS", default = 60)]
    pub outbox_lease_secs: i64,

    /// Maximum time in seconds to wait for a single outbox sink delivery call.
    #[env("AI_CREDITS_OUTBOX_SINK_TIMEOUT_SECS", default = 30)]
    pub outbox_sink_timeout_secs: u64,
}

impl AiCreditsConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !(MIN_RESERVATION_TTL_SECS..=MAX_RESERVATION_TTL_SECS)
            .contains(&self.default_reservation_ttl_secs)
        {
            return Err(format!(
                "default_reservation_ttl_secs must be {MIN_RESERVATION_TTL_SECS}..={MAX_RESERVATION_TTL_SECS}"
            ));
        }
        if !(1..=MAX_ALLOWED_SINGLE_OP).contains(&self.max_single_grant) {
            return Err(format!(
                "max_single_grant must be 1..={MAX_ALLOWED_SINGLE_OP}"
            ));
        }
        if !(1..=MAX_ALLOWED_SINGLE_OP).contains(&self.max_single_reservation) {
            return Err(format!(
                "max_single_reservation must be 1..={MAX_ALLOWED_SINGLE_OP}"
            ));
        }
        if self.max_outbox_attempts <= 0 || self.max_outbox_attempts > 100 {
            return Err("max_outbox_attempts must be 1..=100".into());
        }
        if self.outbox_backoff_base_secs <= 0 || self.outbox_backoff_base_secs > 3600 {
            return Err("outbox_backoff_base_secs must be 1..=3600".into());
        }
        if self.outbox_lease_secs < 5 || self.outbox_lease_secs > 3600 {
            return Err("outbox_lease_secs must be 5..=3600".into());
        }
        if self.outbox_sink_timeout_secs == 0
            || i64::try_from(self.outbox_sink_timeout_secs).unwrap_or(i64::MAX)
                >= self.outbox_lease_secs
        {
            return Err(
                "outbox_sink_timeout_secs must be positive and strictly less than outbox_lease_secs"
                    .into(),
            );
        }
        Ok(())
    }
}
