use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct CreditAccount {
    pub owner_id: String,
    pub balance: i64,
    pub reserved: i64,
    pub available: i64,
}

impl CreditAccount {
    pub fn try_new(owner_id: String, balance: i64, reserved: i64) -> Result<Self, String> {
        if balance < 0 || reserved < 0 || reserved > balance {
            return Err(format!(
                "invalid account state for `{owner_id}`: balance={balance}, reserved={reserved}"
            ));
        }
        Ok(Self {
            owner_id,
            balance,
            reserved,
            available: balance - reserved,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReservationStatus {
    Reserved,
    Committed,
    Released,
    Expired,
}

impl ReservationStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Reserved => "reserved",
            Self::Committed => "committed",
            Self::Released => "released",
            Self::Expired => "expired",
        }
    }

    pub fn try_parse(raw: &str) -> Result<Self, String> {
        match raw {
            "reserved" => Ok(Self::Reserved),
            "committed" => Ok(Self::Committed),
            "released" => Ok(Self::Released),
            "expired" => Ok(Self::Expired),
            other => Err(format!("unknown reservation status `{other}`")),
        }
    }
}

/// Public reservation view. Internal DB `id` and client `idempotency_key` are omitted from JSON.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct CreditReservation {
    #[serde(skip_serializing)]
    pub id: i64,
    pub public_id: String,
    pub owner_id: String,
    #[serde(skip_serializing)]
    pub idempotency_key: String,
    pub amount: i64,
    pub status: ReservationStatus,
    pub meter_event_name: String,
    pub metadata: serde_json::Value,
    pub expires_at: i64,
    pub finalized_at: Option<i64>,
}

/// Explicitly separates newly created holds from idempotent replays so callers never launch
/// duplicate downstream jobs for the same reservation.
#[derive(Debug, Clone)]
pub enum ReserveOutcome {
    Created(CreditReservation),
    Existing(CreditReservation),
}

impl ReserveOutcome {
    pub fn reservation(&self) -> &CreditReservation {
        match self {
            Self::Created(r) | Self::Existing(r) => r,
        }
    }

    pub fn into_reservation(self) -> CreditReservation {
        match self {
            Self::Created(r) | Self::Existing(r) => r,
        }
    }

    pub fn is_created(&self) -> bool {
        matches!(self, Self::Created(_))
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct OutboxEvent {
    pub id: i64,
    pub reservation_id: i64,
    /// Stable receiver-side deduplication key (equal to the reservation `public_id`).
    pub event_key: String,
    pub owner_id: String,
    pub event_name: String,
    pub amount: i64,
    pub metadata: serde_json::Value,
    pub committed_at: i64,
    pub attempts: i32,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct FlushOutboxReport {
    pub claimed: usize,
    pub sent: usize,
    pub failed: usize,
    pub dead_lettered: usize,
    pub lost_lease: usize,
}
