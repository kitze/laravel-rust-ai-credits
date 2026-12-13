use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use laravel::db;
use laravel::errors::Status;
use serde_json::Value;

use crate::config::{AiCreditsConfig, MAX_RESERVATION_TTL_SECS, MIN_RESERVATION_TTL_SECS};
use crate::models::{
    CreditAccount, CreditReservation, FlushOutboxReport, OutboxEvent, ReservationStatus,
    ReserveOutcome,
};

const MAX_OWNER_ID_LEN: usize = 128;
const MAX_KEY_LEN: usize = 191;
const MAX_REASON_LEN: usize = 128;
const MAX_EVENT_NAME_LEN: usize = 128;
const MAX_METADATA_BYTES: usize = 16 * 1024;
const MAX_BACKOFF_SECS: i64 = 3600;
const MAX_LAST_ERROR_CHARS: usize = 300;
const MAX_ACCOUNT_BALANCE: i64 = 1_000_000_000_000;
const CORRUPTED_TX_PREFIX: &str = "AI_CREDITS_CORRUPTED:";
const SWEEP_INVARIANT_ERR: &str = "AI_CREDITS_SWEEP_INVARIANT_VIOLATION";
const SWEEP_QUARANTINE_SECS: i64 = 60;

fn extract_corrupted_tx_error(err: &laravel::Error) -> Option<AiCreditsError> {
    let text = err.to_string();
    let idx = text.find(CORRUPTED_TX_PREFIX)?;
    Some(AiCreditsError::CorruptedState(
        text[idx + CORRUPTED_TX_PREFIX.len()..].to_owned(),
    ))
}

#[derive(Debug, thiserror::Error, Status)]
#[non_exhaustive]
pub enum AiCreditsError {
    #[error("Insufficient AI credits available.")]
    #[status(402)]
    InsufficientCredits,

    #[error("Credit reservation not found.")]
    #[status(404)]
    NotFound,

    #[error("Idempotency key reused with conflicting parameters.")]
    #[status(409)]
    IdempotencyConflict,

    #[error("Invalid reservation state transition from `{0}`.")]
    #[status(409)]
    InvalidReservationState(String),

    #[error("Account balance would exceed supported capacity.")]
    #[status(409)]
    BalanceCapacityExceeded,

    #[error("Invalid AI credits input: {0}")]
    #[status(422)]
    InvalidInput(String),

    #[error("Invalid AI credits configuration: {0}")]
    #[status(500)]
    InvalidConfig(String),

    #[error("Corrupted credit ledger record encountered.")]
    #[status(500)]
    CorruptedState(String),

    #[error("An internal database error occurred.")]
    #[status(500)]
    Database,
}

impl From<laravel::Error> for AiCreditsError {
    fn from(err: laravel::Error) -> Self {
        tracing::error!(error = %err, "laravel-rust-ai-credits database error");
        Self::Database
    }
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct GrantCredits {
    pub owner_id: String,
    pub amount: i64,
    pub idempotency_key: String,
    pub reason: String,
}

impl GrantCredits {
    pub fn new(
        owner_id: impl Into<String>,
        amount: i64,
        idempotency_key: impl Into<String>,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            owner_id: owner_id.into(),
            amount,
            idempotency_key: idempotency_key.into(),
            reason: reason.into(),
        }
    }
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReserveCredits {
    pub owner_id: String,
    pub amount: i64,
    pub idempotency_key: String,
    pub meter_event_name: String,
    pub metadata: Value,
    pub ttl_secs: Option<i64>,
}

impl ReserveCredits {
    pub fn new(
        owner_id: impl Into<String>,
        amount: i64,
        idempotency_key: impl Into<String>,
        meter_event_name: impl Into<String>,
    ) -> Self {
        Self {
            owner_id: owner_id.into(),
            amount,
            idempotency_key: idempotency_key.into(),
            meter_event_name: meter_event_name.into(),
            metadata: Value::Object(Default::default()),
            ttl_secs: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct AiCreditsService {
    config: AiCreditsConfig,
}

fn validate_strict_id(label: &str, value: &str, max_len: usize) -> Result<String, AiCreditsError> {
    if value.is_empty() || value.len() > max_len {
        return Err(AiCreditsError::InvalidInput(format!(
            "{label} must be 1..={max_len} bytes"
        )));
    }
    if value.trim() != value || value.chars().any(char::is_control) {
        return Err(AiCreditsError::InvalidInput(format!(
            "{label} must not have leading/trailing whitespace or control characters"
        )));
    }
    Ok(value.to_owned())
}

fn canonicalize_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut sorted = BTreeMap::new();
            for (k, v) in map {
                sorted.insert(k.clone(), canonicalize_json(v));
            }
            let mut out = serde_json::Map::new();
            for (k, v) in sorted {
                out.insert(k, v);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize_json).collect()),
        other => other.clone(),
    }
}

fn serialize_canonical_metadata(value: &Value) -> Result<String, AiCreditsError> {
    if !value.is_object() {
        return Err(AiCreditsError::InvalidInput(
            "metadata must be a JSON object".into(),
        ));
    }
    let canonical = canonicalize_json(value);
    let json = serde_json::to_string(&canonical)
        .map_err(|e| AiCreditsError::InvalidInput(format!("invalid metadata JSON: {e}")))?;
    if json.len() > MAX_METADATA_BYTES {
        return Err(AiCreditsError::InvalidInput(format!(
            "metadata exceeds {MAX_METADATA_BYTES} bytes"
        )));
    }
    Ok(json)
}

fn sanitize_sink_error(msg: &str) -> String {
    msg.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(MAX_LAST_ERROR_CHARS)
        .collect()
}

fn parse_metadata_object(raw: &str) -> Result<Value, AiCreditsError> {
    let parsed: Value = serde_json::from_str(raw)
        .map_err(|e| AiCreditsError::CorruptedState(format!("invalid metadata JSON: {e}")))?;
    if !parsed.is_object() {
        return Err(AiCreditsError::CorruptedState(
            "stored metadata is not a JSON object".into(),
        ));
    }
    Ok(parsed)
}

fn parse_reservation_row(row: &db::Row) -> Result<(CreditReservation, String), AiCreditsError> {
    let id: i64 = row.try_get("id")?;
    let public_id: String = row.try_get("public_id")?;
    let owner_id: String = row.try_get("owner_id")?;
    let idempotency_key: String = row.try_get("idempotency_key")?;
    let amount: i64 = row.try_get("amount")?;
    let status_raw: String = row.try_get("status")?;
    let meter_event_name: String = row.try_get("meter_event_name")?;
    let metadata_json: String = row.try_get("metadata_json")?;
    let expires_at: i64 = row.try_get("expires_at")?;
    let finalized_at: Option<i64> = row.try_get("finalized_at")?;

    let status = ReservationStatus::try_parse(&status_raw).map_err(AiCreditsError::CorruptedState)?;
    let metadata = parse_metadata_object(&metadata_json)?;

    Ok((
        CreditReservation {
            id,
            public_id,
            owner_id,
            idempotency_key,
            amount,
            status,
            meter_event_name,
            metadata,
            expires_at,
            finalized_at,
        },
        metadata_json,
    ))
}

impl AiCreditsService {
    pub fn try_new(config: AiCreditsConfig) -> Result<Self, AiCreditsError> {
        config.validate().map_err(AiCreditsError::InvalidConfig)?;
        Ok(Self { config })
    }

    pub fn new(config: AiCreditsConfig) -> Self {
        Self { config }
    }

    pub fn config(&self) -> &AiCreditsConfig {
        &self.config
    }

    fn ensure_valid_config(&self) -> Result<(), AiCreditsError> {
        self.config
            .validate()
            .map_err(AiCreditsError::InvalidConfig)
    }

    /// Reads an owner's balance and currently reserved credits (returns zeros if no account yet).
    pub async fn account(&self, owner_id: &str) -> Result<CreditAccount, AiCreditsError> {
        let owner_id = validate_strict_id("owner_id", owner_id, MAX_OWNER_ID_LEN)?;
        let row = db::query!(
            "SELECT balance, reserved FROM ai_credit_accounts WHERE owner_id = {owner_id} LIMIT 1"
        )
        .select_one()
        .await?;

        match row {
            Some(row) => {
                let balance: i64 = row.try_get("balance")?;
                let reserved: i64 = row.try_get("reserved")?;
                CreditAccount::try_new(owner_id, balance, reserved)
                    .map_err(AiCreditsError::CorruptedState)
            }
            None => Ok(CreditAccount {
                owner_id,
                balance: 0,
                reserved: 0,
                available: 0,
            }),
        }
    }

    /// Idempotently grants credits to an owner (e.g. from a verified billing webhook).
    ///
    /// Uses `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING` so concurrent retries cleanly
    /// arbitrate ownership and verify full payload parity (`owner_id`, `amount`, `reason`).
    pub async fn grant(&self, req: GrantCredits) -> Result<CreditAccount, AiCreditsError> {
        self.ensure_valid_config()?;
        let owner_id = validate_strict_id("owner_id", &req.owner_id, MAX_OWNER_ID_LEN)?;
        let idempotency_key =
            validate_strict_id("idempotency_key", &req.idempotency_key, MAX_KEY_LEN)?;
        let reason = validate_strict_id("reason", &req.reason, MAX_REASON_LEN)?;
        if req.amount <= 0 || req.amount > self.config.max_single_grant {
            return Err(AiCreditsError::InvalidInput(format!(
                "grant amount must be 1..={}",
                self.config.max_single_grant
            )));
        }

        let amount = req.amount;
        let max_before_add = MAX_ACCOUNT_BALANCE - amount;
        let now = laravel::now().timestamp();
        let owner_for_tx = owner_id.clone();

        let tx_outcome: Result<Result<CreditAccount, AiCreditsError>, laravel::Error> =
            db::transaction(async move |tx| {
                let inserted = db::query!(
                    tx,
                    "INSERT INTO ai_credit_grants (owner_id, idempotency_key, amount, requested_amount, allow_partial, reason, created_at)
                     VALUES ({owner_for_tx}, {idempotency_key}, {amount}, {amount}, NULL, {reason}, {now})
                     ON CONFLICT (idempotency_key) DO NOTHING"
                )
                .insert()
                .await?;

                if inserted.rows_affected() == 0 {
                    let existing = db::query!(
                        tx,
                        "SELECT owner_id, COALESCE(requested_amount, amount) AS requested_amount, allow_partial, reason
                         FROM ai_credit_grants
                         WHERE idempotency_key = {idempotency_key} LIMIT 1"
                    )
                    .select_one()
                    .await?;

                    let Some(row) = existing else {
                        return Err(laravel::Error::msg("conflicting grant row missing"));
                    };
                    let prev_owner: String = row.try_get("owner_id")?;
                    let prev_amount: i64 = row.try_get("requested_amount")?;
                    let prev_allow_partial: Option<bool> = row.try_get("allow_partial")?;
                    let prev_reason: String = row.try_get("reason")?;
                    if prev_owner != owner_for_tx
                        || prev_amount != amount
                        || prev_allow_partial.is_some()
                        || prev_reason != reason
                    {
                        return Ok(Err(AiCreditsError::IdempotencyConflict));
                    }
                } else {
                    // Ensure account row exists, then apply bounded increment.
                    db::query!(
                        tx,
                        "INSERT INTO ai_credit_accounts (owner_id, balance, reserved, created_at, updated_at)
                         VALUES ({owner_for_tx}, 0, 0, {now}, {now})
                         ON CONFLICT (owner_id) DO NOTHING"
                    )
                    .insert()
                    .await?;

                    let updated = db::query!(
                        tx,
                        "UPDATE ai_credit_accounts
                         SET balance = balance + {amount}, updated_at = {now}
                         WHERE owner_id = {owner_for_tx} AND balance <= {max_before_add}"
                    )
                    .update()
                    .await?;

                    if updated != 1 {
                        // Roll back the grant record by returning an outer Err.
                        return Err(laravel::Error::msg("BALANCE_CAPACITY_EXCEEDED"));
                    }
                }

                let acct_row = db::query!(
                    tx,
                    "SELECT balance, reserved FROM ai_credit_accounts WHERE owner_id = {owner_for_tx} LIMIT 1"
                )
                .select_one()
                .await?
                .ok_or_else(|| laravel::Error::msg("account missing after grant"))?;

                let balance: i64 = acct_row.try_get("balance")?;
                let reserved: i64 = acct_row.try_get("reserved")?;
                match CreditAccount::try_new(owner_for_tx, balance, reserved) {
                    Ok(acct) => Ok(Ok(acct)),
                    // Return an outer Err so the transaction rolls back all mutations on corrupted state.
                    Err(msg) => Err(laravel::Error::msg(format!("{CORRUPTED_TX_PREFIX}{msg}"))),
                }
            })
            .await;

        match tx_outcome {
            Ok(inner) => inner,
            Err(err) if err.to_string().contains("BALANCE_CAPACITY_EXCEEDED") => {
                Err(AiCreditsError::BalanceCapacityExceeded)
            }
            Err(err) => {
                if let Some(corrupted) = extract_corrupted_tx_error(&err) {
                    Err(corrupted)
                } else {
                    Err(err.into())
                }
            }
        }
    }

    /// Idempotently revokes/claws back available credits (e.g. on refund or chargeback).
    ///
    /// Deducts up to available (`balance - reserved`) or fails with `InsufficientCredits` if
    /// `allow_partial` is `false`.
    pub async fn revoke(
        &self,
        req: GrantCredits,
        allow_partial: bool,
    ) -> Result<CreditAccount, AiCreditsError> {
        self.ensure_valid_config()?;
        let owner_id = validate_strict_id("owner_id", &req.owner_id, MAX_OWNER_ID_LEN)?;
        let idempotency_key =
            validate_strict_id("idempotency_key", &req.idempotency_key, MAX_KEY_LEN)?;
        let reason = validate_strict_id("reason", &req.reason, MAX_REASON_LEN)?;
        if req.amount <= 0 || req.amount > self.config.max_single_grant {
            return Err(AiCreditsError::InvalidInput(format!(
                "revoke amount must be 1..={}",
                self.config.max_single_grant
            )));
        }

        let neg_amount = -req.amount;
        let requested = req.amount;
        let now = laravel::now().timestamp();
        let owner_for_tx = owner_id.clone();

        let tx_outcome: Result<Result<CreditAccount, AiCreditsError>, laravel::Error> =
            db::transaction(async move |tx| {
                // Record the immutable request parameters first to arbitrate concurrent replays,
                // then update `amount` to the exact `-applied` ledger delta once computed.
                let inserted = db::query!(
                    tx,
                    "INSERT INTO ai_credit_grants (owner_id, idempotency_key, amount, requested_amount, allow_partial, reason, created_at)
                     VALUES ({owner_for_tx}, {idempotency_key}, 0, {neg_amount}, {allow_partial}, {reason}, {now})
                     ON CONFLICT (idempotency_key) DO NOTHING"
                )
                .insert()
                .await?;

                if inserted.rows_affected() == 0 {
                    let existing = db::query!(
                        tx,
                        "SELECT owner_id, COALESCE(requested_amount, amount) AS requested_amount, allow_partial, reason
                         FROM ai_credit_grants
                         WHERE idempotency_key = {idempotency_key} LIMIT 1"
                    )
                    .select_one()
                    .await?;
                    let Some(row) = existing else {
                        return Err(laravel::Error::msg("conflicting revoke row missing"));
                    };
                    let prev_owner: String = row.try_get("owner_id")?;
                    let prev_requested: i64 = row.try_get("requested_amount")?;
                    let prev_allow_partial: Option<bool> = row.try_get("allow_partial")?;
                    let prev_reason: String = row.try_get("reason")?;
                    if prev_owner != owner_for_tx
                        || prev_requested != neg_amount
                        || prev_allow_partial != Some(allow_partial)
                        || prev_reason != reason
                    {
                        return Ok(Err(AiCreditsError::IdempotencyConflict));
                    }
                } else if allow_partial {
                    // Acquire row-level write lock on the account before computing exact partial delta.
                    let locked = db::query!(
                        tx,
                        "UPDATE ai_credit_accounts
                         SET updated_at = {now}
                         WHERE owner_id = {owner_for_tx}"
                    )
                    .update()
                    .await?;

                    let applied = if locked == 1 {
                        let row = db::query!(
                            tx,
                            "SELECT balance, reserved FROM ai_credit_accounts WHERE owner_id = {owner_for_tx} LIMIT 1"
                        )
                        .select_one()
                        .await?
                        .ok_or_else(|| laravel::Error::msg("locked account missing during partial revoke"))?;
                        let balance: i64 = row.try_get("balance")?;
                        let reserved: i64 = row.try_get("reserved")?;
                        let acct = CreditAccount::try_new(owner_for_tx.clone(), balance, reserved)
                            .map_err(|msg| {
                                laravel::Error::msg(format!("{CORRUPTED_TX_PREFIX}{msg}"))
                            })?;
                        let applied = requested.min(acct.available);
                        if applied > 0 {
                            let updated = db::query!(
                                tx,
                                "UPDATE ai_credit_accounts
                                 SET balance = balance - {applied}, updated_at = {now}
                                 WHERE owner_id = {owner_for_tx} AND (balance - reserved) >= {applied}"
                            )
                            .update()
                            .await?;
                            if updated != 1 {
                                return Err(laravel::Error::msg(format!(
                                    "{CORRUPTED_TX_PREFIX}account state changed under partial revoke lock"
                                )));
                            }
                        }
                        applied
                    } else {
                        0
                    };

                    let applied_delta = -applied;
                    db::query!(
                        tx,
                        "UPDATE ai_credit_grants
                         SET amount = {applied_delta}
                         WHERE idempotency_key = {idempotency_key}"
                    )
                    .update()
                    .await?;
                } else {
                    let updated = db::query!(
                        tx,
                        "UPDATE ai_credit_accounts
                         SET balance = balance - {requested}, updated_at = {now}
                         WHERE owner_id = {owner_for_tx} AND (balance - reserved) >= {requested}"
                    )
                    .update()
                    .await?;
                    if updated != 1 {
                        return Err(laravel::Error::msg("REVOKE_INSUFFICIENT"));
                    }

                    db::query!(
                        tx,
                        "UPDATE ai_credit_grants
                         SET amount = {neg_amount}
                         WHERE idempotency_key = {idempotency_key}"
                    )
                    .update()
                    .await?;
                }

                let acct_row = db::query!(
                    tx,
                    "SELECT balance, reserved FROM ai_credit_accounts WHERE owner_id = {owner_for_tx} LIMIT 1"
                )
                .select_one()
                .await?;

                match acct_row {
                    Some(row) => {
                        let balance: i64 = row.try_get("balance")?;
                        let reserved: i64 = row.try_get("reserved")?;
                        match CreditAccount::try_new(owner_for_tx, balance, reserved) {
                            Ok(acct) => Ok(Ok(acct)),
                            // Return an outer Err so the transaction rolls back all mutations on corrupted state.
                            Err(msg) => {
                                Err(laravel::Error::msg(format!("{CORRUPTED_TX_PREFIX}{msg}")))
                            }
                        }
                    }
                    None => Ok(Ok(CreditAccount {
                        owner_id: owner_for_tx,
                        balance: 0,
                        reserved: 0,
                        available: 0,
                    })),
                }
            })
            .await;

        match tx_outcome {
            Ok(inner) => inner,
            Err(err) if err.to_string().contains("REVOKE_INSUFFICIENT") => {
                Err(AiCreditsError::InsufficientCredits)
            }
            Err(err) => {
                if let Some(corrupted) = extract_corrupted_tx_error(&err) {
                    Err(corrupted)
                } else {
                    Err(err.into())
                }
            }
        }
    }

    /// Atomically reserves credits before launching an expensive AI job.
    ///
    /// - Returns `ReserveOutcome::Created` for a brand-new hold (caller should launch the job).
    /// - Returns `ReserveOutcome::Existing` if an active `Reserved` hold already exists for
    ///   `(owner_id, idempotency_key)` with identical parameters (caller must NOT launch a second job).
    /// - Returns `Err(AiCreditsError::InvalidReservationState)` if the key already reached a
    ///   terminal state (`Committed`, `Released`, `Expired`), preventing free replay executions.
    pub async fn reserve(&self, req: ReserveCredits) -> Result<ReserveOutcome, AiCreditsError> {
        self.ensure_valid_config()?;
        let owner_id = validate_strict_id("owner_id", &req.owner_id, MAX_OWNER_ID_LEN)?;
        let idempotency_key =
            validate_strict_id("idempotency_key", &req.idempotency_key, MAX_KEY_LEN)?;
        let meter_event_name =
            validate_strict_id("meter_event_name", &req.meter_event_name, MAX_EVENT_NAME_LEN)?;
        let metadata_json = serialize_canonical_metadata(&req.metadata)?;
        if req.amount <= 0 || req.amount > self.config.max_single_reservation {
            return Err(AiCreditsError::InvalidInput(format!(
                "reservation amount must be 1..={}",
                self.config.max_single_reservation
            )));
        }

        let explicit_ttl = req.ttl_secs;
        let ttl_secs = explicit_ttl.unwrap_or(self.config.default_reservation_ttl_secs);
        if !(MIN_RESERVATION_TTL_SECS..=MAX_RESERVATION_TTL_SECS).contains(&ttl_secs) {
            return Err(AiCreditsError::InvalidInput(format!(
                "ttl_secs must be {MIN_RESERVATION_TTL_SECS}..={MAX_RESERVATION_TTL_SECS}"
            )));
        }

        let amount = req.amount;
        let public_id = format!("res_{}", laravel::str::random(24));

        let tx_outcome: Result<Result<ReserveOutcome, AiCreditsError>, laravel::Error> =
            db::transaction(async move |tx| {
                let now = laravel::now().timestamp();
                let initial_expires_at = now
                    .as_second()
                    .checked_add(ttl_secs)
                    .ok_or_else(|| laravel::Error::msg("RESERVE_EXPIRY_OVERFLOW"))?;

                // Claim (owner_id, idempotency_key) atomically first so concurrent replays do not
                // misreport InsufficientCredits or 500 unique-constraint errors.
                let inserted = db::query!(
                    tx,
                    "INSERT INTO ai_credit_reservations
                        (public_id, owner_id, idempotency_key, amount, reserved_amount, ttl_secs,
                         status, meter_event_name, metadata_json, expires_at, finalized_at,
                         created_at, updated_at)
                     VALUES
                        ({public_id}, {owner_id}, {idempotency_key}, {amount}, {amount}, {ttl_secs},
                         'reserved', {meter_event_name}, {metadata_json}, {initial_expires_at}, NULL,
                         {now}, {now})
                     ON CONFLICT (owner_id, idempotency_key) DO NOTHING"
                )
                .insert()
                .await?;

                if inserted.rows_affected() == 0 {
                    let row = db::query!(
                        tx,
                        "SELECT id, public_id, owner_id, idempotency_key, amount,
                                COALESCE(reserved_amount, amount) AS reserved_amount,
                                ttl_secs, status, meter_event_name, metadata_json,
                                expires_at, finalized_at
                         FROM ai_credit_reservations
                         WHERE owner_id = {owner_id} AND idempotency_key = {idempotency_key}
                         LIMIT 1"
                    )
                    .select_one()
                    .await?
                    .ok_or_else(|| laravel::Error::msg("conflicting reservation missing"))?;

                    let existing_reserved_amount: i64 = row.try_get("reserved_amount")?;
                    let existing_ttl_secs: Option<i64> = row.try_get("ttl_secs")?;
                    let (existing_res, existing_meta_json) = match parse_reservation_row(&row) {
                        Ok(v) => v,
                        Err(e) => return Ok(Err(e)),
                    };

                    let amount_conflicts = if existing_res.status == ReservationStatus::Committed {
                        // Partial settlement updates `amount` to the charged amount while preserving
                        // the original hold in `reserved_amount`.
                        amount != existing_reserved_amount && amount != existing_res.amount
                    } else {
                        existing_reserved_amount != amount
                    };

                    let ttl_conflicts = match existing_ttl_secs {
                        Some(stored_ttl) if existing_res.status == ReservationStatus::Reserved => {
                            stored_ttl != ttl_secs
                        }
                        Some(stored_ttl) => {
                            explicit_ttl.is_some_and(|requested_ttl| requested_ttl != stored_ttl)
                        }
                        None => false,
                    };

                    if amount_conflicts
                        || ttl_conflicts
                        || existing_res.meter_event_name != meter_event_name
                        || existing_meta_json != metadata_json
                    {
                        return Ok(Err(AiCreditsError::IdempotencyConflict));
                    }

                    if existing_res.status != ReservationStatus::Reserved {
                        return Ok(Err(AiCreditsError::InvalidReservationState(
                            existing_res.status.as_str().to_owned(),
                        )));
                    }

                    return Ok(Ok(ReserveOutcome::Existing(existing_res)));
                }

                // We won the key; now atomically hold credits or abort the transaction (rolling back the insert).
                let updated = db::query!(
                    tx,
                    "UPDATE ai_credit_accounts
                     SET reserved = reserved + {amount}, updated_at = {now}
                     WHERE owner_id = {owner_id} AND (balance - reserved) >= {amount}"
                )
                .update()
                .await?;

                if updated != 1 {
                    return Err(laravel::Error::msg("RESERVE_INSUFFICIENT"));
                }

                // Refresh expiration AFTER acquiring the account hold so pool/lock wait times do
                // not eat into the reservation's active TTL.
                let post_lock_now = laravel::now().timestamp();
                let fresh_expires_at = post_lock_now
                    .as_second()
                    .checked_add(ttl_secs)
                    .ok_or_else(|| laravel::Error::msg("RESERVE_EXPIRY_OVERFLOW"))?;
                if fresh_expires_at > initial_expires_at {
                    db::query!(
                        tx,
                        "UPDATE ai_credit_reservations
                         SET expires_at = {fresh_expires_at}, updated_at = {post_lock_now}
                         WHERE public_id = {public_id}"
                    )
                    .update()
                    .await?;
                }

                let row = db::query!(
                    tx,
                    "SELECT id, public_id, owner_id, idempotency_key, amount, status, meter_event_name,
                            metadata_json, expires_at, finalized_at
                     FROM ai_credit_reservations
                     WHERE public_id = {public_id}
                     LIMIT 1"
                )
                .select_one()
                .await?
                .ok_or_else(|| laravel::Error::msg("inserted reservation missing"))?;

                match parse_reservation_row(&row) {
                    Ok((res, _)) => Ok(Ok(ReserveOutcome::Created(res))),
                    Err(e) => Err(laravel::Error::msg(format!("{CORRUPTED_TX_PREFIX}{e}"))),
                }
            })
            .await;

        match tx_outcome {
            Ok(inner) => inner,
            Err(err) if err.to_string().contains("RESERVE_INSUFFICIENT") => {
                Err(AiCreditsError::InsufficientCredits)
            }
            Err(err) if err.to_string().contains("RESERVE_EXPIRY_OVERFLOW") => {
                Err(AiCreditsError::InvalidInput("expiry timestamp overflow".into()))
            }
            Err(err) => {
                if let Some(corrupted) = extract_corrupted_tx_error(&err) {
                    Err(corrupted)
                } else {
                    Err(err.into())
                }
            }
        }
    }

    /// Heartbeat that extends an active reservation's TTL for long-running AI jobs.
    pub async fn extend_reservation(
        &self,
        owner_id: &str,
        public_id: &str,
        extra_ttl_secs: i64,
    ) -> Result<CreditReservation, AiCreditsError> {
        let owner_id = validate_strict_id("owner_id", owner_id, MAX_OWNER_ID_LEN)?;
        let public_id = validate_strict_id("public_id", public_id, 64)?;
        if !(MIN_RESERVATION_TTL_SECS..=MAX_RESERVATION_TTL_SECS).contains(&extra_ttl_secs) {
            return Err(AiCreditsError::InvalidInput(format!(
                "extra_ttl_secs must be {MIN_RESERVATION_TTL_SECS}..={MAX_RESERVATION_TTL_SECS}"
            )));
        }

        let tx_outcome: Result<Result<CreditReservation, AiCreditsError>, laravel::Error> =
            db::transaction(async move |tx| {
                let now = laravel::now().timestamp();
                let new_expires_at = now
                    .as_second()
                    .checked_add(extra_ttl_secs)
                    .ok_or_else(|| laravel::Error::msg("EXTEND_EXPIRY_OVERFLOW"))?;

                let updated = db::query!(
                    tx,
                    "UPDATE ai_credit_reservations
                     SET expires_at = CASE WHEN {new_expires_at} > expires_at THEN {new_expires_at} ELSE expires_at END,
                         updated_at = {now}
                     WHERE public_id = {public_id} AND owner_id = {owner_id} AND status = 'reserved'"
                )
                .update()
                .await?;

                let Some(row) = db::query!(
                    tx,
                    "SELECT id, public_id, owner_id, idempotency_key, amount, status, meter_event_name,
                            metadata_json, expires_at, finalized_at
                     FROM ai_credit_reservations
                     WHERE public_id = {public_id} AND owner_id = {owner_id}
                     LIMIT 1"
                )
                .select_one()
                .await?
                else {
                    return Ok(Err(AiCreditsError::NotFound));
                };

                let (res, _) = match parse_reservation_row(&row) {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };
                if updated != 1 {
                    return Ok(Err(AiCreditsError::InvalidReservationState(
                        res.status.as_str().to_owned(),
                    )));
                }

                Ok(Ok(res))
            })
            .await;

        match tx_outcome {
            Ok(inner) => inner,
            Err(err) if err.to_string().contains("EXTEND_EXPIRY_OVERFLOW") => {
                Err(AiCreditsError::InvalidInput("expiry timestamp overflow".into()))
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Atomically commits a reservation: deducts `balance` & `reserved`, and enqueues a durable
    /// `ai_credit_outbox` event in the same DB transaction.
    ///
    /// Supports optional partial settlement (`actual_amount <= reserved`), returning any unused
    /// remainder back to `available`. Idempotent on already-committed reservations.
    pub async fn commit(
        &self,
        owner_id: &str,
        public_id: &str,
    ) -> Result<CreditReservation, AiCreditsError> {
        self.commit_amount(owner_id, public_id, None).await
    }

    /// Commits a reservation for either the full reserved amount (`None`) or a smaller `actual_amount`
    /// (`1..=reserved`), releasing any unspent difference back to the account immediately.
    pub async fn commit_amount(
        &self,
        owner_id: &str,
        public_id: &str,
        actual_amount: Option<i64>,
    ) -> Result<CreditReservation, AiCreditsError> {
        let owner_id = validate_strict_id("owner_id", owner_id, MAX_OWNER_ID_LEN)?;
        let public_id = validate_strict_id("public_id", public_id, 64)?;
        if let Some(amt) = actual_amount
            && amt <= 0
        {
            return Err(AiCreditsError::InvalidInput(
                "actual_amount must be positive (use release() to cancel without charging)".into(),
            ));
        }

        let now = laravel::now().timestamp();
        let now_secs = now.as_second();

        let tx_outcome: Result<Result<CreditReservation, AiCreditsError>, laravel::Error> =
            db::transaction(async move |tx| {
                let Some(row) = db::query!(
                    tx,
                    "SELECT id, public_id, owner_id, idempotency_key, amount, status, meter_event_name,
                            metadata_json, expires_at, finalized_at
                     FROM ai_credit_reservations
                     WHERE public_id = {public_id} AND owner_id = {owner_id}
                     LIMIT 1"
                )
                .select_one()
                .await?
                else {
                    return Ok(Err(AiCreditsError::NotFound));
                };

                let (mut reservation, raw_metadata_json) = match parse_reservation_row(&row) {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };

                match reservation.status {
                    ReservationStatus::Committed => {
                        if let Some(req_amt) = actual_amount
                            && req_amt != reservation.amount
                        {
                            return Ok(Err(AiCreditsError::IdempotencyConflict));
                        }
                        return Ok(Ok(reservation));
                    }
                    ReservationStatus::Released | ReservationStatus::Expired => {
                        return Ok(Err(AiCreditsError::InvalidReservationState(
                            reservation.status.as_str().to_owned(),
                        )));
                    }
                    ReservationStatus::Reserved => {}
                }

                let reserved_amount = reservation.amount;
                let charge_amount = actual_amount.unwrap_or(reserved_amount);
                if charge_amount > reserved_amount {
                    return Ok(Err(AiCreditsError::InvalidInput(format!(
                        "actual_amount ({charge_amount}) cannot exceed reserved amount ({reserved_amount})"
                    ))));
                }

                let res_id = reservation.id;
                let transitioned = db::query!(
                    tx,
                    "UPDATE ai_credit_reservations
                     SET status = 'committed', amount = {charge_amount}, finalized_at = {now_secs}, updated_at = {now}
                     WHERE id = {res_id} AND owner_id = {owner_id} AND status = 'reserved'"
                )
                .update()
                .await?;

                if transitioned != 1 {
                    // Re-read after concurrent transition to return idempotent Ok if committed.
                    let reread = db::query!(
                        tx,
                        "SELECT id, public_id, owner_id, idempotency_key, amount, status, meter_event_name,
                                metadata_json, expires_at, finalized_at
                         FROM ai_credit_reservations
                         WHERE id = {res_id} AND owner_id = {owner_id}
                         LIMIT 1"
                    )
                    .select_one()
                    .await?;
                    if let Some(row) = reread {
                        let (latest, _) = match parse_reservation_row(&row) {
                            Ok(v) => v,
                            Err(e) => return Ok(Err(e)),
                        };
                        if latest.status == ReservationStatus::Committed {
                            if let Some(req_amt) = actual_amount
                                && req_amt != latest.amount
                            {
                                return Ok(Err(AiCreditsError::IdempotencyConflict));
                            }
                            return Ok(Ok(latest));
                        }
                        return Ok(Err(AiCreditsError::InvalidReservationState(
                            latest.status.as_str().to_owned(),
                        )));
                    }
                    return Ok(Err(AiCreditsError::NotFound));
                }

                let acct_updated = db::query!(
                    tx,
                    "UPDATE ai_credit_accounts
                     SET balance = balance - {charge_amount}, reserved = reserved - {reserved_amount}, updated_at = {now}
                     WHERE owner_id = {owner_id} AND balance >= {charge_amount} AND reserved >= {reserved_amount}"
                )
                .update()
                .await?;

                if acct_updated != 1 {
                    tracing::error!(
                        owner_id = %owner_id,
                        reservation_id = res_id,
                        "ai_credit_accounts invariant violation during commit"
                    );
                    return Err(laravel::Error::msg(
                        "ai_credit_accounts invariant violation during commit",
                    ));
                }

                let event_name = reservation.meter_event_name.clone();
                let event_key = reservation.public_id.clone();

                db::query!(
                    tx,
                    "INSERT INTO ai_credit_outbox
                        (reservation_id, event_key, owner_id, event_name, amount, metadata_json,
                         committed_at, status, attempts, claim_token, last_error, next_attempt_at,
                         sent_at, created_at, updated_at)
                     VALUES
                        ({res_id}, {event_key}, {owner_id}, {event_name}, {charge_amount}, {raw_metadata_json},
                         {now_secs}, 'pending', 0, NULL, NULL, {now_secs}, NULL, {now}, {now})"
                )
                .insert()
                .await?;

                reservation.amount = charge_amount;
                reservation.status = ReservationStatus::Committed;
                reservation.finalized_at = Some(now_secs);
                Ok(Ok(reservation))
            })
            .await;

        tx_outcome?
    }

    /// Releases a held reservation back to the user's available balance (e.g. when an AI job fails).
    ///
    /// Idempotent when called again on an already-released or expired reservation.
    pub async fn release(
        &self,
        owner_id: &str,
        public_id: &str,
    ) -> Result<CreditReservation, AiCreditsError> {
        let owner_id = validate_strict_id("owner_id", owner_id, MAX_OWNER_ID_LEN)?;
        let public_id = validate_strict_id("public_id", public_id, 64)?;
        let now = laravel::now().timestamp();
        let now_secs = now.as_second();

        let tx_outcome: Result<Result<CreditReservation, AiCreditsError>, laravel::Error> =
            db::transaction(async move |tx| {
                let Some(row) = db::query!(
                    tx,
                    "SELECT id, public_id, owner_id, idempotency_key, amount, status, meter_event_name,
                            metadata_json, expires_at, finalized_at
                     FROM ai_credit_reservations
                     WHERE public_id = {public_id} AND owner_id = {owner_id}
                     LIMIT 1"
                )
                .select_one()
                .await?
                else {
                    return Ok(Err(AiCreditsError::NotFound));
                };

                let (mut reservation, _) = match parse_reservation_row(&row) {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };
                match reservation.status {
                    ReservationStatus::Released | ReservationStatus::Expired => {
                        return Ok(Ok(reservation));
                    }
                    ReservationStatus::Committed => {
                        return Ok(Err(AiCreditsError::InvalidReservationState(
                            "committed".into(),
                        )));
                    }
                    ReservationStatus::Reserved => {}
                }

                let res_id = reservation.id;
                let amount = reservation.amount;
                let transitioned = db::query!(
                    tx,
                    "UPDATE ai_credit_reservations
                     SET status = 'released', finalized_at = {now_secs}, updated_at = {now}
                     WHERE id = {res_id} AND owner_id = {owner_id} AND status = 'reserved'"
                )
                .update()
                .await?;

                if transitioned != 1 {
                    let reread = db::query!(
                        tx,
                        "SELECT id, public_id, owner_id, idempotency_key, amount, status, meter_event_name,
                                metadata_json, expires_at, finalized_at
                         FROM ai_credit_reservations
                         WHERE id = {res_id} AND owner_id = {owner_id}
                         LIMIT 1"
                    )
                    .select_one()
                    .await?;
                    if let Some(row) = reread {
                        let (latest, _) = match parse_reservation_row(&row) {
                            Ok(v) => v,
                            Err(e) => return Ok(Err(e)),
                        };
                        if matches!(
                            latest.status,
                            ReservationStatus::Released | ReservationStatus::Expired
                        ) {
                            return Ok(Ok(latest));
                        }
                        return Ok(Err(AiCreditsError::InvalidReservationState(
                            latest.status.as_str().to_owned(),
                        )));
                    }
                    return Ok(Err(AiCreditsError::NotFound));
                }

                let acct_updated = db::query!(
                    tx,
                    "UPDATE ai_credit_accounts
                     SET reserved = reserved - {amount}, updated_at = {now}
                     WHERE owner_id = {owner_id} AND reserved >= {amount}"
                )
                .update()
                .await?;

                if acct_updated != 1 {
                    tracing::error!(
                        owner_id = %owner_id,
                        reservation_id = res_id,
                        "ai_credit_accounts invariant violation during release"
                    );
                    return Err(laravel::Error::msg(
                        "ai_credit_accounts invariant violation during release",
                    ));
                }

                reservation.status = ReservationStatus::Released;
                reservation.finalized_at = Some(now_secs);
                Ok(Ok(reservation))
            })
            .await;

        tx_outcome?
    }

    /// Expires stale in-flight reservations whose TTL has elapsed, returning their credits.
    ///
    /// Logs and skips any corrupted row rather than wedging subsequent reservations.
    pub async fn release_expired_reservations(&self, limit: i64) -> Result<u64, AiCreditsError> {
        if limit <= 0 {
            return Ok(0);
        }
        let limit = limit.min(500);
        let now = laravel::now().timestamp();
        let now_secs = now.as_second();

        let rows = db::query!(
            "SELECT id, owner_id, amount
             FROM ai_credit_reservations
             WHERE status = 'reserved'
               AND expires_at <= {now_secs}
               AND sweep_retry_at <= {now_secs}
             ORDER BY expires_at ASC, id ASC
             LIMIT {limit}"
        )
        .select()
        .await?;

        let quarantine_until = now_secs.saturating_add(SWEEP_QUARANTINE_SECS);
        let mut released_count = 0u64;
        for row in rows {
            let res_id: i64 = row.try_get("id")?;
            let (owner_id, amount) = match (row.try_get::<String>("owner_id"), row.try_get::<i64>("amount")) {
                (Ok(owner_id), Ok(amount)) => (owner_id, amount),
                (owner_res, amount_res) => {
                    tracing::error!(
                        reservation_id = res_id,
                        owner_err = ?owner_res.err(),
                        amount_err = ?amount_res.err(),
                        quarantine_until,
                        "Deferring reservation with undecodable row fields during expiry sweep"
                    );
                    db::query!(
                        "UPDATE ai_credit_reservations
                         SET sweep_retry_at = {quarantine_until}, updated_at = {now}
                         WHERE id = {res_id} AND status = 'reserved'"
                    )
                    .update()
                    .await?;
                    continue;
                }
            };
            let owner_log = owner_id.clone();

            let result: Result<bool, laravel::Error> = db::transaction(async move |tx| {
                let transitioned = db::query!(
                    tx,
                    "UPDATE ai_credit_reservations
                     SET status = 'expired', finalized_at = {now_secs}, updated_at = {now}
                     WHERE id = {res_id} AND status = 'reserved' AND expires_at <= {now_secs}"
                )
                .update()
                .await?;

                if transitioned != 1 {
                    return Ok(false);
                }

                let acct_updated = db::query!(
                    tx,
                    "UPDATE ai_credit_accounts
                     SET reserved = reserved - {amount}, updated_at = {now}
                     WHERE owner_id = {owner_id} AND reserved >= {amount}"
                )
                .update()
                .await?;

                if acct_updated != 1 {
                    return Err(laravel::Error::msg(SWEEP_INVARIANT_ERR));
                }

                Ok(true)
            })
            .await;

            match result {
                Ok(true) => released_count += 1,
                Ok(false) => {}
                Err(err) if err.to_string().contains(SWEEP_INVARIANT_ERR) => {
                    tracing::error!(
                        reservation_id = res_id,
                        owner_id = %owner_log,
                        quarantine_until,
                        "Deferring corrupted reservation after account invariant violation during expiry sweep"
                    );
                    db::query!(
                        "UPDATE ai_credit_reservations
                         SET sweep_retry_at = {quarantine_until}, updated_at = {now}
                         WHERE id = {res_id} AND status = 'reserved'"
                    )
                    .update()
                    .await?;
                }
                Err(err) => {
                    return Err(err.into());
                }
            }
        }

        Ok(released_count)
    }

    /// Delivers pending outbox meter events via caller-supplied async sink with **at-least-once**
    /// semantics, per-row fresh leases, fenced claim tokens, and bounded sink timeouts.
    ///
    /// Receivers MUST deduplicate on `OutboxEvent::event_key` (the reservation `public_id`).
    pub async fn flush_outbox<F, Fut>(
        &self,
        batch_size: i64,
        mut deliver: F,
    ) -> Result<FlushOutboxReport, AiCreditsError>
    where
        F: FnMut(OutboxEvent) -> Fut,
        Fut: Future<Output = Result<(), String>>,
    {
        self.ensure_valid_config()?;
        if batch_size <= 0 {
            return Ok(FlushOutboxReport::default());
        }
        let batch_size = batch_size.min(200);
        let max_attempts = self.config.max_outbox_attempts;
        let lease_secs = self.config.outbox_lease_secs;
        let sink_timeout = Duration::from_secs(self.config.outbox_sink_timeout_secs);
        let scan_now = laravel::now().timestamp();
        let scan_now_secs = scan_now.as_second();

        // Dead-letter any pending rows whose final attempt lease expired (e.g. worker crash/cancel)
        // or whose attempts already meet a lowered `max_outbox_attempts`, preventing scan starvation.
        let abandoned_failed = db::query!(
            "UPDATE ai_credit_outbox
             SET status = 'failed',
                 claim_token = NULL,
                 last_error = CASE
                     WHEN claim_token IS NOT NULL THEN 'attempts exhausted (worker lost lease mid-delivery)'
                     ELSE COALESCE(last_error, 'attempts exhausted')
                 END,
                 updated_at = {scan_now}
             WHERE status = 'pending'
               AND attempts >= {max_attempts}
               AND next_attempt_at <= {scan_now_secs}"
        )
        .update()
        .await?;
        if abandoned_failed > 0 {
            tracing::error!(
                count = abandoned_failed,
                "Dead-lettered exhausted AI credits outbox rows after expired lease"
            );
        }

        let rows = db::query!(
            "SELECT id
             FROM ai_credit_outbox
             WHERE status = 'pending'
               AND attempts < {max_attempts}
               AND next_attempt_at <= {scan_now_secs}
             ORDER BY next_attempt_at ASC, id ASC
             LIMIT {batch_size}"
        )
        .select()
        .await?;

        let mut report = FlushOutboxReport {
            dead_lettered: usize::try_from(abandoned_failed).unwrap_or(usize::MAX),
            ..FlushOutboxReport::default()
        };

        for row in rows {
            let id: i64 = row.try_get("id")?;

            // Compute a fresh lease and fencing token right before claiming THIS row,
            // and increment `attempts` in the claim so crashes still advance toward dead-lettering.
            let claim_now = laravel::now().timestamp();
            let claim_now_secs = claim_now.as_second();
            let lease_until = claim_now_secs.saturating_add(lease_secs);
            let claim_token = laravel::str::random(24);

            let claimed = db::query!(
                "UPDATE ai_credit_outbox
                 SET next_attempt_at = {lease_until},
                     claim_token = {claim_token},
                     attempts = attempts + 1,
                     updated_at = {claim_now}
                 WHERE id = {id}
                   AND status = 'pending'
                   AND next_attempt_at <= {claim_now_secs}
                   AND attempts < {max_attempts}"
            )
            .update()
            .await?;

            if claimed != 1 {
                continue;
            }
            report.claimed += 1;

            // Read the exact row state belonging to our claim.
            let Some(claimed_row) = db::query!(
                "SELECT id, reservation_id, event_key, owner_id, event_name, amount,
                        metadata_json, committed_at, attempts
                 FROM ai_credit_outbox
                 WHERE id = {id} AND claim_token = {claim_token}
                 LIMIT 1"
            )
            .select_one()
            .await?
            else {
                report.lost_lease += 1;
                continue;
            };

            let reservation_id: i64 = claimed_row.try_get("reservation_id")?;
            let event_key: String = claimed_row.try_get("event_key")?;
            let owner_id: String = claimed_row.try_get("owner_id")?;
            let event_name: String = claimed_row.try_get("event_name")?;
            let amount: i64 = claimed_row.try_get("amount")?;
            let metadata_json: String = claimed_row.try_get("metadata_json")?;
            let committed_at: i64 = claimed_row.try_get("committed_at")?;
            let attempts: i32 = claimed_row.try_get("attempts")?;

            let metadata = match parse_metadata_object(&metadata_json) {
                Ok(m) => m,
                Err(err) => {
                    let fail_now = laravel::now().timestamp();
                    let safe_err = sanitize_sink_error(&err.to_string());
                    tracing::error!(outbox_id = id, error = %safe_err, "Dead-lettering corrupted outbox row");
                    let updated = db::query!(
                        "UPDATE ai_credit_outbox
                         SET status = 'failed', claim_token = NULL, last_error = {safe_err}, updated_at = {fail_now}
                         WHERE id = {id} AND status = 'pending' AND claim_token = {claim_token}"
                    )
                    .update()
                    .await?;
                    if updated == 1 {
                        report.dead_lettered += 1;
                    } else {
                        report.lost_lease += 1;
                    }
                    continue;
                }
            };

            let event = OutboxEvent {
                id,
                reservation_id,
                event_key: event_key.clone(),
                owner_id,
                event_name,
                amount,
                metadata,
                committed_at,
                attempts,
            };

            let delivery_result = match tokio::time::timeout(sink_timeout, deliver(event)).await {
                Ok(res) => res,
                Err(_) => Err(format!(
                    "outbox sink timed out after {}s",
                    self.config.outbox_sink_timeout_secs
                )),
            };

            match delivery_result {
                Ok(()) => {
                    let sent_now = laravel::now().timestamp();
                    let sent_secs = sent_now.as_second();
                    let updated = db::query!(
                        "UPDATE ai_credit_outbox
                         SET status = 'sent', sent_at = {sent_secs}, claim_token = NULL,
                             last_error = NULL, updated_at = {sent_now}
                         WHERE id = {id} AND status = 'pending' AND claim_token = {claim_token}"
                    )
                    .update()
                    .await?;
                    if updated == 1 {
                        report.sent += 1;
                    } else {
                        tracing::warn!(
                            outbox_id = id,
                            event_key = %event_key,
                            "Outbox completion lost lease fence after delivery"
                        );
                        report.lost_lease += 1;
                    }
                }
                Err(err_msg) => {
                    let safe_err = sanitize_sink_error(&err_msg);
                    let fail_now = laravel::now().timestamp();
                    let fail_secs = fail_now.as_second();

                    if attempts >= max_attempts {
                        let updated = db::query!(
                            "UPDATE ai_credit_outbox
                             SET status = 'failed', claim_token = NULL, last_error = {safe_err},
                                 updated_at = {fail_now}
                             WHERE id = {id} AND status = 'pending' AND claim_token = {claim_token}"
                        )
                        .update()
                        .await?;
                        if updated == 1 {
                            tracing::error!(
                                outbox_id = id,
                                event_key = %event_key,
                                attempts,
                                error = %safe_err,
                                "AI credits outbox event dead-lettered after exhausting retries"
                            );
                            report.dead_lettered += 1;
                        } else {
                            report.lost_lease += 1;
                        }
                    } else {
                        let exp = u32::try_from(attempts.saturating_sub(1)).unwrap_or(0).min(12);
                        let delay = self
                            .config
                            .outbox_backoff_base_secs
                            .saturating_mul(1i64 << exp)
                            .min(MAX_BACKOFF_SECS);
                        let retry_at = fail_secs.saturating_add(delay);
                        let updated = db::query!(
                            "UPDATE ai_credit_outbox
                             SET claim_token = NULL, last_error = {safe_err},
                                 next_attempt_at = {retry_at}, updated_at = {fail_now}
                             WHERE id = {id} AND status = 'pending' AND claim_token = {claim_token}"
                        )
                        .update()
                        .await?;
                        if updated == 1 {
                            tracing::warn!(
                                outbox_id = id,
                                event_key = %event_key,
                                attempts,
                                retry_at,
                                "AI credits outbox delivery failed; scheduled retry"
                            );
                            report.failed += 1;
                        } else {
                            report.lost_lease += 1;
                        }
                    }
                }
            }
        }

        Ok(report)
    }

    /// Re-queues a dead-lettered outbox event for redelivery while preserving its `event_key`.
    pub async fn redrive_failed_outbox(&self, outbox_id: i64) -> Result<bool, AiCreditsError> {
        let now = laravel::now().timestamp();
        let now_secs = now.as_second();
        let updated = db::query!(
            "UPDATE ai_credit_outbox
             SET status = 'pending', attempts = 0, claim_token = NULL,
                 next_attempt_at = {now_secs}, updated_at = {now}
             WHERE id = {outbox_id} AND status = 'failed'"
        )
        .update()
        .await?;
        Ok(updated == 1)
    }

    pub async fn pending_outbox_count(&self) -> Result<i64, AiCreditsError> {
        let count = db::query!(
            "SELECT COUNT(*) FROM ai_credit_outbox WHERE status = 'pending'"
        )
        .scalar::<i64>()
        .await?
        .unwrap_or(0);
        Ok(count)
    }

    pub async fn failed_outbox_count(&self) -> Result<i64, AiCreditsError> {
        let count = db::query!(
            "SELECT COUNT(*) FROM ai_credit_outbox WHERE status = 'failed'"
        )
        .scalar::<i64>()
        .await?
        .unwrap_or(0);
        Ok(count)
    }
}
