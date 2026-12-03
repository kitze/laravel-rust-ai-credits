# laravel-rust-ai-credits

Atomic AI credit accounts, double-spend-proof reservations, idempotent grants/clawbacks, and a fenced at-least-once meter outbox for **Laravel for Rust** (`laravel-rust 0.1.6`).

> **Supported databases:** PostgreSQL and SQLite (`ON CONFLICT ... DO NOTHING`).

## Features

- **Idempotent credit grants & clawbacks** (`grant`, `revoke`) — `INSERT ... ON CONFLICT DO NOTHING` arbitration prevents double-crediting on replayed webhooks and detects payload mismatches (`409 IdempotencyConflict`).
- **Double-spend-proof reservations** (`reserve`, `extend_reservation`) — tenant-scoped `(owner_id, idempotency_key)` uniqueness, atomic `UPDATE ... WHERE (balance - reserved) >= amount`, explicit `ReserveOutcome::{Created, Existing}` so callers never launch duplicate jobs on replay, and rejection of replays against terminal (`committed`/`released`/`expired`) holds.
- **Full or partial settlement + durable outbox** (`commit`, `commit_amount`) — atomically deducts balance, releases any unused remainder, and enqueues an `ai_credit_outbox` event with a stable `event_key` (`reservation.public_id`).
- **Fenced at-least-once outbox flusher** (`flush_outbox`, `redrive_failed_outbox`) — per-row fresh claim leases, unique fencing `claim_token` on every completion write, bounded sink timeouts, exponential backoff, and dead-lettering.
  - **Delivery semantics:** Outbox delivery is **at-least-once**; downstream meters (such as Polar event ingestion) MUST deduplicate using `OutboxEvent::event_key`.
  - **Scheduling:** Schedule `release_expired_reservations` and `flush_outbox` in your app's scheduler or background worker (not registered automatically by the provider).
- `#![forbid(unsafe_code)]`.

## Install

```toml
[dependencies]
laravel-rust-ai-credits = { git = "https://github.com/kitze/laravel-rust-ai-credits" }
```

Register `AiCreditsServiceProvider` in `src/app.rs`:

```rust
Application::configure()
    .with_providers(|providers| {
        providers.add(laravel_rust_ai_credits::AiCreditsServiceProvider);
    })
```

## Example Flow

```rust
use laravel_rust_ai_credits::{AiCreditsService, GrantCredits, ReserveCredits, ReserveOutcome};

// 1. Grant credits from a verified billing webhook (idempotent on order ID)
credits.grant(GrantCredits::new(user_id, 100, format!("polar:{order_id}"), "polar_order")).await?;

// 2. Reserve before launching an AI job
let outcome = credits.reserve(ReserveCredits::new(user_id, 10, job_id, "ai_faceswap")).await?;
let reservation = match outcome {
    ReserveOutcome::Created(r) => r,   // launch job once
    ReserveOutcome::Existing(r) => return Ok(r), // already running; do not launch again
};

// 3. Commit on success (full or partial) or release on failure
credits.commit_amount(user_id, &reservation.public_id, Some(8)).await?;
```

## Configuration

| Variable | Default | Notes |
| --- | --- | --- |
| `AI_CREDITS_RESERVATION_TTL_SECS` | `900` | Default hold TTL (`10..=86400`). |
| `AI_CREDITS_MAX_SINGLE_GRANT` | `1000000` | Upper bound for a single grant/revoke. |
| `AI_CREDITS_MAX_SINGLE_RESERVATION` | `100000` | Upper bound for a single reservation. |
| `AI_CREDITS_MAX_OUTBOX_ATTEMPTS` | `8` | Claim attempts before dead-lettering (`1..=100`). |
| `AI_CREDITS_OUTBOX_BACKOFF_SECS` | `15` | Base exponential backoff delay (capped at 3600s). |
| `AI_CREDITS_OUTBOX_LEASE_SECS` | `60` | Per-row worker claim lease (`5..=3600`). |
| `AI_CREDITS_OUTBOX_SINK_TIMEOUT_SECS` | `30` | Sink call timeout (strictly `< lease`). |

## License

MIT — see [LICENSE](LICENSE).
