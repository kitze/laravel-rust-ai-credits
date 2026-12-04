#![forbid(unsafe_code)]
//! Atomic AI credit accounts, double-spend-proof reservations, idempotent grants/clawbacks,
//! and a fenced at-least-once meter outbox for Laravel for Rust.

pub mod config;
pub mod models;
pub mod service;

use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;

pub use crate::config::AiCreditsConfig;
pub use crate::models::{
    CreditAccount, CreditReservation, FlushOutboxReport, OutboxEvent, ReservationStatus,
    ReserveOutcome,
};
pub use crate::service::{AiCreditsError, AiCreditsService, GrantCredits, ReserveCredits};

laravel::db::migrations!(fn migrations = "database/migrations");

pub struct AiCreditsServiceProvider;

impl ServiceProvider for AiCreditsServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.migrations()
            .add(migrations());

        app.singleton(async |app| {
            let config = app.config().section::<AiCreditsConfig>().clone();
            if let Err(err) = config.validate() {
                tracing::error!(error = %err, "Invalid AI_CREDITS_* configuration");
            }
            Ok(AiCreditsService::new(config))
        });
    }
}
