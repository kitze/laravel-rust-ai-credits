use laravel::prelude::*;
use laravel_rust_ai_credits::{
    AiCreditsError, AiCreditsService, AiCreditsServiceProvider, GrantCredits, ReservationStatus,
    ReserveCredits, ReserveOutcome,
};
use serde_json::json;

fn create() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("DB_CONNECTION", "sqlite"),
            ("DATABASE_URL", "sqlite::memory:"),
            ("AI_CREDITS_MAX_OUTBOX_ATTEMPTS", "2"),
            ("AI_CREDITS_OUTBOX_BACKOFF_SECS", "1"),
            ("AI_CREDITS_OUTBOX_LEASE_SECS", "10"),
            ("AI_CREDITS_OUTBOX_SINK_TIMEOUT_SECS", "2"),
        ])
        .with_providers(|providers| {
            providers.add(AiCreditsServiceProvider);
        })
        .refresh_database()
        .create()
}

#[laravel::test(app = create)]
async fn grants_revokes_reserves_commits_and_prevents_replay_exploits(
    app: Application,
) -> laravel::Result<()> {
    let credits = app.resolve::<AiCreditsService>().await;

    // Grant 10 credits idempotently.
    let acct = credits
        .grant(GrantCredits::new("user_1", 10, "order_1", "polar_order"))
        .await
        .expect("grant succeeds");
    assert_eq!(acct.balance, 10);
    assert_eq!(acct.available, 10);

    // Identical replay does NOT double-credit.
    let replayed = credits
        .grant(GrantCredits::new("user_1", 10, "order_1", "polar_order"))
        .await
        .expect("replayed grant idempotent");
    assert_eq!(replayed.balance, 10);

    // Changing only reason triggers 409 IdempotencyConflict.
    let conflict = credits
        .grant(GrantCredits::new("user_1", 10, "order_1", "different_reason"))
        .await
        .unwrap_err();
    assert!(matches!(conflict, AiCreditsError::IdempotencyConflict));

    // Reserve 6 credits for job 1 -> Created.
    let mut r1_req = ReserveCredits::new("user_1", 6, "job_1", "ai_faceswap");
    r1_req.metadata = json!({ "b": 2, "a": 1 });
    let o1 = credits.reserve(r1_req).await.expect("first reserve ok");
    assert!(o1.is_created());
    let r1 = o1.into_reservation();

    // Replay with semantically identical JSON (different key order) -> Existing (do NOT launch job twice).
    let mut r1_replay = ReserveCredits::new("user_1", 6, "job_1", "ai_faceswap");
    r1_replay.metadata = json!({ "a": 1, "b": 2 });
    let o1_again = credits.reserve(r1_replay).await.expect("replay ok");
    assert!(matches!(o1_again, ReserveOutcome::Existing(_)));

    // Replay with changed metadata fails with IdempotencyConflict.
    let mut r1_bad = ReserveCredits::new("user_1", 6, "job_1", "ai_faceswap");
    r1_bad.metadata = json!({ "a": 999 });
    assert!(matches!(
        credits.reserve(r1_bad).await.unwrap_err(),
        AiCreditsError::IdempotencyConflict
    ));

    // Another tenant CAN use the same client job key without collision/oracle!
    credits
        .grant(GrantCredits::new("user_other", 10, "order_other", "polar_order"))
        .await
        .unwrap();
    let other_o = credits
        .reserve(ReserveCredits::new("user_other", 2, "job_1", "ai_faceswap"))
        .await
        .expect("tenant-scoped key works");
    assert!(other_o.is_created());

    // Wrong owner cannot commit or release user_1's reservation.
    assert!(matches!(
        credits.commit("user_other", &r1.public_id).await.unwrap_err(),
        AiCreditsError::NotFound
    ));

    // Extend reservation heartbeat works.
    let extended = credits
        .extend_reservation("user_1", &r1.public_id, 1800)
        .await
        .expect("extend ok");
    assert!(extended.expires_at >= r1.expires_at);

    // Second reserve for 6 fails (only 4 available).
    assert!(matches!(
        credits
            .reserve(ReserveCredits::new("user_1", 6, "job_2", "ai_faceswap"))
            .await
            .unwrap_err(),
        AiCreditsError::InsufficientCredits
    ));

    // Partial commit: reserved 6, actual usage 4 -> returns 2 back to available!
    let committed = credits
        .commit_amount("user_1", &r1.public_id, Some(4))
        .await
        .expect("partial commit ok");
    assert_eq!(committed.status, ReservationStatus::Committed);
    assert_eq!(committed.amount, 4);
    let after_commit = credits.account("user_1").await.unwrap();
    assert_eq!(after_commit.balance, 6);
    assert_eq!(after_commit.reserved, 0);
    assert_eq!(after_commit.available, 6);

    // Replaying reserve() on an already-committed key MUST fail (prevents free duplicate jobs!).
    let mut r1_post_commit = ReserveCredits::new("user_1", 4, "job_1", "ai_faceswap");
    r1_post_commit.metadata = json!({ "a": 1, "b": 2 });
    assert!(matches!(
        credits.reserve(r1_post_commit).await.unwrap_err(),
        AiCreditsError::InvalidReservationState(_)
    ));

    // Clawback/revoke 2 credits on refund.
    let revoked = credits
        .revoke(GrantCredits::new("user_1", 2, "refund_1", "polar_refund"), false)
        .await
        .expect("revoke ok");
    assert_eq!(revoked.balance, 4);

    // Outbox failure 1 -> retry scheduled; backdate next_attempt_at and fail 2 -> dead-lettered!
    let f1 = credits
        .flush_outbox(10, |_ev| async { Err("upstream 503".into()) })
        .await
        .unwrap();
    assert_eq!(f1.claimed, 1);
    assert_eq!(f1.failed, 1);
    assert_eq!(credits.pending_outbox_count().await.unwrap(), 1);
    assert_eq!(credits.failed_outbox_count().await.unwrap(), 0);

    laravel::db::query!("UPDATE ai_credit_outbox SET next_attempt_at = 0")
        .update()
        .await
        .unwrap();

    let f2 = credits
        .flush_outbox(10, |_ev| async { Err("upstream 503 again".into()) })
        .await
        .unwrap();
    assert_eq!(f2.claimed, 1);
    assert_eq!(f2.dead_lettered, 1);
    assert_eq!(credits.pending_outbox_count().await.unwrap(), 0);
    assert_eq!(credits.failed_outbox_count().await.unwrap(), 1);

    // Redrive failed outbox event -> preserves event_key and delivers cleanly.
    let outbox_id = laravel::db::query!("SELECT id FROM ai_credit_outbox LIMIT 1")
        .scalar::<i64>()
        .await
        .unwrap()
        .unwrap();
    assert!(credits.redrive_failed_outbox(outbox_id).await.unwrap());

    let mut seen_keys = Vec::new();
    let ok_rep = credits
        .flush_outbox(10, |ev| {
            seen_keys.push((ev.event_key, ev.amount));
            async { Ok(()) }
        })
        .await
        .unwrap();
    assert_eq!(ok_rep.sent, 1);
    assert_eq!(seen_keys, vec![(r1.public_id, 4)]);
    assert_eq!(credits.failed_outbox_count().await.unwrap(), 0);
    Ok(())
}

#[laravel::test(app = create)]
async fn sweeps_expired_reservations_and_rejects_terminal_replays(
    app: Application,
) -> laravel::Result<()> {
    let credits = app.resolve::<AiCreditsService>().await;

    credits
        .grant(GrantCredits::new("user_2", 20, "grant_2", "promo"))
        .await
        .unwrap();

    let mut req = ReserveCredits::new("user_2", 5, "job_exp", "ai_render");
    req.ttl_secs = Some(10);
    let res = credits.reserve(req).await.unwrap().into_reservation();
    assert_eq!(credits.account("user_2").await.unwrap().available, 15);

    let past = laravel::now().timestamp().as_second() - 30;
    let id = res.id;
    laravel::db::query!(
        "UPDATE ai_credit_reservations SET expires_at = {past} WHERE id = {id}"
    )
    .update()
    .await
    .unwrap();

    let freed = credits.release_expired_reservations(50).await.unwrap();
    assert_eq!(freed, 1);
    assert_eq!(credits.account("user_2").await.unwrap().available, 20);

    // Expired reservation cannot be committed or re-reserved under the same key.
    assert!(matches!(
        credits.commit("user_2", &res.public_id).await.unwrap_err(),
        AiCreditsError::InvalidReservationState(_)
    ));
    assert!(matches!(
        credits
            .reserve(ReserveCredits::new("user_2", 5, "job_exp", "ai_render"))
            .await
            .unwrap_err(),
        AiCreditsError::InvalidReservationState(_)
    ));
    Ok(())
}

#[laravel::test(app = create)]
async fn flush_outbox_dead_letters_abandoned_final_attempt_without_starving_later_events(
    app: Application,
) -> laravel::Result<()> {
    let credits = app.resolve::<AiCreditsService>().await;
    credits
        .grant(GrantCredits::new("user_3", 20, "grant_3", "seed"))
        .await
        .unwrap();

    // Create two committed outbox events.
    let r1 = credits
        .reserve(ReserveCredits::new("user_3", 5, "job_a", "ai_gen"))
        .await
        .unwrap()
        .into_reservation();
    credits.commit("user_3", &r1.public_id).await.unwrap();

    let r2 = credits
        .reserve(ReserveCredits::new("user_3", 5, "job_b", "ai_gen"))
        .await
        .unwrap()
        .into_reservation();
    credits.commit("user_3", &r2.public_id).await.unwrap();

    // Simulate a worker crash/cancel during the final attempt (attempts == max_outbox_attempts == 2)
    // whose claim lease has since expired (oldest next_attempt_at = 1).
    let r1_id = r1.id;
    laravel::db::query!(
        "UPDATE ai_credit_outbox
         SET attempts = 2, claim_token = 'crashed-worker-token', next_attempt_at = 1
         WHERE reservation_id = {r1_id}"
    )
    .update()
    .await
    .unwrap();

    // Even with batch_size = 1, flush_outbox must dead-letter the abandoned row instead of starving r2.
    let mut delivered = Vec::new();
    let report = credits
        .flush_outbox(1, |ev| {
            delivered.push(ev.event_key);
            async { Ok(()) }
        })
        .await
        .unwrap();

    assert_eq!(report.dead_lettered, 1);
    assert_eq!(report.claimed, 1);
    assert_eq!(report.sent, 1);
    assert_eq!(delivered, vec![r2.public_id]);
    assert_eq!(credits.pending_outbox_count().await.unwrap(), 0);
    assert_eq!(credits.failed_outbox_count().await.unwrap(), 1);
    Ok(())
}

#[laravel::test(app = create)]
async fn commit_amount_rejects_conflicting_replay_and_reserve_replay_reports_committed_state(
    app: Application,
) -> laravel::Result<()> {
    let credits = app.resolve::<AiCreditsService>().await;
    credits
        .grant(GrantCredits::new("user_4", 100, "grant_4", "seed"))
        .await
        .unwrap();

    let r = credits
        .reserve(ReserveCredits::new("user_4", 10, "job_partial", "ai_chat"))
        .await
        .unwrap()
        .into_reservation();

    // Partial commit for 4 credits.
    let committed = credits
        .commit_amount("user_4", &r.public_id, Some(4))
        .await
        .unwrap();
    assert_eq!(committed.amount, 4);

    // Matching replay succeeds idempotently (both explicit 4 and None).
    assert_eq!(
        credits
            .commit_amount("user_4", &r.public_id, Some(4))
            .await
            .unwrap()
            .amount,
        4
    );
    assert_eq!(
        credits.commit("user_4", &r.public_id).await.unwrap().amount,
        4
    );

    // Conflicting explicit actual_amount must return IdempotencyConflict, not silent Ok.
    assert!(matches!(
        credits
            .commit_amount("user_4", &r.public_id, Some(10))
            .await
            .unwrap_err(),
        AiCreditsError::IdempotencyConflict
    ));

    // Replaying the original reserve request (amount = 10) after partial commit (4) must return
    // InvalidReservationState("committed") rather than misreporting IdempotencyConflict.
    assert!(matches!(
        credits
            .reserve(ReserveCredits::new("user_4", 10, "job_partial", "ai_chat"))
            .await
            .unwrap_err(),
        AiCreditsError::InvalidReservationState(ref s) if s == "committed"
    ));

    // Replaying with an amount smaller than the committed amount is still an IdempotencyConflict.
    assert!(matches!(
        credits
            .reserve(ReserveCredits::new("user_4", 2, "job_partial", "ai_chat"))
            .await
            .unwrap_err(),
        AiCreditsError::IdempotencyConflict
    ));

    // Replaying with an unrelated amount above the committed amount (5 or 100, neither 4 nor 10)
    // is also rejected as IdempotencyConflict now that reserved_amount is preserved.
    assert!(matches!(
        credits
            .reserve(ReserveCredits::new("user_4", 5, "job_partial", "ai_chat"))
            .await
            .unwrap_err(),
        AiCreditsError::IdempotencyConflict
    ));
    assert!(matches!(
        credits
            .reserve(ReserveCredits::new("user_4", 100, "job_partial", "ai_chat"))
            .await
            .unwrap_err(),
        AiCreditsError::IdempotencyConflict
    ));
    Ok(())
}

#[laravel::test(app = create)]
async fn partial_revoke_reconciles_ledger_and_enforces_allow_partial_idempotency(
    app: Application,
) -> laravel::Result<()> {
    let credits = app.resolve::<AiCreditsService>().await;

    // Grant 10, reserve 8 -> only 2 available.
    credits
        .grant(GrantCredits::new("user_rev", 10, "g_rev_1", "order"))
        .await
        .unwrap();
    credits
        .reserve(ReserveCredits::new("user_rev", 8, "r_rev_1", "ai_job"))
        .await
        .unwrap();

    // Partially revoke 5 -> actually deducts 2, ledger must record amount = -2 (not -5).
    let after = credits
        .revoke(GrantCredits::new("user_rev", 5, "rev_partial_1", "refund"), true)
        .await
        .unwrap();
    assert_eq!(after.balance, 8);
    assert_eq!(after.reserved, 8);
    assert_eq!(after.available, 0);

    let ledger_sum: i64 = laravel::db::query!(
        "SELECT COALESCE(SUM(amount), 0) FROM ai_credit_grants WHERE owner_id = 'user_rev'"
    )
    .scalar::<i64>()
    .await?
    .unwrap();
    assert_eq!(ledger_sum, after.balance);

    // Exact partial retry succeeds idempotently without changing balance.
    let retry_ok = credits
        .revoke(GrantCredits::new("user_rev", 5, "rev_partial_1", "refund"), true)
        .await
        .unwrap();
    assert_eq!(retry_ok.balance, 8);

    // Repeating with allow_partial = false MUST conflict instead of falsely succeeding.
    assert!(matches!(
        credits
            .revoke(GrantCredits::new("user_rev", 5, "rev_partial_1", "refund"), false)
            .await
            .unwrap_err(),
        AiCreditsError::IdempotencyConflict
    ));

    // Partial revoke on a nonexistent account records ledger delta 0 (still reconciles with 0).
    let missing = credits
        .revoke(GrantCredits::new("ghost_user", 5, "rev_ghost", "refund"), true)
        .await
        .unwrap();
    assert_eq!(missing.balance, 0);
    let ghost_amount: i64 = laravel::db::query!(
        "SELECT amount FROM ai_credit_grants WHERE idempotency_key = 'rev_ghost'"
    )
    .scalar::<i64>()
    .await?
    .unwrap();
    assert_eq!(ghost_amount, 0);

    Ok(())
}

#[laravel::test(app = create)]
async fn corrupted_account_rolls_back_grant_and_quarantines_broken_expiry_sweep(
    app: Application,
) -> laravel::Result<()> {
    let credits = app.resolve::<AiCreditsService>().await;
    let now = laravel::now().timestamp();

    // Seed a corrupted account where reserved > balance (balance=5, reserved=20).
    laravel::db::query!(
        "INSERT INTO ai_credit_accounts (owner_id, balance, reserved, created_at, updated_at)
         VALUES ('corrupt_user', 5, 20, {now}, {now})"
    )
    .insert()
    .await?;

    // Grant +2 leaves balance=7 < reserved=20 -> CorruptedState AND MUST ROLL BACK grant + balance!
    assert!(matches!(
        credits
            .grant(GrantCredits::new("corrupt_user", 2, "g_corrupt", "topup"))
            .await
            .unwrap_err(),
        AiCreditsError::CorruptedState(_)
    ));
    let grant_rows: i64 = laravel::db::query!(
        "SELECT COUNT(*) FROM ai_credit_grants WHERE idempotency_key = 'g_corrupt'"
    )
    .scalar::<i64>()
    .await?
    .unwrap();
    assert_eq!(grant_rows, 0, "corrupted grant must roll back ledger insert");
    let balance_after: i64 = laravel::db::query!(
        "SELECT balance FROM ai_credit_accounts WHERE owner_id = 'corrupt_user'"
    )
    .scalar::<i64>()
    .await?
    .unwrap();
    assert_eq!(balance_after, 5, "corrupted grant must roll back balance mutation");

    // Quarantine broken reservation during expiry sweep with limit = 1 so later expired holds progress.
    credits
        .grant(GrantCredits::new("good_user", 10, "g_good", "seed"))
        .await
        .unwrap();
    let good_res = credits
        .reserve(ReserveCredits::new("good_user", 4, "job_good", "ai_job"))
        .await
        .unwrap()
        .into_reservation();

    let past1 = now.as_second() - 100;
    let past2 = now.as_second() - 50;
    // Insert an earlier expired reservation pointing to a missing account (invariant violation).
    laravel::db::query!(
        "INSERT INTO ai_credit_reservations
            (public_id, owner_id, idempotency_key, amount, reserved_amount, ttl_secs, status,
             meter_event_name, metadata_json, expires_at, finalized_at, created_at, updated_at)
         VALUES
            ('res_broken_1', 'missing_owner', 'k_broken', 5, 5, 60, 'reserved',
             'ai_job', '{{}}', {past1}, NULL, {now}, {now})"
    )
    .insert()
    .await?;
    let good_id = good_res.id;
    laravel::db::query!(
        "UPDATE ai_credit_reservations SET expires_at = {past2} WHERE id = {good_id}"
    )
    .update()
    .await?;

    // First sweep with limit=1 encounters res_broken_1 and quarantines it.
    assert_eq!(credits.release_expired_reservations(1).await.unwrap(), 0);
    // Second sweep with limit=1 skips the quarantined row and releases good_res!
    assert_eq!(credits.release_expired_reservations(1).await.unwrap(), 1);
    assert_eq!(credits.account("good_user").await.unwrap().available, 10);

    Ok(())
}

#[laravel::test(app = create)]
async fn reserve_idempotency_checks_ttl_and_corrupted_outbox_respects_lease(
    app: Application,
) -> laravel::Result<()> {
    let credits = app.resolve::<AiCreditsService>().await;
    credits
        .grant(GrantCredits::new("ttl_user", 20, "g_ttl", "seed"))
        .await
        .unwrap();

    let mut req1 = ReserveCredits::new("ttl_user", 5, "job_ttl", "ai_job");
    req1.ttl_secs = Some(30);
    let r = credits.reserve(req1).await.unwrap().into_reservation();

    // Identical TTL replay -> Existing (even after heartbeat changes expires_at).
    credits
        .extend_reservation("ttl_user", &r.public_id, 600)
        .await
        .unwrap();
    let mut same_ttl = ReserveCredits::new("ttl_user", 5, "job_ttl", "ai_job");
    same_ttl.ttl_secs = Some(30);
    assert!(matches!(
        credits.reserve(same_ttl).await.unwrap(),
        ReserveOutcome::Existing(_)
    ));

    // Different TTL replay on active reservation -> IdempotencyConflict.
    let mut diff_ttl = ReserveCredits::new("ttl_user", 5, "job_ttl", "ai_job");
    diff_ttl.ttl_secs = Some(3600);
    assert!(matches!(
        credits.reserve(diff_ttl).await.unwrap_err(),
        AiCreditsError::IdempotencyConflict
    ));

    // Corrupted outbox metadata dead-letters cleanly when lease holds.
    credits.commit("ttl_user", &r.public_id).await.unwrap();
    laravel::db::query!("UPDATE ai_credit_outbox SET metadata_json = 'not-json'")
        .update()
        .await?;
    let report = credits
        .flush_outbox(10, |_ev| async { Ok(()) })
        .await
        .unwrap();
    assert_eq!(report.dead_lettered, 1);
    assert_eq!(report.lost_lease, 0);
    assert_eq!(credits.failed_outbox_count().await.unwrap(), 1);

    Ok(())
}

fn create_invalid_config_app() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("DB_CONNECTION", "sqlite"),
            ("DATABASE_URL", "sqlite::memory:"),
            ("AI_CREDITS_MAX_OUTBOX_ATTEMPTS", "0"),
        ])
        .with_providers(|providers| {
            providers.add(AiCreditsServiceProvider);
        })
        .refresh_database()
        .create()
}

#[laravel::test(app = create_invalid_config_app)]
async fn invalid_ai_credits_config_fails_closed_on_provider_resolution(
    _app: Application,
) -> laravel::Result<()> {
    assert!(
        laravel::container::resolve::<AiCreditsService>()
            .await
            .is_err(),
        "invalid AI_CREDITS_* config must fail singleton resolution"
    );
    Ok(())
}
