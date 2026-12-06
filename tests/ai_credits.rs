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
    Ok(())
}
