use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("ai_credit_accounts", |table| {
            table.id();
            table.string("owner_id").unique();
            table.big_integer("balance").default(0);
            table.big_integer("reserved").default(0);
            table.timestamps();
        })
        .await?;

    tx.schema()
        .create("ai_credit_grants", |table| {
            table.id();
            table.string("owner_id").index();
            // Globally unique so a single upstream payment order can never credit two accounts.
            table.string("idempotency_key").unique();
            table.big_integer("amount");
            table.string("reason").length(128);
            table.timestamp("created_at");
        })
        .await?;

    tx.schema()
        .create("ai_credit_reservations", |table| {
            table.id();
            table.string("public_id").length(64).unique();
            table.string("owner_id").index();
            table.string("idempotency_key");
            table.big_integer("amount");
            table.string("status").length(24);
            table.string("meter_event_name").length(128);
            table.text("metadata_json");
            table.big_integer("expires_at");
            table.big_integer("finalized_at").nullable();
            table.timestamps();

            // Per-owner uniqueness prevents cross-tenant key squatting or existence probing.
            table
                .unique(["owner_id", "idempotency_key"])
                .name("ai_credit_reservations_owner_key_unique");
            table
                .index(["status", "expires_at"])
                .name("ai_credit_reservations_status_expires_idx");
        })
        .await?;

    tx.schema()
        .create("ai_credit_outbox", |table| {
            table.id();
            table.big_integer("reservation_id").unique();
            table.string("event_key").length(64).unique();
            table.string("owner_id").index();
            table.string("event_name").length(128);
            table.big_integer("amount");
            table.text("metadata_json");
            table.big_integer("committed_at");
            table.string("status").length(24);
            table.integer("attempts").default(0);
            table.string("claim_token").length(64).nullable();
            table.text("last_error").nullable();
            table.big_integer("next_attempt_at").default(0);
            table.big_integer("sent_at").nullable();
            table.timestamps();

            table
                .index(["status", "next_attempt_at"])
                .name("ai_credit_outbox_status_next_idx");
        })
        .await
}
