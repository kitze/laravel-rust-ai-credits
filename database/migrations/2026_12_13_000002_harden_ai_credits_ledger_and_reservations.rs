use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .alter("ai_credit_grants", |table| {
            table.big_integer("requested_amount").nullable();
            table.boolean("allow_partial").nullable();
        })
        .await?;

    tx.schema()
        .alter("ai_credit_reservations", |table| {
            table.big_integer("reserved_amount").nullable();
            table.big_integer("ttl_secs").nullable();
            table.big_integer("sweep_retry_at").default(0);

            table
                .index(["status", "sweep_retry_at", "expires_at"])
                .name("ai_credit_reservations_status_sweep_expires_idx");
        })
        .await
}
