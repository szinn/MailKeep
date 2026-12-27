pub use sea_orm_migration::prelude::*;

mod m20260520_000001_create_users_table;
mod m20260520_000002_create_sessions_table;
mod m20260520_000003_create_user_settings_table;
mod m20260524_000004_create_jobs_table;
mod m20260525_000005_create_accounts_table;
mod m20260606_000006_create_folders_table;
mod m20260606_000007_create_messages_table;
mod m20260606_000008_create_message_locations_table;
mod m20260606_000009_create_message_attachments_table;
mod m20260621_000010_message_identity_by_content_hash;
mod m20260704_000011_add_messages_indexed_column;
mod m20261222_000012_add_oidc_identity_to_users;
mod m20261223_000013_create_unreadable_messages_table;
mod m20261223_000014_add_folders_needs_check_column;
mod m20261227_000015_retry_failed_parse_jobs;

pub struct Migrator;

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(m20260520_000001_create_users_table::Migration),
            Box::new(m20260520_000002_create_sessions_table::Migration),
            Box::new(m20260520_000003_create_user_settings_table::Migration),
            Box::new(m20260524_000004_create_jobs_table::Migration),
            Box::new(m20260525_000005_create_accounts_table::Migration),
            Box::new(m20260606_000006_create_folders_table::Migration),
            Box::new(m20260606_000007_create_messages_table::Migration),
            Box::new(m20260606_000008_create_message_locations_table::Migration),
            Box::new(m20260606_000009_create_message_attachments_table::Migration),
            Box::new(m20260621_000010_message_identity_by_content_hash::Migration),
            Box::new(m20260704_000011_add_messages_indexed_column::Migration),
            Box::new(m20261222_000012_add_oidc_identity_to_users::Migration),
            Box::new(m20261223_000013_create_unreadable_messages_table::Migration),
            Box::new(m20261223_000014_add_folders_needs_check_column::Migration),
            Box::new(m20261227_000015_retry_failed_parse_jobs::Migration),
        ]
    }
}
