use sea_orm_migration::{
    prelude::*,
    schema::{big_integer, text, timestamp_with_time_zone},
};

use super::m20260606_000006_create_folders_table::Folders;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .create_table(
                Table::create()
                    .table(UnreadableMessages::Table)
                    .if_not_exists()
                    .col(big_integer(UnreadableMessages::Id).primary_key().auto_increment())
                    .col(big_integer(UnreadableMessages::Version))
                    .col(big_integer(UnreadableMessages::FolderId))
                    .col(big_integer(UnreadableMessages::Uidvalidity))
                    .col(big_integer(UnreadableMessages::Uid))
                    .col(big_integer(UnreadableMessages::Attempts))
                    .col(timestamp_with_time_zone(UnreadableMessages::NextTryAt))
                    .col(text(UnreadableMessages::LastError))
                    .col(timestamp_with_time_zone(UnreadableMessages::CreatedAt))
                    .col(timestamp_with_time_zone(UnreadableMessages::UpdatedAt))
                    .foreign_key(
                        ForeignKey::create()
                            .name("fk_unreadable_messages_folder")
                            .from(UnreadableMessages::Table, UnreadableMessages::FolderId)
                            .to(Folders::Table, Folders::Id)
                            .on_delete(ForeignKeyAction::Cascade),
                    )
                    .to_owned(),
            )
            .await?;

        manager
            .create_index(
                Index::create()
                    .name("idx_unreadable_messages_folder_uid")
                    .table(UnreadableMessages::Table)
                    .col(UnreadableMessages::FolderId)
                    .col(UnreadableMessages::Uidvalidity)
                    .col(UnreadableMessages::Uid)
                    .unique()
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
        Ok(())
    }
}

#[derive(DeriveIden)]
enum UnreadableMessages {
    Table,
    Id,
    Version,
    FolderId,
    Uidvalidity,
    Uid,
    Attempts,
    NextTryAt,
    LastError,
    CreatedAt,
    UpdatedAt,
}
