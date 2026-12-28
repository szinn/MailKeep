use std::sync::Arc;

use mk_core::{
    Error, RepositoryError,
    ingest::ParseMessageJob,
    jobs::{AttemptLimit, JobHandler, JobServiceExt},
    message::{MessageService, ParsedAttachment, ParsedMessage},
    repository::RepositoryService,
    storage::{AttachmentStorageService, RawStorageService},
    with_read_only_transaction,
};

use crate::parse::parse_eml;

pub struct ParseMessageHandler {
    repository_service: Arc<RepositoryService>,
    raw_storage_service: Arc<dyn RawStorageService>,
    attachment_storage_service: Arc<dyn AttachmentStorageService>,
    message_service: Arc<dyn MessageService>,
}

impl ParseMessageHandler {
    #[must_use]
    pub fn new(
        repository_service: Arc<RepositoryService>,
        raw_storage_service: Arc<dyn RawStorageService>,
        attachment_storage_service: Arc<dyn AttachmentStorageService>,
        message_service: Arc<dyn MessageService>,
    ) -> Self {
        Self {
            repository_service,
            raw_storage_service,
            attachment_storage_service,
            message_service,
        }
    }
}

impl JobHandler for ParseMessageHandler {
    const JOB_TYPE: &'static str = "parse_message";
    const DISPLAY_NAME: &'static str = "Parse message";
    const QUIET: bool = true;
    const MAX_ATTEMPTS: Option<AttemptLimit> = Some(AttemptLimit::Unlimited);
    type Payload = ParseMessageJob;

    /// Retries all but three errors, because a disk or database error doesn't
    /// show whether it will pass. Mail that can't be parsed never will
    /// (`Validation`), nor will a missing folder (`Constraint`) or a deleted
    /// account (`AccountRowNotFound`).
    ///
    /// `Constraint` would also mean that another transaction inserted the same
    /// row first, which is worth a retry. On SQLite that can't happen, because
    /// only one transaction writes at a time. Another database needs a way to
    /// tell the two apart.
    fn should_retry(&self, error: &Error) -> bool {
        !matches!(
            error,
            Error::Validation(_) | Error::AccountRowNotFound | Error::RepositoryError(RepositoryError::Constraint(_))
        )
    }

    async fn handle(&self, payload: ParseMessageJob) -> Result<(), Error> {
        let account_id = payload.account_id;
        // First, so that a late job writes no attachments that the account's
        // cleanup would miss. If the account is deleted after this, recording
        // fails with a conflict, and the next attempt ends here.
        if !with_read_only_transaction!(self, account_repository, |tx| account_repository.exists(tx, account_id).await)? {
            return Err(Error::AccountRowNotFound);
        }

        let raw = self.raw_storage_service.get(payload.account_id, &payload.content_hash).await?;

        // Terminal on parse failure: `should_retry` refuses
        // `Error::Validation`.
        let parsed = parse_eml(payload.content_hash, &raw).map_err(|e| {
            tracing::warn!(account_id = payload.account_id, content_hash = %payload.content_hash, error = %e, "failed to parse message; marking job terminal");
            e
        })?;

        let mut attachments = Vec::with_capacity(parsed.attachments.len());
        for att in parsed.attachments {
            let size_bytes = att.bytes.len() as i64;
            // Written even if the message is already recorded without this
            // attachment. The file then has no row until MK-65.
            let hash = self.attachment_storage_service.put_if_absent(payload.account_id, &att.bytes).await?;
            attachments.push(ParsedAttachment {
                content_hash: hash,
                filename: att.filename,
                content_type: att.content_type,
                size_bytes,
                is_inline: att.is_inline,
                content_id: att.content_id,
            });
        }

        let message = ParsedMessage {
            rfc822_message_id: parsed.rfc822_message_id,
            content_hash: payload.content_hash,
            subject: parsed.subject,
            from_address: parsed.from_address,
            from_name: parsed.from_name,
            to_addresses: parsed.to_addresses,
            cc_addresses: parsed.cc_addresses,
            bcc_addresses: parsed.bcc_addresses,
            reply_to_addresses: parsed.reply_to_addresses,
            sent_date: parsed.sent_date,
            in_reply_to: parsed.in_reply_to,
            references: parsed.references,
            snippet: parsed.snippet,
            size_bytes: parsed.size_bytes,
            attachments,
        };

        self.message_service
            .record_parsed_message(
                payload.account_id,
                payload.folder_id,
                payload.uid,
                payload.uidvalidity,
                payload.internal_date,
                payload.flags,
                message,
            )
            .await?;

        Ok(())
    }
}

/// Register the parser's job handlers with the job service. Call after
/// `CoreServices` is built and before the job worker subsystem starts.
pub fn register_handlers(core: &Arc<mk_core::CoreServices>) {
    core.job_service.register(ParseMessageHandler::new(
        core.repository_service.clone(),
        core.raw_storage_service.clone(),
        core.attachment_storage_service.clone(),
        core.message_service.clone(),
    ));
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use chrono::{DateTime, Utc};
    use mk_core::{
        account::{AccountId, repository::MockAccountRepository},
        folder::FolderId,
        message::{MessageFlags, RecordedMessage},
        repository::testing::default_repository_service_builder,
        storage::{MockAttachmentStorageService, MockRawStorageService},
        types::ContentHash,
    };

    use super::*;

    const RAW: &[u8] = b"Message-ID: <m1@example.com>\r\nFrom: Alice <alice@example.com>\r\nTo: bob@example.com\r\nSubject: Hi\r\nDate: Tue, 1 Nov 2022 10:00:00 +0000\r\n\r\nHello body\r\n";

    type Captured = Arc<Mutex<Option<(AccountId, FolderId, u32, u32, ParsedMessage)>>>;

    /// Hand-rolled fake MessageService that captures what was passed to
    /// `record_parsed_message` for later assertion.
    struct FakeMessageService {
        captured: Captured,
    }

    impl FakeMessageService {
        fn new() -> (Self, Captured) {
            let captured = Arc::new(Mutex::new(None));
            (Self { captured: captured.clone() }, captured)
        }
    }

    #[async_trait]
    impl MessageService for FakeMessageService {
        async fn record_parsed_message(
            &self,
            account_id: AccountId,
            folder_id: FolderId,
            uid: u32,
            uidvalidity: u32,
            _internal_date: DateTime<Utc>,
            _flags: MessageFlags,
            parsed: ParsedMessage,
        ) -> Result<RecordedMessage, Error> {
            *self.captured.lock().unwrap() = Some((account_id, folder_id, uid, uidvalidity, parsed));
            Ok(RecordedMessage { message_id: 1, created: true })
        }

        async fn delete_locations_for_folder(&self, _folder_id: FolderId) -> Result<u64, Error> {
            unimplemented!("not needed in this test")
        }

        async fn list_uids_in_folder(&self, _folder_id: FolderId, _uidvalidity: u32) -> Result<Vec<u32>, Error> {
            unimplemented!("not needed in this test")
        }

        async fn get_message_for_account(
            &self,
            _account_id: AccountId,
            _message_id: mk_core::message::MessageId,
        ) -> Result<Option<mk_core::message::Message>, Error> {
            unimplemented!("not needed in this test")
        }

        async fn list_messages_for_account(&self, _account_id: AccountId, _limit: u32, _offset: u32) -> Result<Vec<mk_core::message::Message>, Error> {
            unimplemented!("not needed in this test")
        }

        async fn get_messages_by_ids(
            &self,
            _user_id: mk_core::user::UserId,
            _ids: &[mk_core::message::MessageId],
        ) -> Result<Vec<mk_core::message::Message>, Error> {
            unimplemented!("not needed in this test")
        }

        async fn get_message_with_attachments(
            &self,
            _user_id: mk_core::user::UserId,
            _token: mk_core::message::MessageToken,
        ) -> Result<Option<(mk_core::message::Message, Vec<mk_core::message::MessageAttachment>)>, Error> {
            unimplemented!("not needed in this test")
        }
    }

    /// A database in which looking for account 5 has this result.
    fn database(account_exists: Result<bool, Error>) -> Arc<RepositoryService> {
        let mut accounts = MockAccountRepository::new();
        accounts.expect_exists().withf(|_, id| *id == 5).returning(move |_, _| {
            let exists = account_exists.clone();
            Box::pin(async move { exists })
        });
        Arc::new(default_repository_service_builder().account_repository(Arc::new(accounts)).build().unwrap())
    }

    fn job(content_hash: ContentHash) -> ParseMessageJob {
        ParseMessageJob {
            account_id: 5,
            folder_id: 9,
            uid: 42,
            uidvalidity: 1000,
            content_hash,
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
        }
    }

    #[tokio::test]
    async fn handle_parses_and_records() {
        let content_hash = ContentHash::compute(RAW);

        let mut raw = MockRawStorageService::new();
        raw.expect_get().times(1).returning(move |_, _| Box::pin(async move { Ok(RAW.to_vec()) }));

        let attach = MockAttachmentStorageService::new(); // no attachments in RAW

        let (fake_msg, captured) = FakeMessageService::new();

        let handler = ParseMessageHandler::new(database(Ok(true)), Arc::new(raw), Arc::new(attach), Arc::new(fake_msg));
        handler.handle(job(content_hash)).await.unwrap();

        let locked = captured.lock().unwrap();
        let (account_id, folder_id, uid, uidvalidity, parsed) = locked.as_ref().expect("record_parsed_message must have been called");
        assert_eq!(*account_id, 5);
        assert_eq!(*folder_id, 9);
        assert_eq!(*uid, 42);
        assert_eq!(*uidvalidity, 1000);
        assert_eq!(parsed.rfc822_message_id, "<m1@example.com>");
        assert_eq!(parsed.from_address.as_str(), "alice@example.com");
        assert_eq!(parsed.attachments, [] as [mk_core::message::ParsedAttachment; 0]);
    }

    /// The storage mocks panic if they are used.
    #[tokio::test]
    async fn without_a_known_account_nothing_is_read_or_written() {
        let cases = [
            (Ok(false), "Not found: the account is no longer in the database", false),
            (Err(RepositoryError::Database("broken".into()).into()), "Database error: broken", true),
        ];
        for (account_exists, expected, retried) in cases {
            let (message_service, captured) = FakeMessageService::new();
            let handler = ParseMessageHandler::new(
                database(account_exists),
                Arc::new(MockRawStorageService::new()),
                Arc::new(MockAttachmentStorageService::new()),
                Arc::new(message_service),
            );

            let error = handler.handle(job(ContentHash::compute(RAW))).await.unwrap_err();

            assert_eq!(error.to_string(), expected);
            assert_eq!(handler.should_retry(&error), retried, "{error:?}");
            assert!(captured.lock().unwrap().is_none());
        }
    }

    #[test]
    fn there_is_no_attempt_limit() {
        assert_eq!(ParseMessageHandler::MAX_ATTEMPTS, Some(AttemptLimit::Unlimited));
    }

    #[test]
    fn only_unparseable_mail_and_a_missing_folder_or_account_are_not_retried() {
        let handler = ParseMessageHandler::new(
            database(Ok(true)),
            Arc::new(MockRawStorageService::new()),
            Arc::new(MockAttachmentStorageService::new()),
            Arc::new(FakeMessageService::new().0),
        );
        let text = || "text".to_owned();

        for error in [Error::Validation(text()), Error::AccountRowNotFound, RepositoryError::Constraint(text()).into()] {
            assert!(!handler.should_retry(&error), "{error:?}");
        }
        for error in [
            Error::Infrastructure(text()),
            Error::StorageUnavailable(text()),
            Error::BlobNotFound { account_id: 5, hash: text() },
            Error::DecryptionFailed,
            Error::Cancelled,
            Error::JobCrashed("bug"),
            Error::OutcomeUnknown(Box::new(Error::Infrastructure(text()))),
            RepositoryError::Database(text()).into(),
            RepositoryError::Connection(text()).into(),
            RepositoryError::Busy(text()).into(),
            RepositoryError::ReadOnly.into(),
            RepositoryError::QueryCanceled.into(),
            RepositoryError::Conflict.into(),
            RepositoryError::NotFound.into(),
        ] {
            assert!(handler.should_retry(&error), "{error:?}");
        }
    }
}
