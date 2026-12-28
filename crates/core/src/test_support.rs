use std::sync::Arc;

use async_trait::async_trait;

use crate::{
    Error, ExternalServicesBuilder,
    account::AccountId,
    crypto::{CipherService, create_cipher_service},
    folder::FolderService,
    health::{DatabaseHealthService, StorageHealthService},
    imap::{ImapConnectionParams, ImapCredentials, ImapPort, ImapServerConfig, RemoteFolder, SyncStatus},
    ingest::IngestService,
    message::MessageService,
    search::{SearchResults, SearchService},
    storage::{AttachmentStorageService, RawStorageService},
    types::ContentHash,
    unreadable::UnreadableMessageService,
    user::UserId,
};

/// Nop `RawStorageService` — panics on any call. Suitable only for tests that
/// do not exercise storage.
struct NopRawStorage;

#[async_trait]
impl RawStorageService for NopRawStorage {
    async fn put_if_absent(&self, _account_id: AccountId, _plaintext: &[u8]) -> Result<ContentHash, Error> {
        unimplemented!("NopRawStorage: not available in test context")
    }

    async fn get(&self, _account_id: AccountId, _key: &ContentHash) -> Result<Vec<u8>, Error> {
        unimplemented!("NopRawStorage: not available in test context")
    }

    async fn exists(&self, _account_id: AccountId, _key: &ContentHash) -> Result<bool, Error> {
        unimplemented!("NopRawStorage: not available in test context")
    }

    async fn delete_account(&self, _account_id: AccountId) -> Result<(), Error> {
        unimplemented!("NopRawStorage: not available in test context")
    }
}

/// Nop `AttachmentStorageService` — panics on any call. Suitable only for
/// tests that do not exercise attachment storage.
struct NopAttachmentStorage;

#[async_trait]
impl AttachmentStorageService for NopAttachmentStorage {
    async fn put_if_absent(&self, _account_id: AccountId, _plaintext: &[u8]) -> Result<ContentHash, Error> {
        unimplemented!("NopAttachmentStorage: not available in test context")
    }

    async fn get(&self, _account_id: AccountId, _key: &ContentHash) -> Result<Vec<u8>, Error> {
        unimplemented!("NopAttachmentStorage: not available in test context")
    }

    async fn exists(&self, _account_id: AccountId, _key: &ContentHash) -> Result<bool, Error> {
        unimplemented!("NopAttachmentStorage: not available in test context")
    }

    async fn delete_account(&self, _account_id: AccountId) -> Result<(), Error> {
        unimplemented!("NopAttachmentStorage: not available in test context")
    }
}

/// Nop `SearchService` — `search` panics, but `delete_account` succeeds so the
/// account cleanup job (exercised by the lifecycle integration tests) can run
/// without a real index. Tests that assert search behavior wire a real
/// adapter instead.
struct NopSearchService;

#[async_trait]
impl SearchService for NopSearchService {
    async fn search(&self, _user_id: UserId, _query: &str, _limit: u32, _offset: u32) -> Result<SearchResults, Error> {
        unimplemented!("NopSearchService: not available in test context")
    }

    async fn delete_account(&self, _account_id: AccountId) -> Result<(), Error> {
        Ok(())
    }
}

/// Nop health checks: everything works.
struct NopHealth;

#[async_trait]
impl DatabaseHealthService for NopHealth {
    fn location(&self) -> Option<String> {
        None
    }

    async fn check_read(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn check_write(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn check_folder(&self) -> Result<(), Error> {
        Ok(())
    }
}

#[async_trait]
impl StorageHealthService for NopHealth {
    fn location(&self) -> String {
        String::new()
    }

    async fn check(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// Nop `ImapPort` — every method returns `Error::Unimplemented`. For tests that
/// construct `CoreServices` but never exercise IMAP.
struct NopImapPort;

#[async_trait]
impl ImapPort for NopImapPort {
    async fn test_connection(&self, _server: &ImapServerConfig, _creds: &ImapCredentials) -> Result<(), Error> {
        Err(Error::Unimplemented("NopImapPort::test_connection"))
    }
    async fn list_folders(&self, _server: &ImapServerConfig, _creds: &ImapCredentials) -> Result<Vec<RemoteFolder>, Error> {
        Err(Error::Unimplemented("NopImapPort::list_folders"))
    }
    async fn start_account(&self, _account_id: AccountId, _params: ImapConnectionParams) -> Result<(), Error> {
        Err(Error::Unimplemented("NopImapPort::start_account"))
    }
    async fn refuse_starts(&self) {}
    async fn stop_account(&self, _account_id: AccountId) -> Result<bool, Error> {
        Err(Error::Unimplemented("NopImapPort::stop_account"))
    }
    async fn status(&self, _account_id: AccountId) -> Result<SyncStatus, Error> {
        Err(Error::Unimplemented("NopImapPort::status"))
    }
    async fn tracked_accounts(&self) -> Vec<AccountId> {
        Vec::new()
    }
}

/// Returns a `CipherService` backed by a fixed test key. Suitable for any
/// test that exercises crypto without needing a real secret.
pub fn test_cipher_service() -> Arc<dyn CipherService> {
    create_cipher_service("test-support-secret")
}

/// Returns an `ExternalServicesBuilder` pre-populated with nop implementations
/// for all fields except `repository_service`, which callers must always
/// provide.
///
/// Override individual fields for the service(s) under test before calling
/// `.build()`.
#[must_use]
pub fn default_external_services_builder() -> ExternalServicesBuilder {
    ExternalServicesBuilder::default()
        .cipher_service(test_cipher_service())
        .raw_storage_service(Arc::new(NopRawStorage) as Arc<dyn RawStorageService>)
        .attachment_storage_service(Arc::new(NopAttachmentStorage) as Arc<dyn AttachmentStorageService>)
        .database_health_service(Arc::new(NopHealth) as Arc<dyn DatabaseHealthService>)
        .storage_health_service(Arc::new(NopHealth) as Arc<dyn StorageHealthService>)
        .search_service(Arc::new(NopSearchService) as Arc<dyn SearchService>)
        .job_concurrency(1)
        .imap_port_factory(Box::new(
            |_ingest: Arc<dyn IngestService>,
             _folders: Arc<dyn FolderService>,
             _messages: Arc<dyn MessageService>,
             _unreadable: Arc<dyn UnreadableMessageService>| Arc::new(NopImapPort) as Arc<dyn ImapPort>,
        ))
}
