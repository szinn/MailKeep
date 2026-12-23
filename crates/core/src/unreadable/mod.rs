//! Messages the server can't deliver. They are recorded so that a folder's
//! sync can move past them, and asked for again later.

pub mod model;
pub mod repository;
pub mod service;

pub use model::{UnreadableMessage, retry_delay};
pub use repository::{NewUnreadableMessageRow, UnreadableMessageRepository};
pub use service::UnreadableMessageService;
pub(crate) use service::UnreadableMessageServiceImpl;
