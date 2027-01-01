#[cfg(feature = "server")]
pub mod check;
#[cfg(feature = "server")]
pub mod commands;
#[cfg(feature = "server")]
pub mod config;
#[cfg(feature = "server")]
pub mod error;
#[cfg(feature = "server")]
pub mod imap_inspect;
#[cfg(feature = "server")]
pub mod leftovers;
#[cfg(feature = "server")]
pub mod logging;
#[cfg(feature = "server")]
mod opening;
#[cfg(feature = "server")]
pub mod runtime;
#[cfg(feature = "server")]
pub mod storage;
#[cfg(feature = "server")]
mod text;
