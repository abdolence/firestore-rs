//! Declarative index, single-field override and TTL management, bulk delete of collection
//! groups, and the databases of a project, behind the `admin` feature.
//!
//! Nothing in this module runs unless one of its calls is made explicitly, such as a fluent
//! `db.fluent().indexes()...` chain or `db.list_databases()`; enabling the `admin` feature alone
//! changes nothing at [`FirestoreDb`](crate::FirestoreDb) construction.

mod index_models;
pub use index_models::*;

mod index_diff;

mod indexes;

mod index_admin;

mod bulk_delete_models;
pub use bulk_delete_models::*;

mod bulk_delete;

mod operation_wait;

mod database_models;
pub use database_models::*;

mod databases;
