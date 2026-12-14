//! The databases of a project, as
//! [`FirestoreDb::list_databases`](crate::FirestoreDb::list_databases) lists them.
//!
//! Nothing here performs I/O.

use crate::errors::FirestoreError;
use crate::{FirestoreDatabaseEdition, FirestoreResult};
use std::fmt::{self, Display, Formatter};

/// The ID of a database in its project, such as `(default)` or `orders-eu`. Its text is what
/// [`FirestoreDbOptions::with_database_id`](crate::FirestoreDbOptions::with_database_id) takes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FirestoreDatabaseId(String);

impl FirestoreDatabaseId {
    /// Fails with
    /// [`InvalidParametersError`](crate::errors::FirestoreError::InvalidParametersError) for an
    /// empty ID.
    pub fn new<S: Into<String>>(id: S) -> FirestoreResult<Self> {
        let id = id.into();
        if id.is_empty() {
            return Err(FirestoreError::invalid_parameters(
                "database_id",
                "a database ID must not be empty",
            ));
        }
        Ok(Self(id))
    }
}

impl Display for FirestoreDatabaseId {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The ID of a Firestore location, a region such as `europe-north2` or a multi-region such as
/// `eur3`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FirestoreLocationId(String);

impl FirestoreLocationId {
    /// Fails with
    /// [`InvalidParametersError`](crate::errors::FirestoreError::InvalidParametersError) for an
    /// empty ID.
    pub fn new<S: Into<String>>(id: S) -> FirestoreResult<Self> {
        let id = id.into();
        if id.is_empty() {
            return Err(FirestoreError::invalid_parameters(
                "location_id",
                "a location ID must not be empty",
            ));
        }
        Ok(Self(id))
    }
}

impl Display for FirestoreLocationId {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The API a database serves: Firestore in native mode, or in Datastore mode.
///
/// [`FirestoreDb`](crate::FirestoreDb) speaks the Firestore API, which a database in Datastore
/// mode does not serve, so a client cannot read or write one.
///
/// Firestore may add types, so the enum is non-exhaustive.
#[derive(Debug, Eq, PartialEq, Clone, Copy)]
#[non_exhaustive]
pub enum FirestoreDatabaseType {
    /// Firestore in native mode, the database [`FirestoreDb`](crate::FirestoreDb) opens.
    FirestoreNative,
    /// Firestore in Datastore mode, served through the Datastore API only.
    DatastoreMode,
    /// A type this version of the crate does not know, with the raw value Firestore reported.
    /// A database that reports no type (the raw value `0`) reads here too: no default stands in
    /// for it.
    Unknown(i32),
}

/// One database of a project, as Firestore lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FirestoreListedDatabase {
    /// The database's ID, parsed from its resource name.
    pub id: FirestoreDatabaseId,
    /// The database's edition, the same value
    /// [`FirestoreDb::read_database_edition`](crate::FirestoreDb::read_database_edition) returns
    /// for it.
    pub edition: FirestoreDatabaseEdition,
    /// The API the database serves. Only
    /// [`FirestoreNative`](FirestoreDatabaseType::FirestoreNative) databases open with
    /// [`FirestoreDb`](crate::FirestoreDb).
    pub database_type: FirestoreDatabaseType,
    /// The location the database keeps its data in, fixed when it was created.
    pub location_id: FirestoreLocationId,
}

/// The databases of one project, and what Firestore could not list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FirestoreDatabaseListing {
    /// The listed databases. Deleted databases are left out.
    pub databases: Vec<FirestoreListedDatabase>,
    /// The resource names Firestore could not list databases from, such as
    /// `projects/my-project/locations/europe-west1` while that region is unavailable. The
    /// databases there are missing from [`databases`](Self::databases).
    pub unreachable: Vec<String>,
}
