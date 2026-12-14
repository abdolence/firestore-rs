//! The databases of a project, read with the Admin API's `ListDatabases`.

use crate::errors::FirestoreError;
use crate::{
    FirestoreDatabaseId, FirestoreDatabaseListing, FirestoreDatabaseType, FirestoreDb,
    FirestoreInstant, FirestoreListedDatabase, FirestoreLocationId, FirestoreResult,
};
use gcloud_sdk::google::firestore::admin::v1::database::DatabaseType;
use gcloud_sdk::google::firestore::admin::v1::{
    Database, ListDatabasesRequest, ListDatabasesResponse,
};
use gcloud_sdk::RequestTimeouts;
use tracing::*;

/// From the raw value of the Admin API's `Database.type`.
impl From<i32> for FirestoreDatabaseType {
    fn from(reported: i32) -> Self {
        match DatabaseType::try_from(reported) {
            Ok(DatabaseType::FirestoreNative) => FirestoreDatabaseType::FirestoreNative,
            Ok(DatabaseType::DatastoreMode) => FirestoreDatabaseType::DatastoreMode,
            Ok(DatabaseType::Unspecified) | Err(_) => FirestoreDatabaseType::Unknown(reported),
        }
    }
}

impl TryFrom<Database> for FirestoreListedDatabase {
    type Error = FirestoreError;

    fn try_from(database: Database) -> Result<Self, Self::Error> {
        let id = database
            .name
            .rsplit_once("/databases/")
            .map(|(_, id)| id)
            .filter(|id| !id.contains('/'))
            .ok_or_else(|| {
                FirestoreError::invalid_parameters(
                    "name",
                    format!("not a database resource name: {}", database.name),
                )
            })?;
        Ok(FirestoreListedDatabase {
            id: FirestoreDatabaseId::new(id)?,
            edition: database.database_edition.into(),
            database_type: database.r#type.into(),
            location_id: FirestoreLocationId::new(database.location_id)?,
        })
    }
}

impl TryFrom<ListDatabasesResponse> for FirestoreDatabaseListing {
    type Error = FirestoreError;

    fn try_from(response: ListDatabasesResponse) -> Result<Self, Self::Error> {
        Ok(FirestoreDatabaseListing {
            databases: response
                .databases
                .into_iter()
                .map(FirestoreListedDatabase::try_from)
                .collect::<FirestoreResult<_>>()?,
            unreachable: response.unreachable,
        })
    }
}

impl FirestoreDb {
    /// Lists the databases of this client's project with one `ListDatabases` call of the Admin
    /// API, whichever database the client itself is connected to.
    ///
    /// A listed ID connects a client to its database through
    /// [`FirestoreDbOptions::with_database_id`](crate::FirestoreDbOptions::with_database_id).
    /// Deleted databases are left out. When Firestore cannot reach a location, the listing names
    /// it in [`unreachable`](FirestoreDatabaseListing::unreachable) and still holds the databases
    /// of every other location.
    ///
    /// The Firestore emulator does not serve the Admin API, so on it this fails with the
    /// emulator's `UNIMPLEMENTED`.
    pub async fn list_databases(&self) -> FirestoreResult<FirestoreDatabaseListing> {
        let span = span!(
            Level::INFO,
            "Firestore Database List",
            "/firestore/response_time" = field::Empty,
        );
        let began = FirestoreInstant::now();
        let request = ListDatabasesRequest {
            parent: format!("projects/{}", self.inner.options.google_project_id),
            show_deleted: false,
        };
        let response = self
            .admin_client()
            .list_databases(self.request_with_timeout(request, RequestTimeouts::with_total))
            .instrument(span.clone())
            .await
            .map_err(FirestoreError::from)?
            .into_inner();
        let elapsed = FirestoreInstant::now().duration_since(began);
        span.record("/firestore/response_time", elapsed.as_millis());
        response.try_into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::fake_firestore::{FakeFirestore, FakeResponse};
    use crate::{FirestoreDatabaseEdition, FIREBASE_DEFAULT_DATABASE_ID};
    use gcloud_sdk::google::firestore::admin::v1::database::DatabaseEdition;
    use gcloud_sdk::prost::Message as _;

    const LIST_DATABASES: &str = "/google.firestore.admin.v1.FirestoreAdmin/ListDatabases";
    const UNKNOWN_DATABASE_TYPE: i32 = 99;
    const UNREACHABLE_REGION: &str = "projects/fake-firestore/locations/europe-west1";

    #[tokio::test]
    async fn databases_are_listed_with_their_edition_type_and_location() {
        let fake = FakeFirestore::start(|method, bytes| match method {
            LIST_DATABASES => {
                let request = ListDatabasesRequest::decode(bytes).unwrap();
                assert_eq!(request.parent, "projects/fake-firestore");
                assert!(!request.show_deleted);
                let response = ListDatabasesResponse {
                    databases: vec![
                        Database {
                            name: "projects/fake-firestore/databases/(default)".to_string(),
                            location_id: "nam5".to_string(),
                            database_edition: DatabaseEdition::Unspecified.into(),
                            r#type: DatabaseType::FirestoreNative.into(),
                            ..Default::default()
                        },
                        Database {
                            name: "projects/fake-firestore/databases/orders-eu".to_string(),
                            location_id: "eur3".to_string(),
                            database_edition: DatabaseEdition::Enterprise.into(),
                            r#type: DatabaseType::DatastoreMode.into(),
                            ..Default::default()
                        },
                        Database {
                            name: "projects/fake-firestore/databases/future".to_string(),
                            location_id: "nam5".to_string(),
                            r#type: UNKNOWN_DATABASE_TYPE,
                            ..Default::default()
                        },
                        Database {
                            name: "projects/fake-firestore/databases/untyped".to_string(),
                            location_id: "nam5".to_string(),
                            r#type: DatabaseType::Unspecified.into(),
                            ..Default::default()
                        },
                    ],
                    unreachable: vec![UNREACHABLE_REGION.to_string()],
                };
                (
                    "ListDatabases".to_string(),
                    FakeResponse::Message(response.encode_to_vec()),
                )
            }
            other => panic!("unexpected RPC: {other}"),
        })
        .await;

        let listing = fake.db.list_databases().await.unwrap();

        assert_eq!(
            listing,
            FirestoreDatabaseListing {
                databases: vec![
                    FirestoreListedDatabase {
                        id: FirestoreDatabaseId::new(FIREBASE_DEFAULT_DATABASE_ID).unwrap(),
                        edition: FirestoreDatabaseEdition::Standard,
                        database_type: FirestoreDatabaseType::FirestoreNative,
                        location_id: FirestoreLocationId::new("nam5").unwrap(),
                    },
                    FirestoreListedDatabase {
                        id: FirestoreDatabaseId::new("orders-eu").unwrap(),
                        edition: FirestoreDatabaseEdition::Enterprise,
                        database_type: FirestoreDatabaseType::DatastoreMode,
                        location_id: FirestoreLocationId::new("eur3").unwrap(),
                    },
                    FirestoreListedDatabase {
                        id: FirestoreDatabaseId::new("future").unwrap(),
                        edition: FirestoreDatabaseEdition::Standard,
                        database_type: FirestoreDatabaseType::Unknown(UNKNOWN_DATABASE_TYPE),
                        location_id: FirestoreLocationId::new("nam5").unwrap(),
                    },
                    FirestoreListedDatabase {
                        id: FirestoreDatabaseId::new("untyped").unwrap(),
                        edition: FirestoreDatabaseEdition::Standard,
                        database_type: FirestoreDatabaseType::Unknown(0),
                        location_id: FirestoreLocationId::new("nam5").unwrap(),
                    },
                ],
                unreachable: vec![UNREACHABLE_REGION.to_string()],
            }
        );
    }
}
