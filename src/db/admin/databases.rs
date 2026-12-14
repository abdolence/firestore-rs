//! The databases of a project, read with the Admin API's `ListDatabases`.

use crate::errors::{FirestoreError, FirestoreSerializationError};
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

impl TryFrom<Database> for FirestoreListedDatabase {
    type Error = FirestoreError;

    fn try_from(database: Database) -> Result<Self, Self::Error> {
        let unreadable_name = || {
            FirestoreError::DeserializeError(FirestoreSerializationError::from_message(format!(
                "not a database resource name: {}",
                database.name
            )))
        };
        let id = database
            .name
            .rsplit_once("/databases/")
            .map(|(_, id)| id)
            .filter(|id| !id.contains('/'))
            .ok_or_else(unreadable_name)?;
        let database_type = match DatabaseType::try_from(database.r#type) {
            Ok(DatabaseType::Unspecified) => None,
            Ok(DatabaseType::FirestoreNative) => Some(FirestoreDatabaseType::FirestoreNative),
            Ok(DatabaseType::DatastoreMode) => Some(FirestoreDatabaseType::DatastoreMode),
            Err(_) => Some(FirestoreDatabaseType::Unknown(database.r#type)),
        };
        Ok(FirestoreListedDatabase {
            id: FirestoreDatabaseId::new(id).map_err(|_| unreadable_name())?,
            edition: database.database_edition.into(),
            database_type,
            location_id: Some(database.location_id)
                .filter(|location_id| !location_id.is_empty())
                .map(FirestoreLocationId::new)
                .transpose()?,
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
    /// API. Firestore answers it for the client's database ID whether or not a database with
    /// that ID exists.
    ///
    /// A listed ID connects a client to its database through
    /// [`FirestoreDbOptions::with_database_id`](crate::FirestoreDbOptions::with_database_id).
    /// Deleted databases are left out. When Firestore cannot reach a location, the listing names
    /// it in [`unreachable`](FirestoreDatabaseListing::unreachable) and still holds the databases
    /// of every other location.
    ///
    /// Fails with [`DeserializeError`](FirestoreError::DeserializeError) when an entry's name is
    /// not a database resource name.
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

    /// A fake Firestore that answers `ListDatabases` with `response`.
    async fn serving(response: ListDatabasesResponse) -> FakeFirestore {
        FakeFirestore::start(move |method, bytes| match method {
            LIST_DATABASES => {
                let request = ListDatabasesRequest::decode(bytes).unwrap();
                assert_eq!(request.parent, "projects/fake-firestore");
                assert!(!request.show_deleted);
                (
                    "ListDatabases".to_string(),
                    FakeResponse::Message(response.encode_to_vec()),
                )
            }
            other => panic!("unexpected RPC: {other}"),
        })
        .await
    }

    #[tokio::test]
    async fn databases_are_listed_with_their_edition_type_and_location() {
        let fake = serving(ListDatabasesResponse {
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
                    name: "projects/fake-firestore/databases/bare".to_string(),
                    r#type: DatabaseType::Unspecified.into(),
                    ..Default::default()
                },
            ],
            unreachable: vec![UNREACHABLE_REGION.to_string()],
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
                        database_type: Some(FirestoreDatabaseType::FirestoreNative),
                        location_id: Some(FirestoreLocationId::new("nam5").unwrap()),
                    },
                    FirestoreListedDatabase {
                        id: FirestoreDatabaseId::new("orders-eu").unwrap(),
                        edition: FirestoreDatabaseEdition::Enterprise,
                        database_type: Some(FirestoreDatabaseType::DatastoreMode),
                        location_id: Some(FirestoreLocationId::new("eur3").unwrap()),
                    },
                    FirestoreListedDatabase {
                        id: FirestoreDatabaseId::new("future").unwrap(),
                        edition: FirestoreDatabaseEdition::Standard,
                        database_type: Some(FirestoreDatabaseType::Unknown(UNKNOWN_DATABASE_TYPE)),
                        location_id: Some(FirestoreLocationId::new("nam5").unwrap()),
                    },
                    FirestoreListedDatabase {
                        id: FirestoreDatabaseId::new("bare").unwrap(),
                        edition: FirestoreDatabaseEdition::Standard,
                        database_type: None,
                        location_id: None,
                    },
                ],
                unreachable: vec![UNREACHABLE_REGION.to_string()],
            }
        );
    }

    #[tokio::test]
    async fn a_name_that_is_no_database_resource_name_fails_as_an_unreadable_response() {
        let fake = serving(ListDatabasesResponse {
            databases: vec![Database {
                name: "projects/fake-firestore/locations/nam5".to_string(),
                ..Default::default()
            }],
            unreachable: Vec::new(),
        })
        .await;

        let error = fake.db.list_databases().await.unwrap_err();

        assert!(
            matches!(error, FirestoreError::DeserializeError(_)),
            "{error:?}"
        );
    }
}
