# Client instance and lifecycle

To create a new instance of Firestore client you need to provide at least a GCP project ID.
It is not recommended creating a new client for each request, so it is recommended to create a client once and reuse it
whenever possible.
Cloning instances is much cheaper than creating a new one.

The client is created using the `FirestoreDb::new` method:

```rust,no_run
# fn config_env_var(name: &str) -> Result<String, String> {
#     std::env::var(name).map_err(|e| format!("{name}: {e}"))
# }
# async fn example() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use firestore::*;

// Create an instance
let db = FirestoreDb::new(&config_env_var("PROJECT_ID")?).await?;
# Ok(())
# }
```

This is the recommended way to create a new instance of the client, since it
automatically detects the environment and uses credentials, service accounts, Workload Identity on GCP, etc.
Look at the section below [Google authentication](./auth.md) for more details.

In cases if you need to create a new instance explicitly specifying a key file, you can use:

```rust,no_run
# use firestore::*;
# fn config_env_var(name: &str) -> Result<String, String> {
#     std::env::var(name).map_err(|e| format!("{name}: {e}"))
# }
# async fn example() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
FirestoreDb::with_options_service_account_key_file(
    FirestoreDbOptions::new(config_env_var("PROJECT_ID")?.to_string()),
    "/tmp/key.json".into(),
)
.await?
# ;
# Ok(())
# }
```

The key file is read as a service account key.

For any other credentials use `FirestoreDb::with_options_auth`, which takes everything that converts into gcloud-sdk's
`GoogleAuthHeaders`:
- `Credentials` from the builders of `firestore::gcloud_sdk::google_cloud_auth::credentials`: service account keys,
  user credentials, impersonation, workload identity federation, the metadata server, etc.;
- a `CredentialsProvider` of your own, passed to `Credentials::from`;
- `GoogleAuthHeaders::from_adc_with_scopes` for the Application Default Credentials with other scopes;
- `GoogleAuthHeaders::from_service_account_key` for a service account key with other scopes.

```rust,no_run
# use firestore::*;
# fn config_env_var(name: &str) -> Result<String, String> {
#     std::env::var(name).map_err(|e| format!("{name}: {e}"))
# }
# async fn example() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
FirestoreDb::with_options_auth(
    FirestoreDbOptions::new(config_env_var("PROJECT_ID")?.to_string()),
    firestore::gcloud_sdk::GoogleAuthHeaders::from_adc_with_scopes(vec![
        "https://www.googleapis.com/auth/datastore".to_string(),
    ])
    .await?,
)
.await?
# ;
# Ok(())
# }
```

These types come from gcloud-sdk, which the library re-exports as `firestore::gcloud_sdk`,
so your project needs no gcloud-sdk dependency of its own.

Full example with a custom `CredentialsProvider` available [here](https://github.com/abdolence/firestore-rs/tree/master/examples/token_auth.rs).

## Multiple databases

Firestore supports [multiple databases per project](https://cloud.google.com/firestore/docs/manage-databases),
so you can specify the database ID in the options:

```rust,no_run
# use firestore::*;
# async fn example() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
FirestoreDb::with_options(
    FirestoreDbOptions::new("your-project-id".to_string())
        .with_database_id("your-database-id".to_string()),
)
.await?
# ;
# Ok(())
# }
```

The *edition*, Standard or Enterprise, belongs to a database, so the database ID chooses it too. A
project can hold databases of both editions, and a client per database ID reaches each. See
[Standard and Enterprise editions](./editions.md) for what each edition runs.

With the `admin` feature, `FirestoreDb::list_databases()` lists the databases of the client's
project with the ID, edition, type and location of each. `database.id.to_string()` is what
`with_database_id` takes. A client of any database ID lists the project, one whose database does
not exist included. The type is what Firestore reports, Firestore native mode or Datastore
mode, and is left out when Firestore reports none. Deleted databases are left out. When Firestore
cannot reach a location, the listing names it in `unreachable` and still lists the databases of
the other locations, so a caller that treats the listing as complete reads `unreachable` too. The
emulator does not serve the Admin API, so the call fails there with `UNIMPLEMENTED`.

```rust,no_run
# use firestore::*;
# async fn example(db: FirestoreDb) -> FirestoreResult<()> {
let listing = db.list_databases().await?;
for database in listing.databases {
    println!("{} {:?} {:?}", database.id, database.edition, database.database_type);
}
for location in listing.unreachable {
    println!("not listed: {location}");
}
# Ok(())
# }
```
