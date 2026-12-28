[![Cargo](https://img.shields.io/crates/v/firestore.svg)](https://crates.io/crates/firestore)
![tests and formatting](https://github.com/abdolence/firestore-rs/workflows/tests%20&%20formatting/badge.svg)
![security audit](https://github.com/abdolence/firestore-rs/workflows/security%20audit/badge.svg)

# Firestore for Rust

Library provides a simple API for Google Firestore based on the official gRPC API:

- Fluent high-level and strongly typed API, the only public API of this library;
- Create or update documents using Rust structures and Serde;
- Support for:
    - Querying/streaming docs/objects;
    - Listing documents/objects (`stream_all` follows the page tokens for you);
    - Listening changes from Firestore: targets can be added and removed while the listener runs, and an optional idle timeout reconnects a silent stream;
    - Transactions;
    - Aggregated queries: count, sum, avg;
    - Atomic batch writes without a transaction;
    - Streaming batch writes with automatic throttling to stay under the Firestore write rate limits;
    - K-nearest neighbour (KNN) vector search with Euclidean, Cosine and Dot Product measures;
    - Query cursors and partition queries;
    - Collection group queries and listing collection IDs;
    - Server side document transforms: increment, array append/remove, server timestamp;
    - Update/delete preconditions;
    - Consistency selectors to read at a given time or inside a transaction;
    - Explaining queries: Core queries on the Standard edition, pipelines and SQL on the Enterprise edition;
    - Request tags to attribute Firestore usage;
    - Opt-in request timeouts;
- On the Enterprise edition of Firestore:
    - Pipelines: filters, projections, aggregations, joins and subqueries, unions, nearest neighbours and writes;
    - Full-text and geospatial search in pipelines;
    - SQL statements in the BigQuery dialect, translated into pipelines, behind an opt-in `sql` feature;
    - Unique, dense and one-field indexes, and text and geo search indexes, through index management;
- Full async based on Tokio runtime;
- Macros that help you use your structure fields as Firestore field paths;
- Implements own Serde serializer to Firestore protobuf values;
- Support for multiple database IDs;
- Support for extended datatypes:
    - Firestore timestamp as a `FirestoreTimestamp` type or with `#[serde(with)]` attributes (based on [jiff](https://github.com/BurntSushi/jiff));
    - Lat/Lng;
    - References;
    - Explicit nulls;
- Caching support for collections and documents, for Core reads and for pipeline and SQL reads:
    - In-memory cache;
    - Persistent cache;
- Declarative index management behind an opt-in `admin` feature: composite indexes (including
  one-field, unique and sparse ones), vector indexes, text and geo search indexes, single-field
  overrides and TTL policy, previewed with `.plan()` and applied with `.sync()` on both editions,
  each with the index kinds it supports;
- Bulk delete behind the same `admin` feature: removes every document in named collection groups,
  at any depth across the whole database, in the background;
- Listing the databases of a project with the edition, type and location of each, behind the same `admin`
  feature;
- Converting values and documents to JSON and back behind an opt-in `json-conversion` feature: a lossless form
  for export and import, and a plain form for display;
- Works with the Firestore emulator through `FIRESTORE_EMULATOR_HOST`, no credentials needed;
- Google client based on [gcloud-sdk library](https://github.com/abdolence/gcloud-sdk-rs)
  that automatically detects GCE environment or application default accounts for local development;

## Documentation

Please follow to the official website: <https://firestore-rust.abdolence.dev>.
[Standard and Enterprise editions](https://firestore-rust.abdolence.dev/editions.html) lists what
each edition of Firestore runs.

Upgrading from an older version? See the [migration guide](MIGRATION.md).

## Quick start

Cargo.toml:

```toml
[dependencies]
firestore = "0.72"
```

```rust,no_run
use firestore::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize)]
struct MyTestStructure {
    some_id: FirestoreDocumentId,
    some_string: String,
    some_num: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let db = FirestoreDb::new("my-project-id").await?;

    const TEST_COLLECTION_NAME: FirestoreCollectionId =
        FirestoreCollectionId::from_static("test");

    let my_struct = MyTestStructure {
        some_id: FirestoreDocumentId::from_static("test-1"),
        some_string: "Test".to_string(),
        some_num: 42,
    };

    // Create
    let object_returned: MyTestStructure = db.fluent()
        .insert()
        .into(TEST_COLLECTION_NAME)
        .document_id(&my_struct.some_id)
        .object(&my_struct)
        .execute()
        .await?;

    // Update or create
    // (Firestore supports creating documents with update if you provide the document ID).
    let object_updated: MyTestStructure = db.fluent()
        .update()
        .fields(paths!(MyTestStructure::{some_num, some_string}))
        .in_col(TEST_COLLECTION_NAME)
        .document_id(&my_struct.some_id)
        .object(&MyTestStructure {
            some_num: my_struct.some_num + 1,
            some_string: "updated-value".to_string(),
            ..my_struct.clone()
        })
        .execute()
        .await?;

    // Get object by id
    let find_it_again: Option<MyTestStructure> = db.fluent()
        .select()
        .by_id_in(TEST_COLLECTION_NAME)
        .obj()
        .one(&my_struct.some_id)
        .await?;

    // Query
    let as_vec: Vec<MyTestStructure> = db.fluent()
        .select()
        .fields(paths!(MyTestStructure::{some_id, some_num, some_string}))
        .from(TEST_COLLECTION_NAME)
        .filter(|q| {
            q.for_all([
                q.field(path!(MyTestStructure::some_num)).is_not_null(),
                q.field(path!(MyTestStructure::some_string)).eq("Test"),
            ])
        })
        .order(|o| o.fields([o.field(path!(MyTestStructure::some_num)).desc()]))
        .obj()
        .query()
        .await?;

    // Delete data
    db.fluent()
        .delete()
        .from(TEST_COLLECTION_NAME)
        .document_id(&my_struct.some_id)
        .execute()
        .await?;

    println!("{object_returned:?} {object_updated:?} {find_it_again:?} {as_vec:?}");

    Ok(())
}
```

If you see `no process-level CryptoProvider available`, see
[Crypto provider error](https://firestore-rust.abdolence.dev/getting-started.html#crypto-provider-error).

## Examples

All examples available in the [examples](examples) directory.

To run an example with environment variables:

```bash
PROJECT_ID=<your-google-project-id> cargo run --example crud
```

## Google authentication

Looks for credentials in the following places, preferring the first location found:

- A JSON file whose path is specified by the GOOGLE_APPLICATION_CREDENTIALS environment variable.
- A JSON file in a location known to the gcloud command-line tool using `gcloud auth application-default login`.
- On Google Compute Engine, it fetches credentials from the metadata server.

For local development don't confuse `gcloud auth login` with `gcloud auth application-default login`,
since the first authorize only `gcloud` tool to access the Cloud Platform.
See [Google authentication](https://firestore-rust.abdolence.dev/auth.html) for the details.

Other credentials go through `FirestoreDb::with_options_auth`, which takes the `google-cloud-auth` credentials
gcloud-sdk re-exports, or a `GoogleAuthHeaders`. The library re-exports gcloud-sdk as `firestore::gcloud_sdk`,
so these types need no gcloud-sdk dependency of your own.
See [Client instance and lifecycle](https://firestore-rust.abdolence.dev/client.html) for the examples.

## Command line tool

[fsq](https://github.com/abdolence/firestore-cli-rs) is a command line client for Firestore built on this library: a SQL
REPL (an interactive prompt) with results as tables and query plans, index management from a
`firestore.indexes.json` file, export and import of documents as JSON lines, and output for scripts.

![fsq demo](https://raw.githubusercontent.com/abdolence/firestore-cli-rs/master/media/fsq-demo.webp)

On macOS, Linux and FreeBSD:

```bash
curl -fsSL https://raw.githubusercontent.com/abdolence/firestore-cli-rs/master/install.sh | sh
```

On Windows (PowerShell):

```powershell
irm https://raw.githubusercontent.com/abdolence/firestore-cli-rs/master/install.ps1 | iex
```

See [Command line tool](https://firestore-rust.abdolence.dev/cli.html) for the details.

## Performance

A smoke test against the official Google client libraries for Go, Node.js, Python and Java. Each cell is the median, then
the value that 95% of the runs reach or beat: the 95th percentile of the time, as a latency or as documents per second.

Documents per second, higher is better:

| | firestore-rs | Go | Node.js | Python | Java |
|---|---|---|---|---|---|
| Pipeline, 5,000 documents | 65,007 / 48,233 | 66,074 / 49,065 | 55,359 / 45,501 | 24,901 / 23,683 | 68,646 / 49,012 |
| Query, 5,000 documents | 47,968 / 38,068 | 47,343 / 38,638 | 44,285 / 36,300 | 8,657 / 7,990 | 39,872 / 30,563 |
| Batch get, 500 documents | 20,178 / 16,395 | 19,498 / 16,702 | 17,267 / 14,991 | 7,272 / 6,710 | 17,339 / 13,945 |
| Atomic batch write, 500 documents | 3,626 / 2,951 | 3,906 / 3,001 | 3,600 / 2,849 | 2,780 / 2,331 | 3,937 / 3,059 |
| Single gets, 50 at a time | 1,540 / 1,297 | 1,521 / 1,313 | 1,467 / 1,250 | 1,487 / 1,277 | 1,513 / 1,293 |
| Single sets, 50 at a time | 1,510 / 1,283 | 1,507 / 1,278 | 1,454 / 1,251 | 1,435 / 1,272 | 1,508 / 1,324 |

Latency of one call at a time, and the resources of the whole test, lower is better:

| | firestore-rs | Go | Node.js | Python | Java |
|---|---|---|---|---|---|
| Get one document | 5.1 / 6.3 ms | 5.0 / 6.2 ms | 6.5 / 7.7 ms | 5.4 / 6.6 ms | 5.1 / 6.7 ms |
| Set one document | 11.0 / 16.7 ms | 11.0 / 16.6 ms | 10.8 / 16.3 ms | 10.7 / 13.4 ms | 10.7 / 16.0 ms |
| CPU time, median | 1.62 s | 2.40 s | 4.40 s | 9.66 s | 8.55 s |
| Peak memory, median | 19 MB | 45 MB | 305 MB | 107 MB | 347 MB |

The medians of firestore-rs are within 8% of the Go client in every row of the first table, and the library uses the
least CPU and memory of the five.

- Measured on 2026-12-28 on a `c4-standard-4` VM (4 vCPU, Debian 13) in `europe-north2`, against an Enterprise edition
  database in the same region. The latency of an application depends mostly on the distance to its database.
- 20 processes per client in shuffled order, each with 5 timed runs of every row after a warm-up: 100 runs per cell of the
  first table, 4,000 single gets and 2,000 single sets per client in the second.
- Versions: firestore-rs 0.72.0, Go 1.30.0, Node.js 9.4.1, Python 2.34.3, Java 3.56.0.

## How this library is tested

There are integration tests in the tests directory that runs for every commit against the real
Firestore instance allocated for testing purposes. Be aware not to introduce huge document reads/updates
and collection isolation from other tests.

## Licence

Apache Software License (ASL)

## Author

Abdulla Abdurakhmanov
