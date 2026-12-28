# Firestore for Rust

Library provides a simple API for Google Firestore based on the official gRPC API:

- Fluent high-level and strongly typed API, the only public API of this library;
- Create or update documents using Rust structures and Serde;
- Support for:
    - Querying/streaming docs/objects;
    - Listing documents/objects (`stream_all` follows the page tokens for you);
    - [Listening changes](./listening-changes.md) from Firestore: targets can be added and removed while the listener runs, and an optional idle timeout reconnects a silent stream;
    - [Transactions](./transactions.md);
    - [Aggregated queries](./aggregations.md): count, sum, avg;
    - Atomic [batch writes](./batch-writes.md#the-atomic-writer) without a transaction;
    - Streaming [batch writes](./batch-writes.md) with automatic throttling to stay under the Firestore write rate limits;
    - K-nearest neighbour (KNN) [vector search](./vector-search.md) with Euclidean, Cosine and Dot Product measures;
    - Query cursors and partition queries;
    - Collection group queries and listing collection IDs;
    - Server side [document transforms](./document-transformations.md): increment, array append/remove, server timestamp;
    - [Update/delete preconditions](./preconditions.md);
    - Consistency selectors to read at a given time or inside a transaction;
    - [Explaining queries](./editions/query-plans.md): Core queries on the Standard edition, pipelines and SQL on the Enterprise edition;
    - [Request tags](./request-tags.md) to attribute Firestore usage;
    - [Opt-in request timeouts](./request-timeouts.md);
- [On the Enterprise edition](./editions.md) of Firestore:
    - [Pipelines](./pipelines.md): filters, projections, [aggregations, joins and subqueries](./pipeline-aggregations-and-joins.md), unions, nearest neighbours and [writes](./pipeline-writes.md);
    - Full-text and geospatial [search in pipelines](./pipeline-search.md);
    - [SQL statements](./sql.md) in the BigQuery dialect, translated into pipelines, behind an opt-in `sql` feature;
    - Unique, dense and one-field indexes, and text and geo [search indexes](./index-management/search.md), through index management;
- Full async based on Tokio runtime;
- Macros that help you use your structure fields as Firestore field paths;
- Implements own Serde serializer to Firestore protobuf values;
- Support for multiple database IDs;
- Support for extended datatypes:
    - Firestore timestamp as a `FirestoreTimestamp` type or with `#[serde(with)]` attributes (based on [jiff](https://github.com/BurntSushi/jiff));
    - Lat/Lng;
    - References;
    - [Explicit nulls](./null-serialization.md);
- [Caching support](./caching.md) for collections and documents, for Core reads and for pipeline and SQL reads:
    - In-memory cache;
    - Persistent cache;
- [Declarative index management](./index-management.md) behind an opt-in `admin` feature:
  composite indexes (including one-field, unique and sparse ones), vector indexes, text and geo
  search indexes, single-field overrides and TTL policy, previewed with `.plan()` and applied with
  `.sync()` on both editions, each with the index kinds it supports;
- [Bulk delete](./bulk-delete.md) behind the same `admin` feature: removes every document in named
  collection groups, at any depth across the whole database, in the background;
- Works with the [Firestore emulator](./emulator.md) through `FIRESTORE_EMULATOR_HOST`, no credentials needed;
- Google client based on [gcloud-sdk library](https://github.com/abdolence/gcloud-sdk-rs)
  that automatically detects GCE environment or application default accounts for local development;
