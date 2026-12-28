# Batch writes

The library supports batch writes for writing many documents without a [transaction](./transactions.md). There are
three batch writers:

- `db.create_atomic_batch_writer()`: one Firestore `Commit` request per batch, for writes that must be applied
  together or not at all;
- `db.create_simple_batch_writer()`: one Firestore `BatchWrite` request per batch, the right default for occasional or
  moderate-sized batches of independent writes. A batch is not atomic: each write succeeds or fails on its own;
- `db.create_streaming_batch_writer()`: one long-lived `Write` stream for many batches sent back-to-back, throttled to
  stay under Firestore's per-stream write rate limit. The writes of one batch are applied together. A failed write
  fails its batch and ends the stream, and the batches sent before it stay applied.

Use a transaction when the values to write depend on documents that are read first.

## The atomic writer

```rust,no_run
# use firestore::*;
# use serde::{Deserialize, Serialize};
# #[derive(Debug, Clone, Deserialize, Serialize)]
# struct Account { balance: i64 }
# #[derive(Debug, Clone, Deserialize, Serialize)]
# struct Transfer { amount: i64 }
# async fn example(db: FirestoreDb) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
let batch_writer = db.create_atomic_batch_writer().await?;
let mut batch = batch_writer.new_batch();

db.fluent()
    .insert()
    .into("transfers")
    .document_id("transfer-1")
    .object(&Transfer { amount: 10 })
    .add_to_batch(&mut batch)?;
db.fluent()
    .update()
    .in_col("accounts")
    .document_id("alice")
    .transforms(|t| t.fields([t.field(path!(Account::balance)).increment(-10)]))
    .only_transform()
    .add_to_batch(&mut batch)?;
db.fluent()
    .update()
    .in_col("accounts")
    .document_id("bob")
    .transforms(|t| t.fields([t.field(path!(Account::balance)).increment(10)]))
    .only_transform()
    .add_to_batch(&mut batch)?;

let response = batch.write().await?;
println!("{:?}", response.commit_time);
# Ok(())
# }
```

`write()` sends the batch as one `Commit` request outside a transaction. Firestore applies the writes in the order
they were queued, and either all of them or none. Several writes can target one document. Queue a write that carries a
precondition before the other writes to that document: after them Firestore can refuse the batch with
`INVALID_ARGUMENT`, for example a create after an update, or an `Exists(true)` update after a delete.

Nothing is read or locked first. A write that depends on the current state of a document carries a
[write precondition](./preconditions.md), and a failed precondition fails the whole batch:

- a create of a document that exists returns `DataConflictError`;
- an `Exists(true)` update of a missing document returns `DataNotFoundError`;
- an `UpdateTime` precondition that no longer matches returns `DatabaseError` with the code `FailedPrecondition`.

The response is a `FirestoreAtomicBatchWriteResponse` with `write_results`, one for each write in order, and
`commit_time`. A batch has one outcome, so there are no per-write statuses.

The request retries transient failures with exponential backoff;
`FirestoreAtomicBatchWriteOptions::retry_max_elapsed_time` bounds how long, 60 seconds by default; set it through
`db.create_atomic_batch_writer_with_options(...)`, to `None` for no limit, or to zero to send each batch once.

Be aware that a retry sends the whole batch again, and that a commit whose reply was lost may already be applied:

- an `increment` can then be counted twice;
- where the first attempt made a precondition false, as it does for a create, the second attempt fails as a whole and
  applies nothing. The caller receives the error, such as `DataConflictError`, although the batch was applied.

Full example available [here](https://github.com/abdolence/firestore-rs/blob/master/examples/batch-write-atomic.rs).

## The simple writer

```rust,no_run
# use firestore::*;
# use serde::{Deserialize, Serialize};
# #[derive(Debug, Clone, Deserialize, Serialize)]
# struct MyTestStructure {
#     some_id: String,
#     some_string: String,
# }
# const TEST_COLLECTION_NAME: &str = "test";
# async fn example(db: FirestoreDb) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
let batch_writer = db.create_simple_batch_writer().await?;

let mut current_batch = batch_writer.new_batch();

for idx in 0..500 {
    let my_struct = MyTestStructure {
        some_id: format!("test-{idx}"),
        some_string: "Test".to_string(),
    };

    db.fluent()
        .update()
        .in_col(TEST_COLLECTION_NAME)
        .document_id(&my_struct.some_id)
        .object(&my_struct)
        .add_to_batch(&mut current_batch)?;

    if idx % 100 == 0 {
        let response = current_batch.write().await?;
        current_batch = batch_writer.new_batch();
        println!("{response:?}");
    }
}
# Ok(())
# }
```

`write()` returns a `FirestoreBatchWriteResponse` with `write_results` and `statuses` for each
queued write, in order, plus a `commit_time`. One failing write does not stop the rest from being
reported. The request retries transient failures with exponential backoff;
`FirestoreSimpleBatchWriteOptions::retry_max_elapsed_time` bounds how long, 60 seconds by
default; set it through `db.create_simple_batch_writer_with_options(...)`, or to `None` for no limit.

Full example available [here](https://github.com/abdolence/firestore-rs/blob/master/examples/batch-write-simple.rs).

## The streaming writer

```rust,no_run
# use firestore::*;
# use futures::TryStreamExt;
# use serde::{Deserialize, Serialize};
# #[derive(Debug, Clone, Deserialize, Serialize)]
# struct MyTestStructure {
#     some_id: String,
#     some_string: String,
# }
# const TEST_COLLECTION_NAME: &str = "test";
# async fn example(db: FirestoreDb) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
let (batch_writer, mut batch_results_reader) = db.create_streaming_batch_writer().await?;

let response_thread = tokio::spawn(async move {
    while let Ok(Some(response)) = batch_results_reader.try_next().await {
        println!("{response:?}");
    }
});

let mut current_batch = batch_writer.new_batch();
for idx in 0..10000 {
    let my_struct = MyTestStructure {
        some_id: format!("test-{idx}"),
        some_string: "Test".to_string(),
    };

    db.fluent()
        .update()
        .in_col(TEST_COLLECTION_NAME)
        .document_id(&my_struct.some_id)
        .object(&my_struct)
        .add_to_batch(&mut current_batch)?;

    if idx % 100 == 0 {
        current_batch.write().await?;
        current_batch = batch_writer.new_batch();
    }
}

batch_writer.finish().await;
let _ = tokio::join!(response_thread);
# Ok(())
# }
```

The response stream yields one `FirestoreBatchWriteResponse` per batch, in send order, with
`position` as the batch's sequence number in the stream. `statuses` is always empty on this
writer; Firestore's `Write` RPC does not report per-write status the way `BatchWrite` does. A
write failure fails the whole stream instead, surfacing as an `Err` on the response stream and
ending it.

Consume the response stream, for example from a spawned task as above, before calling `finish()`,
or it blocks forever waiting for responses nobody reads. Be aware not to just drop the writer
instead of calling `finish()`; that only logs a warning and leaves its background task running.

`options.throttle_batch_duration` paces how often batches go out over the stream, 500ms by
default. See [request tags](./request-tags.md) for attaching request tags through
`options.request_options` on any of the writers.

Full example available [here](https://github.com/abdolence/firestore-rs/blob/master/examples/batch-write-streaming.rs).

## Adding writes to a batch

`update()` and `delete()` both have `add_to_batch(&mut batch)`, the same as
`add_to_transaction(&mut transaction)` on a [transaction](./transactions.md). See
[document transformations](./document-transformations.md) for `.transforms(...)`.

`insert()` has `add_to_batch` too. It returns the ID of the new document, the one given with
`.document_id(..)` or one generated by the library, 20 random letters and digits as in Firestore's
own clients. `return_only_fields` does not apply, since a batch returns no documents.

A create fails when a document with that ID exists. On the atomic writer the whole batch fails with
`DataConflictError`. On the simple writer that one write gets the status code 6, `ALREADY_EXISTS`, in
`statuses`, and the others are applied. On the streaming writer it ends the response stream with
`DataConflictError`, and the writes of that request are not applied. The simple writer sends a batch
again after `UNAVAILABLE` or after its own request timeout, see
[request timeouts](./request-timeouts.md#retries). A create that the first attempt applied then comes
back as `ALREADY_EXISTS` in `statuses`, although the document was created.

For writes the fluent builders do not cover, queue them directly on `FirestoreBatch`:
`update_object`, `create_object`, `delete_by_id` and `transform`, plus `_at` variants for an
explicit parent path. Each takes an optional [write precondition](./preconditions.md), except
`create_object`, which always requires that the document does not exist. A failed precondition fails
the whole batch on the atomic writer, just that one write on the simple writer, and the whole stream
on the streaming writer.

## On the Enterprise edition

An Enterprise edition database can hold unique indexes, which refuse a write that would give two
documents the same entry. The atomic writer returns `DataConflictError` and applies none of the
batch. The simple writer reports a refused write as the status code 6, `ALREADY_EXISTS`, in
`statuses`, and the streaming writer ends its response stream with `DataConflictError`, see
[Unique indexes](./index-management/unique.md).
