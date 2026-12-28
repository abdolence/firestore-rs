# Unique indexes

A unique index refuses a write that would give two documents the same entry in it. Only an
Enterprise edition database takes one. A Standard edition database answers `.unique()` and
`CREATE UNIQUE INDEX` with `INVALID_ARGUMENT`, "Unique index is only supported in the Enterprise
database.", whatever the fields and density; it arrives as `DatabaseError`. The only value a
Standard edition database keeps unique is the document name. The Firestore emulator of either
edition serves no Admin API, answers the create with `UNIMPLEMENTED` and holds no unique index.

```rust,no_run
# use firestore::*;
# async fn example(db: FirestoreDb) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
db.fluent()
    .indexes()
    .collection_group("users")
    .composite(|i| {
        i.indexes([i.index([i.field("email").asc(), i.field("tenant").asc()]).unique()])
    })
    .sync()
    .await?;
# Ok(())
# }
```

The SQL form is `CREATE UNIQUE INDEX ON users (email, tenant)`, see
[CREATE INDEX](../sql/indexes.md#create-index). A single index can also be created without a
declaration, see [One index at a time](../index-management.md#one-index-at-a-time).

## Fields and scope

- an index takes one field or more. With several, the combination of their values is unique:
  `[email, tenant]` accepts `("a", "t1")` and `("a", "t2")`, and `("b", "t1")`, and refuses a
  second `("a", "t1")`. Repeating the value of one field is never refused on its own;
- an index over a collection checks the documents of that collection. A collection with the same
  ID under another parent document is not checked. `.all_descendants()` makes the index check every
  collection with that ID, whatever its parent;
- rewriting a document with the values it already has is not refused, and deleting a document
  frees its values.

## Documents that lack a field

What a document that lacks an indexed field does depends on the [density](./density.md) of the
index:

- `Dense`, the default: every document has an entry, with a missing field stored as unset, and
  unset equals unset. Two documents that both lack the field, or that lack the same field and
  match on the others, are refused. A field set to null equals a missing one;
- `SparseAny`: a document has an entry when it has at least one of the indexed fields. Two
  documents that lack the same field and match on the others are refused, as with `Dense`. Any
  number of documents that lack every field are accepted, and an index of one field also accepts
  any number of documents where that field is null;
- `SparseAll`: Firestore does not build a unique index with it, and answers `INVALID_ARGUMENT`,
  "Indexes with api scope ANY_API does not support SPARSE_ALL density on enterprise database.".

## A refused write

Firestore answers a refused write with `ALREADY_EXISTS`, "Duplicate values are found for unique
index.", the code it uses for a document that already exists. The library returns it as
`DataConflictError`, and what the caller sees depends on the write:

- a Core `insert` and `update`, a transaction commit, and an SQL or pipeline write fail with
  `DataConflictError`;
- the atomic [batch writer](../batch-writes.md#the-atomic-writer) returns `DataConflictError` from
  `write()`, and none of the batch applies;
- the simple [batch writer](../batch-writes.md) returns `Ok` from `write()`. The refused write
  has the status code 6, `ALREADY_EXISTS`, in `statuses`, and the other writes of the batch apply;
- the streaming batch writer returns `Ok` from `write()`, and the response stream ends with
  `DataConflictError`, the write not applied;
- `INSERT .. ON CONFLICT` matches a stored document by its name only. A row that gives another
  document the same value in a unique index fails whether the action is `DO UPDATE` or
  `DO NOTHING`, see [ON CONFLICT](../sql/writes.md#on-conflict).

## Building and dropping

- a build over documents that already hold the same entry fails with `INVALID_ARGUMENT`, "create
  index .. failed: Duplicate values are found for unique index.", as `DatabaseError`, and the
  index stays listed in the state `NEEDS_REPAIR`. A create of the same definition fails with
  `ALREADY_EXISTS` while it is listed. Remove the duplicates, delete the index and create it
  again;
- a delete takes effect at once, but Firestore keeps refusing the writes that the index refused
  for a short while after it. Send the write again.
