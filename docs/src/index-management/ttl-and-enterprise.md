# TTL and the Enterprise edition

## TTL policy

`.ttl()` names the one field per collection group whose timestamp value enables document TTL
(time-to-live): Firestore deletes a document itself once the timestamp in that field has passed. It
works the same on both editions:

```rust,no_run
# use firestore::*;
# #[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
# struct Session { expires_at: FirestoreTimestamp }
# async fn example(db: FirestoreDb) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
db.fluent()
    .indexes()
    .collection_group("sessions")
    .ttl([path!(Session::expires_at)])
    .sync()
    .await?;
# Ok(())
# }
```

`.sync()` enables a declared TTL field that is not yet configured, and `.prune_undeclared()`
disables an undeclared one. Firestore allows only one TTL field per collection group. To move the
TTL to another field, declare the new field and set `.prune_undeclared()`;
[The order `.sync()` writes changes in](../index-management.md#the-order-sync-writes-changes-in)
describes how the move is applied, and when a second TTL field is refused.

## The Enterprise edition

An Enterprise edition database builds no index on its own: there are no automatic single-field
indexes, so every index a query needs is one the statement declares. `.plan()` and `.sync()` read
the database's edition once per call to match a declaration with a listed index, and send what the
statement declares. Firestore answers what it refuses with `INVALID_ARGUMENT`. On Enterprise:

- a composite index of one field is how a single field is indexed. Firestore accepts one there,
  ordered, `.array_contains()` or `__name__`, while a Standard edition database refuses it;
- `.field_overrides()` has nothing to override. An `.exempt()` is never planned, since Firestore
  stores nothing for it. Firestore refuses an override that lists indexes;
- `.ttl()` enables a TTL field as on Standard, and `.prune_undeclared()` disables an undeclared
  one the same way;
- Firestore appends no `__name__` field to an index, so `[a, b]` and `[a, b, __name__]` are two
  different indexes, and a statement can declare both;
- an index can be unique, refusing a write that would give two documents the same entry, and
  dense or sparse, holding an entry for every document or only for the ones that have the indexed
  fields. `.unique()` and `.density(..)` set these, as the sections after the example describe.

```rust,no_run
# use firestore::*;
# async fn example(db: FirestoreDb) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
db.fluent()
    .indexes()
    .collection_group("users")
    .composite(|i| {
        i.indexes([
            i.index([i.field("email").asc()]).unique(),
            i.index([i.field("country").asc()]),
            i.index([i.field("country").asc(), i.field("nickname").asc()])
                .density(FirestoreIndexDensity::SparseAny),
        ])
    })
    .ttl(["expires_at"])
    .sync()
    .await?;
# Ok(())
# }
```

Without an index that covers it, a Core query on Enterprise runs as a table scan, where Standard
fails with `FAILED_PRECONDITION`, see [Query plans and cost](../editions/query-plans.md#known-table-scans).

## Unique indexes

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
    .create()
    .collection_group("users")
    .index(|i| i.index([i.field("email").asc(), i.field("tenant").asc()]).unique())
    .execute()
    .await?;
# Ok(())
# }
```

The SQL form is `CREATE UNIQUE INDEX ON users (email, tenant)`, see
[CREATE INDEX](../sql/indexes.md#create-index).

### Fields and scope

- an index takes one field or more. With several, the combination of their values is unique:
  `[email, tenant]` accepts `("a", "t1")` and `("a", "t2")`, and `("b", "t1")`, and refuses a
  second `("a", "t1")`. Repeating the value of one field is never refused on its own;
- an index over a collection checks the documents of that collection. A collection with the same
  ID under another parent document is not checked. `.all_descendants()` makes the index check every
  collection with that ID, whatever its parent;
- rewriting a document with the values it already has is not refused, and deleting a document
  frees its values.

### Documents that lack a field

What a document that lacks an indexed field does depends on the [density](#density) of the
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

### A refused write

Firestore answers a refused write with `ALREADY_EXISTS`, "Duplicate values are found for unique
index.", the code it uses for a document that already exists. The library returns it as
`DataConflictError`, and what the caller sees depends on the write:

- a Core `insert` and `update`, a transaction commit, and an SQL or pipeline write fail with
  `DataConflictError`;
- the simple [batch writer](../batch-writes.md) returns `Ok` from `write()`. The refused write
  has the status code 6, `ALREADY_EXISTS`, in `statuses`, and the other writes of the batch apply;
- the streaming batch writer returns `Ok` from `write()`, and the response stream ends with
  `DataConflictError`, the write not applied;
- `INSERT .. ON CONFLICT` matches a stored document by its name only. A row that gives another
  document the same value in a unique index fails whether the action is `DO UPDATE` or
  `DO NOTHING`, see [ON CONFLICT](../sql/writes.md#on-conflict).

### Building and dropping

- a build over documents that already hold the same entry fails with `INVALID_ARGUMENT`, "create
  index .. failed: Duplicate values are found for unique index.", as `DatabaseError`, and the
  index stays listed in the state `NEEDS_REPAIR`. A create of the same definition fails with
  `ALREADY_EXISTS` while it is listed. Remove the duplicates, delete the index and create it
  again;
- a delete takes effect at once, but Firestore keeps refusing the writes that the index refused
  for a short while after it. Send the write again.

## Density

The *density* of an index says which documents it holds an entry for. A dense index holds one for
every document, with a missing field stored as unset; a sparse index leaves out the documents
that lack the indexed fields. Enterprise builds an index dense by default, and a text or geo
search index as `FirestoreIndexDensity::SparseAny`, an entry for each document that has at
least one of the fields. Standard builds every index as `SparseAll`, an entry only for a document
that has all of them. Firestore answers a density its edition does not build with
`INVALID_ARGUMENT`.

A declaration that sets a density matches only a listed index of that density. A declaration
without one matches a listed index over the same fields, scope and `unique` flag whatever its
density, and when several listed indexes match, the library treats it as it does any declaration
that matches several. Two indexes over the same fields are different indexes when one is unique
and the other is not.
