# Single-field indexes

A Standard edition database indexes every field on its own and takes
[overrides](#single-field-overrides-standard-edition) of that. An Enterprise edition database
indexes a single field only [when a statement declares it](#on-the-enterprise-edition).

## Single-field overrides (Standard edition)

A Standard edition database indexes every field on its own automatically. `.field_overrides()`
builds single-field overrides of that: `.exempt()` removes a field from automatic single-field
indexing entirely, and `.indexes([...])` replaces it with exactly the indexes listed. An
Enterprise edition database has no automatic indexes to override, see
[On the Enterprise edition](#on-the-enterprise-edition).

### Indexing only chosen fields

`f.all_fields()` targets Firestore's special `*` field path, scoped to the owned collection group.
Combined with `.exempt()`, it excludes every field in the group from automatic single-field
indexing; list the fields you do want indexed by name alongside it:

```rust,no_run
# use firestore::*;
# async fn example(db: FirestoreDb) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
db.fluent()
    .indexes()
    .collection_group("orders")
    .field_overrides(|f| {
        f.fields([
            f.all_fields().exempt(),
            f.field("customer_id").indexes([f.ascending()]),
            f.field("status").indexes([f.ascending(), f.descending()]),
        ])
    })
    .sync()
    .await?;
# Ok(())
# }
```

A named field declared alongside `all_fields()` wins for that field, since it is more specific:
this is how "everything except these fields" is expressed. Composite indexes are unaffected by
`all_fields()`.

There is no database-wide equivalent. A collection-group statement never reaches the
`__default__` group's own `*` field, so a default applied across every collection group at once is
deliberately out of reach from this API.

### A field override replaces the whole automatic set

Declaring only `.array_contains()` on a field Firestore would otherwise also index for equality
and ordering removes that automatic support: Firestore does not merge an override with its
defaults, and neither does `firestore.indexes.json`. `.indexes([...])` always takes the whole set
to maintain for a field, never one index to add to what is already there. An empty list, or
`.exempt()` (the same thing), excludes the field from single-field indexing entirely.

## On the Enterprise edition

An Enterprise edition database builds no index on its own: there are no automatic single-field
indexes, so every index a query needs is one the statement declares. Then:

- a composite index of one field is how a single field is indexed. Firestore accepts one there,
  ordered, `.array_contains()` or `__name__`, while a Standard edition database refuses it, see
  [Composite indexes](./composite.md);
- `.field_overrides()` has nothing to override. An `.exempt()` is never planned, since Firestore
  stores nothing for it. Firestore refuses an override that lists indexes.

Full example available [here](https://github.com/abdolence/firestore-rs/blob/master/examples/index-whitelist.rs).
