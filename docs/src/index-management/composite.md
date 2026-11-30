# Composite indexes

`.composite()` builds the composite indexes of the collection group a statement owns, see
[Index management](../index-management.md) for the statement itself. Order a field with
`.asc()`/`.desc()`, or mark it `.array_contains()`, and chain `.all_descendants()` onto the whole
index for a collection-group index rather than a single collection.

```rust,no_run
# use firestore::*;
# #[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
# struct Order {
#     customer_id: String,
#     placed_at: FirestoreTimestamp,
#     tags: Vec<String>,
# }
# async fn example(db: FirestoreDb) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
db.fluent()
    .indexes()
    .collection_group("orders")
    .composite(|i| {
        i.indexes([
            i.index([
                i.field(path!(Order::customer_id)).asc(),
                i.field(path!(Order::placed_at)).desc(),
            ]),
            i.index([
                i.field(path!(Order::tags)).array_contains(),
                i.field(path!(Order::placed_at)).desc(),
            ])
            .all_descendants(),
        ])
    })
    .sync()
    .await?;
# Ok(())
# }
```

On a Standard edition database Firestore takes a composite index of at least two fields, unless it
is a single [vector](./vector.md) field on its own; an Enterprise edition database takes an index of
one field, see [Single-field indexes](./single-field.md#on-the-enterprise-edition). Firestore answers
`INVALID_ARGUMENT` to an index it refuses, and `.plan()` and `.sync()` send it as declared. An index
holds at most one `.array_contains()` field, which `.plan()` and `.sync()` check before anything is
written, see [Declaring a collection group's indexes](../index-management.md#declaring-a-collection-groups-indexes).

## `__name__` handling

On a Standard edition database, a composite index declared without `__name__` matches a listed
index that has it where Firestore puts it: last in an ordinary index, or directly before the
vector field in a vector index. The direction of that `__name__` does not matter for the match. A
`__name__` anywhere else makes the listed index a different one. Declare `__name__` yourself only
when a query needs a specific direction; an explicit declaration then matches only a listed index
with exactly the same fields, `__name__` included.

An Enterprise edition database appends no `__name__`, so there a declaration matches only a
listed index with exactly its fields: `[a, b]` and `[a, b, __name__]` are two different indexes,
and a statement can declare both.

Full example available [here](https://github.com/abdolence/firestore-rs/blob/master/examples/index-management.rs).
