# Vector indexes

A `.vector(dimension)` field makes a vector index, which a Core
[vector search](../vector-search.md) needs on a Standard edition database. The dimension is the one
every indexed vector in the field must have. A vector field must be the last field of the index it
belongs to, and ordered fields can come before it:

```rust,no_run
# use firestore::*;
# async fn example(db: FirestoreDb) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
db.fluent()
    .indexes()
    .collection_group("articles")
    .composite(|i| {
        i.indexes([
            i.index([i.field("embedding").vector(768)]),
            i.index([i.field("category").asc(), i.field("embedding").vector(768)]),
        ])
    })
    .sync()
    .await?;
# Ok(())
# }
```

A vector index cannot be forced on a pipeline, and the pipeline `find_nearest` stage does not use
it, see [Query plans and cost](../editions/query-plans.md#known-table-scans).

## On the Enterprise edition

A Core vector query runs on an Enterprise edition database without a vector index, and a vector
index can still be created there. Whether a Core query uses it cannot be seen, since Core
`.explain()` is rejected on Enterprise, see
[Vector search](../vector-search.md#on-the-enterprise-edition).
