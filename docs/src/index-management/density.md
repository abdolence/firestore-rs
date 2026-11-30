# Index density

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

A declaration on an Enterprise edition database sets the density of an index with
`.density(..)`, beside a [unique](./unique.md) index and a [TTL policy](./ttl.md):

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
