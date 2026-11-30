# TTL policy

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
