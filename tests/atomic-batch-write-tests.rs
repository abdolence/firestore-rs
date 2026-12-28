use crate::common::{delete_documents, setup, unique_name};
use firestore::errors::FirestoreError;
use firestore::*;
use serde::{Deserialize, Serialize};

mod common;

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
struct Account {
    owner: String,
    balance: i64,
}

impl Account {
    fn new(owner: &str, balance: i64) -> Self {
        Self {
            owner: owner.to_string(),
            balance,
        }
    }
}

async fn read_account(
    db: &FirestoreDb,
    collection: &str,
    document_id: &str,
) -> FirestoreResult<Option<Account>> {
    db.fluent()
        .select()
        .by_id_in(collection)
        .obj()
        .one(document_id)
        .await
}

#[tokio::test]
async fn atomic_batch_applies_every_write_or_none(
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let db = setup().await?;
    let collection = unique_name("integration-test-atomic-batch");
    let writer = db.create_atomic_batch_writer().await?;

    let mut seed = writer.new_batch();
    seed.update_object(
        &collection,
        "alice",
        &Account::new("Alice", 100),
        None,
        None,
        vec![],
    )?
    .update_object(
        &collection,
        "carol",
        &Account::new("Carol", 7),
        None,
        None,
        vec![],
    )?
    .update_object(
        &collection,
        "closed",
        &Account::new("Closed", 0),
        None,
        None,
        vec![],
    )?;
    seed.write().await?;

    // The create of an existing document is queued last, so a batch that was not atomic would
    // apply the three writes before it.
    let mut refused = writer.new_batch();
    db.fluent()
        .update()
        .in_col(&collection)
        .document_id("alice")
        .object(&Account::new("Alice", 0))
        .add_to_batch(&mut refused)?;
    db.fluent()
        .delete()
        .from(&collection)
        .document_id("closed")
        .add_to_batch(&mut refused)?;
    db.fluent()
        .insert()
        .into(&collection)
        .document_id("bob")
        .object(&Account::new("Bob", 50))
        .add_to_batch(&mut refused)?;
    db.fluent()
        .insert()
        .into(&collection)
        .document_id("carol")
        .object(&Account::new("Carol", 1))
        .add_to_batch(&mut refused)?;
    let error = refused.write().await.unwrap_err();

    assert!(
        matches!(error, FirestoreError::DataConflictError(_)),
        "expected a DataConflictError, got {error:?}"
    );
    assert_eq!(
        read_account(&db, &collection, "alice").await?,
        Some(Account::new("Alice", 100))
    );
    assert_eq!(
        read_account(&db, &collection, "closed").await?,
        Some(Account::new("Closed", 0))
    );
    assert_eq!(read_account(&db, &collection, "bob").await?, None);
    assert_eq!(
        read_account(&db, &collection, "carol").await?,
        Some(Account::new("Carol", 7))
    );

    // Two of the writes are to one document, and apply in the order they were queued.
    let mut accepted = writer.new_batch();
    db.fluent()
        .update()
        .in_col(&collection)
        .document_id("alice")
        .object(&Account::new("Alice", 40))
        .add_to_batch(&mut accepted)?;
    db.fluent()
        .update()
        .in_col(&collection)
        .document_id("alice")
        .transforms(|t| t.fields([t.field(path!(Account::balance)).increment(2)]))
        .only_transform()
        .add_to_batch(&mut accepted)?;
    db.fluent()
        .delete()
        .from(&collection)
        .document_id("closed")
        .add_to_batch(&mut accepted)?;
    db.fluent()
        .insert()
        .into(&collection)
        .document_id("bob")
        .object(&Account::new("Bob", 50))
        .add_to_batch(&mut accepted)?;
    let response = accepted.write().await?;

    assert_eq!(response.write_results.len(), 4);
    assert!(response.commit_time.is_some());
    assert_eq!(
        read_account(&db, &collection, "alice").await?,
        Some(Account::new("Alice", 42))
    );
    assert_eq!(read_account(&db, &collection, "closed").await?, None);
    assert_eq!(
        read_account(&db, &collection, "bob").await?,
        Some(Account::new("Bob", 50))
    );

    delete_documents(&db, &collection, &["alice", "bob", "carol"]).await?;
    Ok(())
}
