use firestore::errors::FirestoreError;
use firestore::*;
use serde::{Deserialize, Serialize};

pub fn config_env_var(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|e| format!("{name}: {e}"))
}

const ACCOUNTS_COLLECTION_NAME: &str = "test-batch-write-atomic-accounts";
const TRANSFERS_COLLECTION_NAME: &str = "test-batch-write-atomic-transfers";
const TRANSFER_ID: &str = "transfer-1";

#[derive(Debug, Clone, Deserialize, Serialize)]
struct Account {
    balance: i64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct Transfer {
    from: String,
    to: String,
    amount: i64,
}

/// Queues the record of `transfer` and the two balance changes it stands for.
///
/// The record is a create, so a batch holding it applies once: sent again, it fails as a whole
/// and moves nothing.
fn queue_transfer(
    db: &FirestoreDb,
    batch: &mut FirestoreBatch<'_, FirestoreAtomicBatchWriter>,
    transfer: &Transfer,
) -> FirestoreResult<()> {
    db.fluent()
        .insert()
        .into(TRANSFERS_COLLECTION_NAME)
        .document_id(TRANSFER_ID)
        .object(transfer)
        .add_to_batch(batch)?;

    for (account, change) in [
        (&transfer.from, -transfer.amount),
        (&transfer.to, transfer.amount),
    ] {
        db.fluent()
            .update()
            .in_col(ACCOUNTS_COLLECTION_NAME)
            .document_id(account)
            .transforms(|t| t.fields([t.field(path!(Account::balance)).increment(change)]))
            .only_transform()
            .add_to_batch(batch)?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("firestore=debug")
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;

    let db = FirestoreDb::new(&config_env_var("PROJECT_ID")?).await?;

    let batch_writer = db.create_atomic_batch_writer().await?;

    println!("Populating the test collections");
    let mut setup_batch = batch_writer.new_batch();
    for (account, balance) in [("alice", 100), ("bob", 0)] {
        db.fluent()
            .update()
            .in_col(ACCOUNTS_COLLECTION_NAME)
            .document_id(account)
            .object(&Account { balance })
            .add_to_batch(&mut setup_batch)?;
    }
    db.fluent()
        .delete()
        .from(TRANSFERS_COLLECTION_NAME)
        .document_id(TRANSFER_ID)
        .add_to_batch(&mut setup_batch)?;
    setup_batch.write().await?;

    let transfer = Transfer {
        from: "alice".to_string(),
        to: "bob".to_string(),
        amount: 10,
    };

    let mut batch = batch_writer.new_batch();
    queue_transfer(&db, &mut batch, &transfer)?;
    let response = batch.write().await?;
    println!("Transferred: {response:?}");

    let mut repeated_batch = batch_writer.new_batch();
    queue_transfer(&db, &mut repeated_batch, &transfer)?;
    match repeated_batch.write().await {
        Err(FirestoreError::DataConflictError(_)) => {
            println!("The transfer was applied before, nothing changed")
        }
        Err(err) => return Err(err.into()),
        Ok(response) => println!("Transferred again: {response:?}"),
    }

    for account in ["alice", "bob"] {
        let stored: Option<Account> = db
            .fluent()
            .select()
            .by_id_in(ACCOUNTS_COLLECTION_NAME)
            .obj()
            .one(account)
            .await?;
        println!("{account}: {stored:?}");
    }

    Ok(())
}
