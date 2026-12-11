use firestore::*;
use serde::{Deserialize, Serialize};

pub fn config_env_var(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|e| format!("{name}: {e}"))
}

// Example structure to play with
#[derive(Debug, Clone, Deserialize, Serialize)]
struct MyTestStructure {
    some_id: String,
    some_string: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Logging with debug enabled
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("firestore=debug")
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;

    // Create an instance
    let db = FirestoreDb::new(&config_env_var("PROJECT_ID")?).await?;

    const TEST_COLLECTION_NAME: &str = "test";

    println!("Populating a test collection");
    let batch_writer = db.create_simple_batch_writer().await?;
    let mut current_batch = batch_writer.new_batch();

    for i in 0..10 {
        let my_struct = MyTestStructure {
            some_id: format!("test-{i}"),
            some_string: "Test".to_string(),
        };

        // Let's insert some data
        db.fluent()
            .update()
            .in_col(TEST_COLLECTION_NAME)
            .document_id(&my_struct.some_id)
            .object(&my_struct)
            .add_to_batch(&mut current_batch)?;
    }
    current_batch.write().await?;

    println!("Transaction update/delete/insert on collection");

    let mut transaction = db.begin_transaction().await?;

    db.fluent()
        .update()
        .fields(paths!(MyTestStructure::{
            some_string
        }))
        .in_col(TEST_COLLECTION_NAME)
        .document_id("test-0")
        .object(&MyTestStructure {
            some_id: "test-0".to_string(),
            some_string: "UpdatedTest".to_string(),
        })
        .add_to_transaction(&mut transaction)?;

    db.fluent()
        .delete()
        .from(TEST_COLLECTION_NAME)
        .document_id("test-5")
        .add_to_transaction(&mut transaction)?;

    let new_id = db
        .fluent()
        .insert()
        .into(TEST_COLLECTION_NAME)
        .generate_document_id()
        .object(&MyTestStructure {
            some_id: "generated".to_string(),
            some_string: "Inserted in the transaction".to_string(),
        })
        .add_to_transaction(&mut transaction)?;

    transaction.commit().await?;
    println!("Inserted {new_id} in the same transaction");

    println!("Listing objects as a stream with the changes of the transaction");
    // Query as a stream our data
    let objs: Vec<MyTestStructure> = db
        .fluent()
        .select()
        .from(TEST_COLLECTION_NAME)
        .order(|o| o.fields([o.field(path!(MyTestStructure::some_id)).desc()]))
        .obj()
        .query()
        .await?;

    objs.iter().for_each(|obj| {
        println!("Object in stream: {obj:?}");
    });

    db.fluent()
        .delete()
        .from(TEST_COLLECTION_NAME)
        .document_id(new_id.as_str())
        .execute()
        .await?;

    Ok(())
}
