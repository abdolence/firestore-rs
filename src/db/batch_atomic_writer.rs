use crate::db::retry::RetryDeadline;
use crate::errors::*;
use crate::{
    FirestoreBatch, FirestoreBatchWriter, FirestoreDb, FirestoreInstant, FirestoreRequestOptions,
    FirestoreResult, FirestoreTransactionResponse, FirestoreWriteResult,
};
use async_trait::async_trait;
use gcloud_sdk::google::firestore::v1::{CommitRequest, CommitResponse, Write};
use gcloud_sdk::RequestTimeouts;
use rsb_derive::*;
use std::time::Duration;

#[derive(Debug, Eq, PartialEq, Clone, Builder)]
pub struct FirestoreAtomicBatchWriteOptions {
    /// How long one `write` keeps retrying a `Commit` request that failed with a retryable error,
    /// counted from its first attempt, before it returns that error.
    ///
    /// 60 seconds by default, as on the
    /// [simple batch writer](crate::FirestoreSimpleBatchWriteOptions). The limit is checked
    /// between attempts, so it does not end an attempt in flight; set
    /// [`FirestoreDbOptions::request_timeout`](crate::FirestoreDbOptions::request_timeout) for
    /// that. `None` retries with no limit.
    #[default = "Some(Duration::from_secs(60))"]
    pub retry_max_elapsed_time: Option<Duration>,

    /// Request options (e.g. request tags) for the commit requests.
    pub request_options: Option<FirestoreRequestOptions>,
}

/// What Firestore reports for an atomic batch it has applied.
#[derive(Debug, PartialEq, Clone, Builder)]
pub struct FirestoreAtomicBatchWriteResponse {
    /// One result for each queued write, in the order the writes were queued.
    pub write_results: Vec<FirestoreWriteResult>,
    /// The time at which the batch was committed, or `None` when Firestore reports none.
    pub commit_time: Option<FirestoreInstant>,
}

impl TryFrom<CommitResponse> for FirestoreAtomicBatchWriteResponse {
    type Error = FirestoreError;

    fn try_from(response: CommitResponse) -> Result<Self, Self::Error> {
        let committed = FirestoreTransactionResponse::try_from(response)?;
        Ok(Self::new(committed.write_results).opt_commit_time(committed.commit_time))
    }
}

/// Writes batches atomically. Each batch is one `Commit` request outside a transaction, so
/// Firestore applies its writes in order, and either all of them or none.
///
/// Several writes of a batch can target one document, except that Firestore refuses a create
/// after an update of the same document, with `INVALID_ARGUMENT`.
///
/// Nothing is read or locked first. A write that depends on the current state of a document
/// carries a [precondition](crate::FirestoreWritePrecondition), and a failed one fails the whole
/// batch. Use a [transaction](crate::FirestoreTransaction) when the values to write depend on
/// documents that are read.
///
/// A commit whose reply was lost may already be applied, and a retry sends the whole batch
/// again, so an increment can be counted twice. Where the first attempt made a precondition
/// false, as it does for a create, the second attempt fails as a whole: the error, such as
/// `ALREADY_EXISTS`, comes back although the batch was applied.
pub struct FirestoreAtomicBatchWriter {
    db: FirestoreDb,
    options: FirestoreAtomicBatchWriteOptions,
}

impl FirestoreAtomicBatchWriter {
    /// Wraps `db` with `options` to write batches through Firestore's `Commit` RPC.
    ///
    /// Most callers get one from [`FirestoreDb::create_atomic_batch_writer`] or
    /// [`FirestoreDb::create_atomic_batch_writer_with_options`] rather than calling this
    /// directly.
    ///
    /// # Errors
    /// Never fails; returns `FirestoreResult<Self>` for symmetry with
    /// [`FirestoreStreamingBatchWriter::new`](crate::FirestoreStreamingBatchWriter::new), which
    /// can.
    pub async fn new(
        db: FirestoreDb,
        options: FirestoreAtomicBatchWriteOptions,
    ) -> FirestoreResult<FirestoreAtomicBatchWriter> {
        Ok(Self { db, options })
    }

    /// Starts a new batch of writes against this writer.
    ///
    /// Queue writes on it with [`FirestoreBatch`] methods such as `update_object`, then send it
    /// with [`FirestoreBatch::write`].
    pub fn new_batch(&self) -> FirestoreBatch<'_, FirestoreAtomicBatchWriter> {
        FirestoreBatch::new(&self.db, self)
    }
}

#[async_trait]
impl FirestoreBatchWriter for FirestoreAtomicBatchWriter {
    type WriteResult = FirestoreAtomicBatchWriteResponse;

    async fn write(
        &self,
        writes: Vec<Write>,
    ) -> FirestoreResult<FirestoreAtomicBatchWriteResponse> {
        let request = CommitRequest {
            database: self.db.get_database_path().to_string(),
            writes,
            // Empty: the writes commit on their own, outside a transaction.
            transaction: Vec::new(),
            request_options: self
                .db
                .resolve_request_options(self.options.request_options.as_ref()),
        };

        RetryDeadline::start(self.options.retry_max_elapsed_time)
            .retry(|| async {
                let response = self
                    .db
                    .client()
                    .get()
                    .commit(
                        self.db
                            .request_with_timeout(request.clone(), RequestTimeouts::with_total),
                    )
                    .await
                    .map_err(FirestoreError::from)?;

                response.into_inner().try_into()
            })
            .await
    }
}

impl FirestoreDb {
    /// Opens a batch writer that applies each batch atomically, as one Firestore `Commit`
    /// request outside a transaction, with default options.
    ///
    /// Use it when the writes of a batch must be applied together or not at all. The
    /// [simple](Self::create_simple_batch_writer) and
    /// [streaming](Self::create_streaming_batch_writer) writers are for bulk loads.
    ///
    /// # Errors
    /// Never fails; returns `FirestoreResult<FirestoreAtomicBatchWriter>` for symmetry with
    /// [`create_streaming_batch_writer`](Self::create_streaming_batch_writer), which can.
    pub async fn create_atomic_batch_writer(&self) -> FirestoreResult<FirestoreAtomicBatchWriter> {
        self.create_atomic_batch_writer_with_options(FirestoreAtomicBatchWriteOptions::new())
            .await
    }

    /// Same as [`create_atomic_batch_writer`](Self::create_atomic_batch_writer), with explicit
    /// `options`.
    ///
    /// # Errors
    /// Never fails; returns `FirestoreResult<FirestoreAtomicBatchWriter>` for symmetry with
    /// [the streaming writer's equivalent](Self::create_streaming_batch_writer_with_options),
    /// which can.
    pub async fn create_atomic_batch_writer_with_options(
        &self,
        options: FirestoreAtomicBatchWriteOptions,
    ) -> FirestoreResult<FirestoreAtomicBatchWriter> {
        FirestoreAtomicBatchWriter::new(self.clone(), options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::fake_firestore::{FakeFirestore, FakeResponse};
    use gcloud_sdk::google::firestore::v1::{write, WriteResult};
    use gcloud_sdk::prost::Message as _;
    use gcloud_sdk::prost_types::Timestamp;
    use gcloud_sdk::tonic::Code;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(serde::Serialize)]
    struct Item {
        label: &'static str,
    }

    /// The kind and the document of each write, the form the tests compare a request in.
    fn written_documents(request: &CommitRequest) -> Vec<String> {
        request
            .writes
            .iter()
            .map(|queued| {
                let (kind, name) = match &queued.operation {
                    Some(write::Operation::Update(document)) => ("update", &document.name),
                    Some(write::Operation::Delete(name)) => ("delete", name),
                    Some(write::Operation::Transform(transform)) => {
                        ("transform", &transform.document)
                    }
                    None => panic!("a write without an operation: {queued:?}"),
                };
                let (_, document_id) = name.rsplit_once('/').expect("a full document name");
                format!("{kind} {document_id}")
            })
            .collect()
    }

    #[tokio::test]
    async fn batch_is_one_commit_without_a_transaction() {
        let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let received = requests.clone();
        let server = FakeFirestore::start(move |method, bytes| {
            received
                .lock()
                .unwrap()
                .push(CommitRequest::decode(bytes).unwrap());
            (method.to_string(), FakeResponse::committed())
        })
        .await;
        let options = FirestoreAtomicBatchWriteOptions::new()
            .with_request_options(FirestoreRequestOptions::from_tags(["import"]));
        let writer = server
            .db
            .create_atomic_batch_writer_with_options(options)
            .await
            .unwrap();
        let mut batch = writer.new_batch();
        batch
            .update_object("items", "first", &Item { label: "one" }, None, None, vec![])
            .unwrap()
            .delete_by_id("items", "second", None)
            .unwrap()
            .transform(
                "items",
                "first",
                None,
                vec![crate::FirestoreFieldTransform::new(
                    "updated_at".to_string(),
                    crate::FirestoreFieldTransformType::SetToServerValue(
                        crate::FirestoreTransformServerValue::RequestTime,
                    ),
                )],
            )
            .unwrap();

        batch.write().await.unwrap();

        assert_eq!(server.calls(), ["/google.firestore.v1.Firestore/Commit"]);
        let requests = requests.lock().unwrap();
        assert!(requests[0].transaction.is_empty());
        assert_eq!(
            written_documents(&requests[0]),
            ["update first", "delete second", "transform first"]
        );
        assert_eq!(
            requests[0]
                .request_options
                .as_ref()
                .map(|options| options.request_tags.as_slice()),
            Some(["import".to_string()].as_slice())
        );
    }

    #[tokio::test]
    async fn write_results_and_commit_time_are_returned() {
        let server = FakeFirestore::start(|_, _| {
            let written_at = |seconds| WriteResult {
                update_time: Some(Timestamp { seconds, nanos: 0 }),
                transform_results: vec![],
            };
            let response = CommitResponse {
                write_results: vec![written_at(10), written_at(20)],
                commit_time: Some(Timestamp {
                    seconds: 30,
                    nanos: 0,
                }),
            };
            (
                "Commit".to_string(),
                FakeResponse::Message(response.encode_to_vec()),
            )
        })
        .await;
        let writer = server.db.create_atomic_batch_writer().await.unwrap();

        let response = writer.write(Vec::new()).await.unwrap();

        let update_times: Vec<Option<FirestoreInstant>> = response
            .write_results
            .iter()
            .map(|result| result.update_time)
            .collect();
        assert_eq!(
            update_times,
            [
                Some(FirestoreInstant::new(10, 0).unwrap()),
                Some(FirestoreInstant::new(20, 0).unwrap())
            ]
        );
        assert_eq!(
            response.commit_time,
            Some(FirestoreInstant::new(30, 0).unwrap())
        );
    }

    #[tokio::test]
    async fn a_transient_failure_is_retried_until_success() {
        let attempts = AtomicUsize::new(0);
        let server = FakeFirestore::start(move |_, _| {
            let response = if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                FakeResponse::Status(Code::Unavailable)
            } else {
                FakeResponse::committed()
            };
            ("Commit".to_string(), response)
        })
        .await;
        let writer = server.db.create_atomic_batch_writer().await.unwrap();

        writer.write(Vec::new()).await.unwrap();

        assert_eq!(server.calls(), ["Commit"; 2]);
    }

    #[tokio::test]
    async fn retrying_stops_at_the_elapsed_time_cap_of_the_options() {
        let server = FakeFirestore::start(|_, _| {
            (
                "Commit".to_string(),
                FakeResponse::Status(Code::Unavailable),
            )
        })
        .await;
        // Shorter than the shortest retry delay, so no retry fits in it.
        let options = FirestoreAtomicBatchWriteOptions::new()
            .with_retry_max_elapsed_time(Duration::from_millis(100));
        let writer = server
            .db
            .create_atomic_batch_writer_with_options(options)
            .await
            .unwrap();

        let error = writer.write(Vec::new()).await.unwrap_err();

        assert!(
            matches!(error, FirestoreError::DatabaseError(ref db_error) if db_error.retry_possible),
            "expected a retryable DatabaseError, got {error:?}"
        );
        assert_eq!(server.calls(), ["Commit"; 1]);
    }

    #[tokio::test]
    async fn a_permanent_failure_is_not_retried() {
        let server = FakeFirestore::start(|_, _| {
            (
                "Commit".to_string(),
                FakeResponse::Status(Code::FailedPrecondition),
            )
        })
        .await;
        let writer = server.db.create_atomic_batch_writer().await.unwrap();

        let error = writer.write(Vec::new()).await.unwrap_err();

        assert!(
            matches!(error, FirestoreError::DatabaseError(ref db_error) if !db_error.retry_possible),
            "expected a non-retryable DatabaseError, got {error:?}"
        );
        assert_eq!(server.calls(), ["Commit"; 1]);
    }
}
