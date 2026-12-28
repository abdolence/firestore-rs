use crate::errors::FirestoreError;
use crate::timestamp_utils::from_timestamp;
use crate::FirestoreInstant;
use crate::{FirestoreConsistencySelector, FirestoreRequestOptions, FirestoreWriteResult};
use gcloud_sdk::google::firestore::v1::CommitResponse;
use rsb_derive::Builder;
use std::time::Duration;

/// Options for configuring a Firestore transaction.
///
/// These options control the behavior of a transaction, such as its mode (read-only or read-write)
/// and consistency requirements for read-only transactions.
#[derive(Debug, Eq, PartialEq, Clone, Builder)]
pub struct FirestoreTransactionOptions {
    /// The mode of the transaction (e.g., read-only, read-write).
    /// Defaults to [`FirestoreTransactionMode::ReadWrite`].
    #[default = "FirestoreTransactionMode::ReadWrite"]
    pub mode: FirestoreTransactionMode,
    /// How many times a transaction that failed transiently is retried after its first
    /// attempt. Defaults to 4, which means at most 5 attempts in total.
    #[default = "4"]
    pub max_retries: usize,
    /// An optional cap on how long a transaction keeps retrying, counted from its first
    /// failure, on top of [`max_retries`](Self::max_retries). A retry runs only if its delay,
    /// the backoff's or a callback's `retry_after`, ends within the cap, so zero means no retry.
    /// `None`, the default, sets no cap.
    pub retry_max_elapsed_time: Option<Duration>,

    /// Concurrent transaction mode
    pub concurrent_mode:
        Option<gcloud_sdk::google::firestore::v1::transaction_options::ConcurrencyMode>,

    /// Request options (e.g. request tags) attached to the `BeginTransaction`,
    /// `Commit` and `Rollback` requests of this transaction.
    pub request_options: Option<FirestoreRequestOptions>,
}

impl Default for FirestoreTransactionOptions {
    fn default() -> Self {
        Self {
            mode: FirestoreTransactionMode::ReadWrite,
            max_retries: 4,
            retry_max_elapsed_time: None,
            concurrent_mode: None,
            request_options: None,
        }
    }
}

impl TryFrom<FirestoreTransactionOptions>
    for gcloud_sdk::google::firestore::v1::TransactionOptions
{
    type Error = FirestoreError;

    fn try_from(options: FirestoreTransactionOptions) -> Result<Self, Self::Error> {
        match options.mode {
            FirestoreTransactionMode::ReadOnly => {
                Ok(gcloud_sdk::google::firestore::v1::TransactionOptions {
                    mode: Some(
                        gcloud_sdk::google::firestore::v1::transaction_options::Mode::ReadOnly(
                            gcloud_sdk::google::firestore::v1::transaction_options::ReadOnly {
                                consistency_selector: None,
                            },
                        ),
                    ),
                })
            }
            FirestoreTransactionMode::ReadOnlyWithConsistency(ref selector) => {
                Ok(gcloud_sdk::google::firestore::v1::TransactionOptions {
                    mode: Some(
                        gcloud_sdk::google::firestore::v1::transaction_options::Mode::ReadOnly(
                            gcloud_sdk::google::firestore::v1::transaction_options::ReadOnly {
                                consistency_selector: Some(selector.try_into()?),
                            },
                        ),
                    ),
                })
            }
            FirestoreTransactionMode::ReadWrite => {
                Ok(gcloud_sdk::google::firestore::v1::TransactionOptions {
                    mode: Some(
                        gcloud_sdk::google::firestore::v1::transaction_options::Mode::ReadWrite(
                            gcloud_sdk::google::firestore::v1::transaction_options::ReadWrite {
                                retry_transaction: vec![],
                                concurrency_mode: options.concurrent_mode.map_or_else(
                                    || gcloud_sdk::google::firestore::v1::transaction_options::ConcurrencyMode::Unspecified.into(),
                                    |m| m.into(),
                                ),
                            },
                        ),
                    ),
                })
            }
            FirestoreTransactionMode::ReadWriteRetry(tid) => {
                Ok(gcloud_sdk::google::firestore::v1::TransactionOptions {
                    mode: Some(
                        gcloud_sdk::google::firestore::v1::transaction_options::Mode::ReadWrite(
                            gcloud_sdk::google::firestore::v1::transaction_options::ReadWrite {
                                retry_transaction: tid,
                                concurrency_mode: options.concurrent_mode.map_or_else(
                                    || gcloud_sdk::google::firestore::v1::transaction_options::ConcurrencyMode::Unspecified.into(),
                                    |m| m.into(),
                                ),
                            },
                        ),
                    ),
                })
            }
        }
    }
}

/// Defines the mode of a Firestore transaction.
#[derive(Debug, Eq, PartialEq, Clone)]
pub enum FirestoreTransactionMode {
    /// A read-only transaction.
    ///
    /// In this mode, only read operations are allowed. The transaction will use
    /// strong consistency by default, reading the latest version of data.
    ReadOnly,
    /// A read-write transaction.
    ///
    /// This is the default mode. Both read and write operations are allowed.
    /// Firestore ensures atomicity for all operations within the transaction.
    ReadWrite,
    /// A read-only transaction with a specific consistency requirement.
    ///
    /// Allows specifying how data should be read, for example, at a particular point in time using
    /// [`FirestoreConsistencySelector::ReadTime`].
    ReadOnlyWithConsistency(FirestoreConsistencySelector),
    /// A read-write transaction that attempts to retry a previous transaction.
    ///
    /// This is used internally by the client when retrying a transaction that
    /// failed due to contention or other transient issues. The `FirestoreTransactionId`
    /// is the ID of the transaction to retry.
    ReadWriteRetry(FirestoreTransactionId),
}

/// A type alias for Firestore transaction IDs.
/// Transaction IDs are represented as a vector of bytes.
pub type FirestoreTransactionId = Vec<u8>;

/// Represents the response from committing a Firestore transaction.
#[derive(Debug, PartialEq, Clone, Builder)]
pub struct FirestoreTransactionResponse {
    /// A list of results for each write operation performed within the transaction.
    /// Each [`FirestoreWriteResult`] provides information about a specific write,
    /// such as its update time.
    pub write_results: Vec<FirestoreWriteResult>,
    /// The time at which the transaction was committed.
    /// This is `None` if the transaction was read-only or did not involve writes.
    pub commit_time: Option<FirestoreInstant>,
}

impl TryFrom<CommitResponse> for FirestoreTransactionResponse {
    type Error = FirestoreError;

    fn try_from(response: CommitResponse) -> Result<Self, Self::Error> {
        let write_results = response
            .write_results
            .into_iter()
            .map(TryInto::try_into)
            .collect::<Result<Vec<FirestoreWriteResult>, FirestoreError>>()?;
        Ok(Self::new(write_results)
            .opt_commit_time(response.commit_time.map(from_timestamp).transpose()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_transaction_options_default_request_options() {
        assert!(FirestoreTransactionOptions::default()
            .request_options
            .is_none());

        let options = FirestoreTransactionOptions::new()
            .with_request_options(FirestoreRequestOptions::from_tags(["checkout"]));

        assert_eq!(
            options.request_options,
            Some(FirestoreRequestOptions::from_tags(["checkout"]))
        );
    }

    #[test]
    fn default_and_new_agree() {
        assert_eq!(
            FirestoreTransactionOptions::default(),
            FirestoreTransactionOptions::new()
        );
        assert_eq!(FirestoreTransactionOptions::new().max_retries, 4);
    }
}
