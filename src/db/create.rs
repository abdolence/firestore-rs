use crate::db::support::FirestoreCreateSupport;
use crate::db::validate_path_segment;
use crate::FirestoreInstant;
use crate::{FirestoreDb, FirestoreDocumentId, FirestoreResult};
use async_trait::async_trait;
use gcloud_sdk::google::firestore::v1::*;
use rand::distr::{Alphanumeric, SampleString};
use serde::{Deserialize, Serialize};
use tracing::*;

const GENERATED_ID_LENGTH: usize = 20;

/// Makes a document ID the way Firestore's own clients do: 20 characters from `A-Za-z0-9`, each
/// equally likely.
///
/// The ID is made before the request is sent, so that sending the request again after a failure
/// cannot create a second document.
fn generate_document_id() -> String {
    Alphanumeric.sample_string(&mut rand::rng(), GENERATED_ID_LENGTH)
}

/// The ID a create uses: `document_id` validated when given, a generated one when `None`.
///
/// An explicit but invalid ID, an empty one included, is an error and never falls back to
/// generating one.
pub(crate) fn document_id_or_generated<S: AsRef<str>>(
    document_id: Option<S>,
) -> FirestoreResult<FirestoreDocumentId> {
    FirestoreDocumentId::new(match document_id {
        Some(document_id) => document_id.as_ref().to_string(),
        None => generate_document_id(),
    })
}

#[async_trait]
impl FirestoreCreateSupport for FirestoreDb {
    async fn create_doc<S>(
        &self,
        collection_id: &str,
        document_id: Option<S>,
        input_doc: Document,
        return_only_fields: Option<Vec<String>>,
    ) -> FirestoreResult<Document>
    where
        S: AsRef<str> + Send,
    {
        self.create_doc_at(
            self.get_documents_path().as_str(),
            collection_id,
            document_id,
            input_doc,
            return_only_fields,
        )
        .await
    }

    async fn create_doc_at<S>(
        &self,
        parent: &str,
        collection_id: &str,
        document_id: Option<S>,
        input_doc: Document,
        return_only_fields: Option<Vec<String>>,
    ) -> FirestoreResult<Document>
    where
        S: AsRef<str> + Send,
    {
        validate_path_segment(collection_id, "collection_id")?;
        let document_id = document_id_or_generated(document_id)?;

        let span = span!(
            Level::DEBUG,
            "Firestore Create Document",
            "/firestore/collection_name" = collection_id,
            "/firestore/response_time" = field::Empty,
            "/firestore/document_name" = field::Empty,
        );

        let create_document_request = CreateDocumentRequest {
            parent: parent.into(),
            document_id: document_id.as_str().to_string(),
            mask: return_only_fields.as_ref().map(|masks| DocumentMask {
                field_paths: masks.clone(),
            }),
            collection_id: collection_id.into(),
            document: Some(input_doc),
            request_options: self.resolve_request_options(None),
        };

        let begin_query_utc: FirestoreInstant = FirestoreInstant::now();

        let create_response = self
            .retry_write(
                &span,
                "create document",
                &create_document_request,
                |mut client, request| async move { client.create_document(request).await },
            )
            .await?;

        let end_query_utc: FirestoreInstant = FirestoreInstant::now();
        let query_duration = end_query_utc.duration_since(begin_query_utc);

        span.record("/firestore/response_time", query_duration.as_millis());

        span.record("/firestore/document_name", &create_response.name);

        span.in_scope(|| {
            debug!(
                collection_id,
                document_id = document_id.as_str(),
                "Created a new document.",
            );
        });

        Ok(create_response)
    }

    async fn create_obj<I, O, S>(
        &self,
        collection_id: &str,
        document_id: Option<S>,
        obj: &I,
        return_only_fields: Option<Vec<String>>,
    ) -> FirestoreResult<O>
    where
        I: Serialize + Sync + Send,
        for<'de> O: Deserialize<'de>,
        S: AsRef<str> + Send,
    {
        self.create_obj_at(
            self.get_documents_path().as_str(),
            collection_id,
            document_id,
            obj,
            return_only_fields,
        )
        .await
    }

    async fn create_obj_at<I, O, S>(
        &self,
        parent: &str,
        collection_id: &str,
        document_id: Option<S>,
        obj: &I,
        return_only_fields: Option<Vec<String>>,
    ) -> FirestoreResult<O>
    where
        I: Serialize + Sync + Send,
        for<'de> O: Deserialize<'de>,
        S: AsRef<str> + Send,
    {
        let input_doc = Self::serialize_to_doc("", obj)?;

        let doc = self
            .create_doc_at(
                parent,
                collection_id,
                document_id,
                input_doc,
                return_only_fields,
            )
            .await?;

        Self::deserialize_doc_to(&doc)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_id_is_kept_and_validated() {
        assert_eq!(
            document_id_or_generated(Some("user-1")).unwrap(),
            FirestoreDocumentId::new("user-1").unwrap()
        );
        assert!(document_id_or_generated(Some("a/b")).is_err());
    }

    #[test]
    fn empty_explicit_id_does_not_fall_back_to_generating() {
        assert!(document_id_or_generated(Some("")).is_err());
    }
}
