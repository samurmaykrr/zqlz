//! Change Streams on a client of their own, closed when the stream is dropped.

use super::*;
use mongodb::{
    change_stream::{ChangeStream, event::ResumeToken},
    options::{FullDocumentBeforeChangeType, FullDocumentType},
};

const STANDALONE: &str = "Change Streams need a replica set or a sharded cluster, and this \
server is a standalone. Restart mongod with --replSet rs0 and run rs.initiate() once, then \
start again.";

/// What an `update` event carries besides the changed fields.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ChangeStreamPostImage {
    #[default]
    Off,
    /// The document as it is when the event is read.
    Lookup,
    /// The document as the change left it, where the collection records images.
    WhenAvailable,
    Required,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ChangeStreamPreImage {
    #[default]
    Off,
    WhenAvailable,
    Required,
}

#[derive(Clone, Debug, Default)]
pub struct ChangeStreamRequest {
    /// The whole deployment when `None`.
    pub database: Option<String>,
    /// The whole database when `None`.
    pub collection: Option<String>,
    /// Operation types to receive; all when empty.
    pub operations: Vec<String>,
    pub post_image: ChangeStreamPostImage,
    pub pre_image: ChangeStreamPreImage,
    /// A token from [`MongoChangeStream::resume_token`] to continue after.
    pub resume_after: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct ChangeStreamEvent {
    /// Milliseconds since the Unix epoch, when the server says.
    pub at_millis: Option<i64>,
    pub operation: String,
    pub database: String,
    pub collection: String,
    pub document_key: String,
    pub resume_token: String,
    /// The fields below are indented relaxed Extended JSON.
    pub before: Option<String>,
    pub after: Option<String>,
    pub update_description: Option<String>,
    pub event: String,
}

#[derive(Debug)]
pub struct ChangeStreamError {
    pub message: String,
    /// Whether opening the stream again can work.
    pub retry: bool,
}

impl ChangeStreamError {
    fn fatal(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retry: false,
        }
    }
}

impl From<MongoError> for ChangeStreamError {
    fn from(error: MongoError) -> Self {
        Self {
            message: error.to_string(),
            retry: matches!(
                *error.kind,
                ErrorKind::Io(_)
                    | ErrorKind::ServerSelection { .. }
                    | ErrorKind::ConnectionPoolCleared { .. }
            ),
        }
    }
}

pub struct MongoChangeStream {
    stream: ChangeStream<Document>,
    operations: Vec<String>,
    require_post_image: bool,
    require_pre_image: bool,
}

impl MongoChangeStream {
    /// Must run on a Tokio runtime that outlives the stream.
    pub async fn open(
        config: &ConnectionConfig,
        request: &ChangeStreamRequest,
    ) -> std::result::Result<Self, ChangeStreamError> {
        let options = ClientOptions::parse(MongoDbDriver.build_connection_string(config)).await?;
        let client = Client::with_options(options)?;

        let hello = client
            .database("admin")
            .run_command(bson::doc! { "hello": 1 })
            .await?;
        if !hello.contains_key("setName") && hello.get_str("msg") != Ok("isdbgrid") {
            return Err(ChangeStreamError::fatal(STANDALONE));
        }

        let watch = match (&request.database, &request.collection) {
            (Some(database), Some(collection)) => {
                let collection = client.database(database).collection::<Document>(collection);
                Self::configure(collection.watch(), request)?.await
            }
            (Some(database), None) => {
                Self::configure(client.database(database).watch(), request)?.await
            }
            (None, None) => Self::configure(client.watch(), request)?.await,
            (None, Some(_)) => {
                return Err(ChangeStreamError::fatal(
                    "Enter the database of the collection to watch",
                ));
            }
        };
        Ok(Self {
            stream: watch?.with_type(),
            operations: request.operations.clone(),
            require_post_image: request.post_image == ChangeStreamPostImage::Required,
            require_pre_image: request.pre_image == ChangeStreamPreImage::Required,
        })
    }

    fn configure<'a, T>(
        mut watch: mongodb::action::Watch<'a, T>,
        request: &ChangeStreamRequest,
    ) -> std::result::Result<mongodb::action::Watch<'a, T>, ChangeStreamError> {
        // The server ends the stream over a required image even on an operation that is filtered
        // out here, so with a filter `next` does the requiring.
        let filtered = !request.operations.is_empty();
        watch = match request.post_image {
            ChangeStreamPostImage::Off => watch,
            ChangeStreamPostImage::Lookup => watch.full_document(FullDocumentType::UpdateLookup),
            ChangeStreamPostImage::WhenAvailable => {
                watch.full_document(FullDocumentType::WhenAvailable)
            }
            ChangeStreamPostImage::Required if filtered => {
                watch.full_document(FullDocumentType::WhenAvailable)
            }
            ChangeStreamPostImage::Required => watch.full_document(FullDocumentType::Required),
        };
        watch = match request.pre_image {
            ChangeStreamPreImage::Off => watch,
            ChangeStreamPreImage::WhenAvailable => {
                watch.full_document_before_change(FullDocumentBeforeChangeType::WhenAvailable)
            }
            ChangeStreamPreImage::Required if filtered => {
                watch.full_document_before_change(FullDocumentBeforeChangeType::WhenAvailable)
            }
            ChangeStreamPreImage::Required => {
                watch.full_document_before_change(FullDocumentBeforeChangeType::Required)
            }
        };
        if let Some(token) = &request.resume_after {
            // `startAfter` also continues past an `invalidate` event, which `resumeAfter` can't.
            watch = watch.start_after(parse_resume_token(token)?);
        }
        Ok(watch)
    }

    /// The next change, or `None` when none that was asked for came within the server's wait.
    pub async fn next(
        &mut self,
    ) -> std::result::Result<Option<ChangeStreamEvent>, ChangeStreamError> {
        // A server `$match` would make it refuse to resume after an event the filter leaves out.
        let wanted = |event: &Document| {
            self.operations.is_empty()
                || event
                    .get_str("operationType")
                    .is_ok_and(|operation| self.operations.iter().any(|wanted| wanted == operation))
        };
        let Some(event) = self.stream.next_if_any().await?.filter(wanted) else {
            return Ok(None);
        };
        self.check_required_images(&event)?;
        Ok(Some(change_event(event)))
    }

    fn check_required_images(
        &self,
        event: &Document,
    ) -> std::result::Result<(), ChangeStreamError> {
        let operation = event.get_str("operationType").unwrap_or_default();
        let missing = |field| event.get_document(field).is_err();
        let image = if self.require_pre_image
            && matches!(operation, "update" | "replace" | "delete")
            && missing("fullDocumentBeforeChange")
        {
            "pre-image"
        } else if self.require_post_image
            && matches!(operation, "update" | "replace")
            && missing("fullDocument")
        {
            "post-image"
        } else {
            return Ok(());
        };
        Err(ChangeStreamError::fatal(format!(
            "No {image} was recorded for this {operation}. Enable changeStreamPreAndPostImages on \
             the collection, or choose \"If Recorded\"."
        )))
    }

    /// Where the stream is now; it moves on even while no event passes the filter.
    pub fn resume_token(&self) -> Option<String> {
        let token = bson::to_bson(&self.stream.resume_token()?).ok()?;
        Some(token.into_relaxed_extjson().to_string())
    }

    /// `false` once the server has closed the stream, as after dropping what it watched.
    pub fn is_alive(&self) -> bool {
        self.stream.is_alive()
    }
}

fn parse_resume_token(token: &str) -> std::result::Result<ResumeToken, ChangeStreamError> {
    let invalid = |reason: String| {
        ChangeStreamError::fatal(format!(
            "Invalid resume token (expected {{\"_data\": \"…\"}}): {reason}"
        ))
    };
    let document = serde_json::from_str::<serde_json::Value>(token.trim())
        .map_err(|error| invalid(error.to_string()))
        .and_then(|value| match Bson::try_from(value) {
            Ok(Bson::Document(document)) => Ok(document),
            Ok(_) => Err(invalid("not an object".to_string())),
            Err(error) => Err(invalid(error.to_string())),
        })?;
    // `ResumeToken` holds raw BSON, which only the raw deserializer produces.
    let bytes = bson::to_vec(&document).map_err(|error| invalid(error.to_string()))?;
    bson::from_slice(&bytes).map_err(|error| invalid(error.to_string()))
}

fn change_event(mut event: Document) -> ChangeStreamEvent {
    let pretty = |value: Bson| {
        let value = value.into_relaxed_extjson();
        serde_json::to_string_pretty(&value).unwrap_or_else(|_| value.to_string())
    };
    let compact = |value: Option<&Bson>| {
        value
            .map(|value| value.clone().into_relaxed_extjson().to_string())
            .unwrap_or_default()
    };
    let namespace = event.get_document("ns").ok();
    let text = |key: &str| {
        namespace
            .and_then(|namespace| namespace.get_str(key).ok())
            .unwrap_or_default()
            .to_string()
    };
    let database = text("db");
    let collection = text("coll");
    let at_millis = event
        .get_datetime("wallTime")
        .map(|time| time.timestamp_millis())
        .ok()
        .or_else(|| {
            let time = event.get_timestamp("clusterTime").ok()?;
            Some(i64::from(time.time) * 1_000)
        });
    let operation = event
        .get_str("operationType")
        .unwrap_or_default()
        .to_string();
    let document_key = compact(event.get("documentKey"));
    let resume_token = compact(event.get("_id"));
    let full = pretty(Bson::Document(event.clone()));
    let mut image = |key: &str| {
        event
            .remove(key)
            .filter(|value| *value != Bson::Null)
            .map(pretty)
    };
    ChangeStreamEvent {
        at_millis,
        before: image("fullDocumentBeforeChange"),
        after: image("fullDocument"),
        update_description: image("updateDescription"),
        operation,
        database,
        collection,
        document_key,
        resume_token,
        event: full,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_resume_token_reads_back_as_it_was_shown() {
        let token = r#"{"_data":"8266ABCDEF000000012B0229296E04"}"#;
        let parsed = parse_resume_token(token).expect("a token");
        let shown = bson::to_bson(&parsed).expect("BSON").into_relaxed_extjson();
        assert_eq!(shown.to_string(), token);
        assert!(parse_resume_token("82ABCD").is_err_and(|error| !error.retry));
        assert!(parse_resume_token("\"82ABCD\"").is_err());
    }

    #[test]
    fn an_event_keeps_its_namespace_key_and_images() {
        let event = change_event(bson::doc! {
            "_id": { "_data": "01" },
            "operationType": "update",
            "clusterTime": bson::Timestamp { time: 2, increment: 1 },
            "ns": { "db": "shop", "coll": "orders" },
            "documentKey": { "_id": 7 },
            "updateDescription": { "updatedFields": { "qty": 2 } },
            "fullDocument": Bson::Null,
            "fullDocumentBeforeChange": { "_id": 7, "qty": 1 },
        });
        assert_eq!(event.operation, "update");
        assert_eq!(event.database, "shop");
        assert_eq!(event.collection, "orders");
        assert_eq!(event.document_key, r#"{"_id":7}"#);
        assert_eq!(event.resume_token, r#"{"_data":"01"}"#);
        assert_eq!(event.at_millis, Some(2_000));
        assert!(event.after.is_none());
        assert!(
            event
                .before
                .is_some_and(|before| before.contains("\"qty\": 1"))
        );
        assert!(
            event
                .update_description
                .is_some_and(|update| update.contains("\"qty\": 2"))
        );
    }
}
