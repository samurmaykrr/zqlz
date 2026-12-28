use super::*;
use futures::io::{AsyncReadExt as FuturesReadExt, AsyncWriteExt as FuturesWriteExt};
use mongodb::{
    gridfs::{FilesCollectionDocument, GridFsBucket},
    options::GridFsBucketOptions,
};
use std::collections::{BTreeMap, HashSet};
use tokio::io::{AsyncReadExt as TokioReadExt, AsyncWriteExt as TokioWriteExt};
use zqlz_core::{
    DocumentCollectionValidator, DocumentCollectionValidatorUpdate, GridFsDeleteRequest,
    GridFsDownloadRequest, GridFsFileInfo, GridFsListRequest, GridFsListResponse,
    GridFsProgressCallback, GridFsTransferProgress, GridFsUploadRequest,
};

const TRANSFER_BUFFER_BYTES: usize = 256 * 1024;
const GRIDFS_DEFAULT_CHUNK_SIZE_BYTES: u32 = 255 * 1024;

fn gridfs_bucket(database: &mongodb::Database, name: String) -> GridFsBucket {
    database.gridfs_bucket(GridFsBucketOptions::builder().bucket_name(name).build())
}

fn gridfs_filter(filename_filter: Option<&str>) -> Document {
    let Some(search) = filename_filter.filter(|search| !search.is_empty()) else {
        return Document::new();
    };
    let mut pattern = String::new();
    for character in search.chars() {
        if "\\.^$|?*+()[]{}".contains(character) {
            pattern.push('\\');
        }
        pattern.push(character);
    }
    bson::doc! { "filename": { "$regex": pattern, "$options": "i" } }
}

fn gridfs_id(id: serde_json::Value) -> Result<Bson> {
    if let Some(oid) = id
        .as_str()
        .and_then(|value| ObjectId::parse_str(value).ok())
    {
        return Ok(Bson::ObjectId(oid));
    }
    if let Some(value) = id
        .as_object()
        .filter(|value| value.len() == 1)
        .and_then(|value| value.get("$string"))
        .and_then(serde_json::Value::as_str)
    {
        return Ok(Bson::String(value.to_owned()));
    }
    let id = Bson::try_from(id)
        .map_err(|error| ZqlzError::Query(format!("Invalid GridFS file ID: {error}")))?;
    // The driver passes IDs directly as field predicates, so reject operator expressions.
    match &id {
        Bson::RegularExpression(_) | Bson::Array(_) | Bson::Undefined => {
            Err(ZqlzError::Query("Unsupported GridFS file ID type".into()))
        }
        Bson::Document(document) if document.keys().any(|key| key.starts_with('$')) => {
            Err(ZqlzError::Query("Invalid GridFS file ID document".into()))
        }
        _ => Ok(id),
    }
}

fn gridfs_file_info(file: FilesCollectionDocument) -> GridFsFileInfo {
    gridfs_file_info_from_parts(
        file.id,
        file.filename.unwrap_or_default(),
        file.length,
        file.chunk_size_bytes,
        file.upload_date.try_to_rfc3339_string().ok(),
        file.metadata,
    )
}

fn gridfs_file_info_from_parts(
    file_id: Bson,
    filename: String,
    length: u64,
    chunk_size: u32,
    upload_date: Option<String>,
    metadata: Option<Document>,
) -> GridFsFileInfo {
    let id = match &file_id {
        Bson::ObjectId(id) => id.to_hex(),
        Bson::String(id) => id.clone(),
        id => id.to_string(),
    };
    let id_json = match &file_id {
        // Plain hex strings are also accepted as ObjectId shorthand.
        Bson::String(value) if ObjectId::parse_str(value).is_ok() => {
            serde_json::json!({ "$string": value })
        }
        _ => file_id.into_canonical_extjson(),
    };
    let content_type = metadata
        .as_ref()
        .and_then(|metadata| metadata.get_str("contentType").ok().map(ToOwned::to_owned));
    GridFsFileInfo {
        id,
        id_json,
        filename,
        length,
        chunk_size,
        upload_date,
        content_type,
        metadata: metadata.map(|metadata| Bson::Document(metadata).into_relaxed_extjson()),
    }
}

fn uploaded_gridfs_file_info(
    readback: mongodb::error::Result<Option<FilesCollectionDocument>>,
    fallback: impl FnOnce() -> GridFsFileInfo,
) -> GridFsFileInfo {
    match readback {
        Ok(Some(file)) => gridfs_file_info(file),
        Ok(None) => fallback(),
        Err(error) => {
            tracing::debug!(%error, "Could not read back committed GridFS file metadata");
            fallback()
        }
    }
}

fn gridfs_progress(callback: &Option<GridFsProgressCallback>, bytes: u64, total_bytes: u64) {
    if let Some(callback) = callback {
        callback(GridFsTransferProgress {
            bytes_transferred: bytes,
            total_bytes: Some(total_bytes),
        });
    }
}

fn check_gridfs_cancel(cancel: &AtomicBool) -> Result<()> {
    if cancel.load(Ordering::Relaxed) {
        Err(ZqlzError::Cancelled)
    } else {
        Ok(())
    }
}

fn gridfs_error(operation: &str, error: MongoError) -> ZqlzError {
    ZqlzError::Driver(format!("GridFS {operation} failed: {error}"))
}

#[derive(Default)]
struct SampledField {
    type_counts: BTreeMap<String, u64>,
    occurrence_count: u64,
}

pub(crate) fn infer_schema_from_documents(documents: &[Document]) -> Vec<DocumentInferredField> {
    let sample_size = documents.len() as u64;
    let mut fields = BTreeMap::new();
    for document in documents {
        let mut seen = HashSet::new();
        for (name, value) in document {
            sample_field(name, value, &mut seen, &mut fields);
        }
    }
    fields
        .into_iter()
        .map(|(name, field)| DocumentInferredField {
            name,
            types: field.type_counts.keys().cloned().collect(),
            occurrence_count: field.occurrence_count,
            is_required: field.occurrence_count == sample_size,
            type_counts: field.type_counts,
            sample_size,
        })
        .collect()
}

fn sample_field(
    path: &str,
    value: &Bson,
    seen: &mut HashSet<String>,
    fields: &mut BTreeMap<String, SampledField>,
) {
    let type_name = match value {
        Bson::Double(_) => "double",
        Bson::String(_) => "string",
        Bson::Document(_) => "document",
        Bson::Array(_) => "array",
        Bson::Binary(_) => "binary",
        Bson::ObjectId(_) => "objectId",
        Bson::Boolean(_) => "bool",
        Bson::DateTime(_) => "date",
        Bson::Null => "null",
        Bson::RegularExpression(_) => "regex",
        Bson::JavaScriptCode(_) | Bson::JavaScriptCodeWithScope(_) => "javascript",
        Bson::Int32(_) => "int",
        Bson::Timestamp(_) => "timestamp",
        Bson::Int64(_) => "long",
        Bson::Decimal128(_) => "decimal",
        Bson::MinKey => "minKey",
        Bson::MaxKey => "maxKey",
        Bson::Symbol(_) | Bson::Undefined | Bson::DbPointer(_) => "bson",
    };
    let field = fields.entry(path.to_owned()).or_default();
    *field.type_counts.entry(type_name.to_owned()).or_default() += 1;
    if seen.insert(path.to_owned()) {
        field.occurrence_count += 1;
    }
    match value {
        Bson::Document(document) => {
            for (name, child) in document {
                sample_field(&format!("{path}.{name}"), child, seen, fields);
            }
        }
        Bson::Array(elements) => {
            let element_path = format!("{path}[]");
            for element in elements {
                sample_field(&element_path, element, seen, fields);
            }
        }
        _ => {}
    }
}

fn validator_command(request: DocumentCollectionValidatorUpdate) -> Result<Document> {
    let mut command = bson::doc! { "collMod": request.collection };
    if let Some(validator) = request.validator_json {
        let validator = Bson::try_from(validator).map_err(|error| {
            ZqlzError::Driver(format!("Invalid MongoDB validator Extended JSON: {error}"))
        })?;
        let Bson::Document(validator) = validator else {
            return Err(ZqlzError::Driver(
                "MongoDB validator must be a JSON object".into(),
            ));
        };
        command.insert("validator", validator);
    }
    if let Some(level) = request.validation_level {
        command.insert("validationLevel", level);
    }
    if let Some(action) = request.validation_action {
        command.insert("validationAction", action);
    }
    Ok(command)
}

/// Reads a `collStats` number, which the server sends as int32 whenever it fits.
fn stat_u64(doc: &bson::Document, key: &str) -> Option<u64> {
    match doc.get(key)? {
        bson::Bson::Int32(value) => u64::try_from(*value).ok(),
        bson::Bson::Int64(value) => u64::try_from(*value).ok(),
        bson::Bson::Double(value) if *value >= 0.0 => Some(*value as u64),
        _ => None,
    }
}

#[async_trait]
impl DocumentStore for MongoDbConnection {
    async fn list_gridfs_files(&self, request: GridFsListRequest) -> Result<GridFsListResponse> {
        let database = self.client.database(&request.database);
        run_mongodb_future(async move {
            let filter = gridfs_filter(request.filename_filter.as_deref());
            let limit = request
                .limit
                .map(i64::try_from)
                .transpose()
                .map_err(|error| ZqlzError::Query(format!("Invalid GridFS list limit: {error}")))?;
            let bucket = gridfs_bucket(&database, request.bucket.clone());
            let total_count = database
                .collection::<Document>(&format!("{}.files", request.bucket))
                .count_documents(filter.clone())
                .await
                .map_err(|error| gridfs_error("file count", error))?;
            let mut find = bucket
                .find(filter)
                .sort(bson::doc! { "uploadDate": -1, "_id": -1 });
            if let Some(limit) = limit {
                find = find.limit(limit);
            }
            if let Some(skip) = request.skip {
                find = find.skip(skip);
            }
            let cursor = find.await.map_err(|error| gridfs_error("listing", error))?;
            let files = cursor
                .map_ok(gridfs_file_info)
                .try_collect()
                .await
                .map_err(|error| gridfs_error("listing", error))?;
            Ok(GridFsListResponse {
                files,
                total_count: Some(total_count),
            })
        })
        .await
    }

    async fn upload_gridfs_file(
        &self,
        request: GridFsUploadRequest,
        cancel: Arc<AtomicBool>,
        on_progress: Option<GridFsProgressCallback>,
    ) -> Result<GridFsFileInfo> {
        let database = self.client.database(&request.database);
        run_mongodb_future(async move {
            check_gridfs_cancel(&cancel)?;
            let mut source = tokio::fs::File::open(request.local_path).await?;
            let total_bytes = source.metadata().await?.len();
            let bucket = gridfs_bucket(&database, request.bucket);
            let filename = request.filename;
            let chunk_size = request
                .chunk_size_bytes
                .unwrap_or(GRIDFS_DEFAULT_CHUNK_SIZE_BYTES);
            if chunk_size == 0 || chunk_size >= 16 * 1024 * 1024 {
                return Err(ZqlzError::Query(
                    "GridFS chunk size must be between 1 byte and 16 MiB (exclusive)".into(),
                ));
            }
            let mut open = bucket
                .open_upload_stream(filename.clone())
                .chunk_size_bytes(chunk_size);
            let metadata = match request.metadata {
                Some(metadata) => match Bson::try_from(metadata) {
                    Ok(Bson::Document(document)) => Some(document),
                    _ => {
                        return Err(ZqlzError::Query(
                            "GridFS metadata must be a valid Extended JSON object".into(),
                        ));
                    }
                },
                None => None,
            };
            if let Some(document) = &metadata {
                open = open.metadata(document.clone());
            }
            let mut stream = open
                .await
                .map_err(|error| gridfs_error("opening upload", error))?;
            let id = stream.id().clone();
            let transfer = async {
                let mut buffer = vec![0; TRANSFER_BUFFER_BYTES];
                let mut bytes = 0;
                gridfs_progress(&on_progress, bytes, total_bytes);
                loop {
                    check_gridfs_cancel(&cancel)?;
                    let count = source.read(&mut buffer).await?;
                    check_gridfs_cancel(&cancel)?;
                    if count == 0 {
                        break;
                    }
                    if let Err(error) = stream.write_all(&buffer[..count]).await {
                        // A failed write closes the stream and the driver cleans up its chunks.
                        return Ok(Err(error));
                    }
                    bytes += count as u64;
                    gridfs_progress(&on_progress, bytes, total_bytes);
                }
                Ok::<_, ZqlzError>(Ok(bytes))
            }
            .await;
            let total_written = match transfer {
                Ok(result) => result?,
                Err(error) => {
                    if let Err(cleanup) = stream.abort().await {
                        return Err(ZqlzError::Driver(format!(
                            "{error}; GridFS upload cleanup failed: {cleanup}"
                        )));
                    }
                    return Err(error);
                }
            };
            stream.close().await?;
            let readback = bucket.find_one(bson::doc! { "_id": &id }).await;
            Ok(uploaded_gridfs_file_info(readback, || {
                gridfs_file_info_from_parts(id, filename, total_written, chunk_size, None, metadata)
            }))
        })
        .await
    }

    async fn download_gridfs_file(
        &self,
        request: GridFsDownloadRequest,
        cancel: Arc<AtomicBool>,
        on_progress: Option<GridFsProgressCallback>,
    ) -> Result<u64> {
        let database = self.client.database(&request.database);
        run_mongodb_future(async move {
            check_gridfs_cancel(&cancel)?;
            let bucket = gridfs_bucket(&database, request.bucket);
            let id = gridfs_id(request.file_id)?;
            let total_bytes = bucket
                .find_one(bson::doc! { "_id": &id })
                .await
                .map_err(|error| gridfs_error("reading download metadata", error))?
                .ok_or_else(|| ZqlzError::NotFound("GridFS file to download".into()))?
                .length;
            check_gridfs_cancel(&cancel)?;
            let mut stream = bucket
                .open_download_stream(id)
                .await
                .map_err(|error| gridfs_error("opening download", error))?;
            let destination = request.destination_path;
            // Stage beside the destination so cancellation never damages an existing file.
            let partial =
                destination.with_file_name(format!(".zqlz-gridfs-{}.part", Uuid::new_v4()));
            check_gridfs_cancel(&cancel)?;
            let mut options = tokio::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            options.mode(0o600);
            let mut output = options.open(&partial).await?;
            let transfer = async {
                let mut buffer = vec![0; TRANSFER_BUFFER_BYTES];
                let mut bytes = 0;
                gridfs_progress(&on_progress, bytes, total_bytes);
                loop {
                    check_gridfs_cancel(&cancel)?;
                    let count = stream.read(&mut buffer).await?;
                    check_gridfs_cancel(&cancel)?;
                    if count == 0 {
                        break;
                    }
                    output.write_all(&buffer[..count]).await?;
                    bytes += count as u64;
                    gridfs_progress(&on_progress, bytes, total_bytes);
                }
                output.flush().await?;
                Ok::<u64, ZqlzError>(bytes)
            }
            .await;
            drop(output);
            let result = async {
                let bytes = transfer?;
                check_gridfs_cancel(&cancel)?;
                tokio::fs::rename(&partial, &destination).await?;
                Ok(bytes)
            }
            .await;
            if let Err(error) = &result
                && let Err(cleanup) = tokio::fs::remove_file(&partial).await
            {
                return Err(ZqlzError::Driver(format!(
                    "{error}; GridFS download cleanup failed: {cleanup}"
                )));
            }
            result
        })
        .await
    }

    async fn delete_gridfs_file(&self, request: GridFsDeleteRequest) -> Result<()> {
        let database = self.client.database(&request.database);
        run_mongodb_future(async move {
            gridfs_bucket(&database, request.bucket)
                .delete(gridfs_id(request.file_id)?)
                .await
                .map_err(|error| gridfs_error("deletion", error))
        })
        .await
    }

    fn objects_panel_from_snapshot(
        &self,
        objects: &DocumentDatabaseObjects,
    ) -> (ObjectsPanelData, ObjectsPanelManifest) {
        objects_panel::document_databases_and_objects_with_manifest(objects)
    }

    async fn list_document_databases(&self) -> Result<Vec<DocumentDatabaseInfo>> {
        let client = self.client.clone();
        let databases = run_mongodb_future(async move {
            client.list_database_names().await.map_err(|error| {
                ZqlzError::Driver(format!("Failed to list MongoDB databases: {}", error))
            })
        })
        .await?;

        Ok(databases
            .into_iter()
            .map(|name| DocumentDatabaseInfo {
                name,
                size_bytes: None,
                empty: false,
            })
            .collect())
    }

    async fn list_collections(&self, database: &str) -> Result<Vec<DocumentCollectionInfo>> {
        let database_handle = self.client.database(database);
        let collection_infos = {
            let database_handle = database_handle.clone();
            run_mongodb_future(async move {
                let mut cursor = database_handle.list_collections().await.map_err(|error| {
                    ZqlzError::Driver(format!("Failed to list MongoDB collections: {}", error))
                })?;
                let mut infos = Vec::new();
                while cursor.advance().await.map_err(|error| {
                    ZqlzError::Driver(format!(
                        "Failed to read MongoDB collection metadata: {}",
                        error
                    ))
                })? {
                    infos.push(cursor.deserialize_current().map_err(|error| {
                        ZqlzError::Driver(format!(
                            "Failed to parse MongoDB collection metadata: {}",
                            error
                        ))
                    })?);
                }
                Ok::<Vec<CollectionSpecification>, ZqlzError>(infos)
            })
            .await?
        };

        let mut collections = Vec::with_capacity(collection_infos.len());
        for collection_info in collection_infos {
            let name = collection_info.name.clone();
            let options_json = Self::collection_options_json(&collection_info);
            let validator_json = options_json.get("validator").cloned();
            let collation_json = options_json.get("collation").cloned();
            let timeseries_json = options_json.get("timeseries").cloned();
            let clustered_index_json = options_json.get("clusteredIndex").cloned();
            let change_stream_pre_and_post_images = options_json
                .get("changeStreamPreAndPostImages")
                .and_then(|value| value.get("enabled"))
                .and_then(|value| value.as_bool());
            let view_on = options_json
                .get("viewOn")
                .and_then(|value| value.as_str())
                .map(ToString::to_string);
            let pipeline_json = options_json.get("pipeline").cloned();
            let collection_type = match collection_info.collection_type {
                CollectionType::View => "view",
                CollectionType::Timeseries => "timeseries",
                CollectionType::Collection => "collection",
                _ => "collection",
            }
            .to_string();
            let stats = {
                let database_handle = database_handle.clone();
                let name = name.clone();
                run_mongodb_future(async move {
                    database_handle
                        .run_command(bson::doc! { "collStats": &name })
                        .await
                        .map_err(|error| {
                            ZqlzError::Driver(format!("MongoDB collStats failed: {}", error))
                        })
                })
                .await
                .ok()
            };
            collections.push(DocumentCollectionInfo {
                database: database.to_string(),
                name,
                collection_type,
                document_count: stats.as_ref().and_then(|doc| stat_u64(doc, "count")),
                size_bytes: stats.as_ref().and_then(|doc| stat_u64(doc, "size")),
                index_count: stats
                    .as_ref()
                    .and_then(|doc| stat_u64(doc, "nindexes"))
                    .and_then(|value| u32::try_from(value).ok()),
                options_json: Some(options_json),
                validator_json,
                collation_json,
                view_on,
                pipeline_json,
                timeseries_json,
                clustered_index_json,
                change_stream_pre_and_post_images,
            });
        }

        Ok(collections)
    }

    async fn list_database_objects(&self, database: &str) -> Result<DocumentDatabaseObjects> {
        let collections = self.list_collections(database).await?;
        let database_handle = self.client.database(database);

        let mut indexes = Vec::new();
        for collection in collections
            .iter()
            .filter(|collection| collection.collection_type != "view")
        {
            let collection_handle = database_handle.collection::<Document>(&collection.name);
            let collection_name = collection.name.clone();
            let collection_indexes = run_mongodb_future(async move {
                let cursor = collection_handle.list_indexes().await.map_err(|error| {
                    ZqlzError::Driver(format!(
                        "MongoDB listIndexes failed for {}: {}",
                        collection_name, error
                    ))
                })?;
                cursor.try_collect::<Vec<_>>().await.map_err(|error| {
                    ZqlzError::Driver(format!("MongoDB index cursor failed: {}", error))
                })
            })
            .await
            .unwrap_or_default();

            for index in collection_indexes {
                let keys_json = Self::document_to_json(&index.keys);
                let options_json =
                    serde_json::to_value(&index.options).unwrap_or(serde_json::Value::Null);
                let options = index.options.as_ref();
                let name = options
                    .and_then(|options| options.name.clone())
                    .unwrap_or_else(|| index.keys.keys().cloned().collect::<Vec<_>>().join("_"));
                indexes.push(DocumentIndexInfo {
                    database: database.to_string(),
                    collection: collection.name.clone(),
                    name,
                    keys_json,
                    options_json,
                    unique: options.and_then(|options| options.unique).unwrap_or(false),
                    sparse: options.and_then(|options| options.sparse).unwrap_or(false),
                    ttl_seconds: options
                        .and_then(|options| options.expire_after)
                        .map(|duration| duration.as_secs().min(i64::MAX as u64) as i64),
                    partial_filter_json: options
                        .and_then(|options| options.partial_filter_expression.as_ref())
                        .map(Self::document_to_json),
                    collation_json: options
                        .and_then(|options| options.collation.as_ref())
                        .and_then(|collation| serde_json::to_value(collation).ok()),
                    kind: Self::index_kind(&index.keys),
                });
            }
        }

        let mut functions = Vec::new();
        if collections
            .iter()
            .any(|collection| collection.name == "system.js")
        {
            let system_js = database_handle.collection::<Document>("system.js");
            let function_docs = run_mongodb_future(async move {
                let cursor = system_js.find(bson::doc! {}).await.map_err(|error| {
                    ZqlzError::Driver(format!("MongoDB system.js query failed: {}", error))
                })?;
                cursor
                    .try_collect::<Vec<Document>>()
                    .await
                    .map_err(|error| {
                        ZqlzError::Driver(format!("MongoDB system.js cursor failed: {}", error))
                    })
            })
            .await
            .unwrap_or_default();

            for document in function_docs {
                let name = document
                    .get_str("_id")
                    .ok()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "<anonymous>".to_string());
                let body = document
                    .get("value")
                    .map(|value| match value {
                        Bson::JavaScriptCode(code) => code.clone(),
                        Bson::JavaScriptCodeWithScope(code) => code.code.clone(),
                        Bson::String(code) => code.clone(),
                        other => other.to_string(),
                    })
                    .unwrap_or_default();
                functions.push(DocumentFunctionInfo {
                    database: database.to_string(),
                    name,
                    body,
                });
            }
        }

        let gridfs_buckets = Self::gridfs_buckets_from_collections(database, &collections);

        let users = self
            .run_document_admin_command(database, bson::doc! { "usersInfo": 1 }, "user", "users")
            .await;
        let roles = self
            .run_document_admin_command(
                database,
                bson::doc! { "rolesInfo": 1, "showPrivileges": true },
                "role",
                "roles",
            )
            .await;
        let (search_indexes, vector_indexes) = self
            .list_search_index_metadata(database, &collections)
            .await;
        let mut server = Vec::new();
        for command in Self::server_metadata_commands() {
            server.extend(
                self.run_document_admin_command("admin", command, "server", "")
                    .await,
            );
        }
        let mut sharding = self
            .run_document_admin_command(
                "admin",
                bson::doc! { "listShards": 1 },
                "sharding",
                "shards",
            )
            .await;
        sharding.extend(self.list_sharding_metadata(database).await);

        Ok(DocumentDatabaseObjects {
            collections,
            indexes,
            functions,
            gridfs_buckets,
            users,
            roles,
            search_indexes,
            vector_indexes,
            server,
            sharding,
        })
    }

    async fn query_documents(&self, request: DocumentQueryRequest) -> Result<QueryResult> {
        self.ensure_not_closed()?;
        let start = Instant::now();
        let collection = self
            .client
            .database(&request.database)
            .collection::<Document>(&request.collection);
        let filter = Self::parse_document_json(request.filter_json.as_deref())?;
        let mut options = FindOptions::default();
        options.skip = Some(request.skip);
        options.limit = Some(request.limit.min(i64::MAX as u64) as i64);
        options.projection = Some(Self::parse_document_json(
            request.projection_json.as_deref(),
        )?)
        .filter(|document| !document.is_empty());
        options.sort = Some(Self::parse_document_json(request.sort_json.as_deref())?)
            .filter(|document| !document.is_empty());

        let documents = run_mongodb_future(async move {
            let cursor = collection
                .find(filter)
                .with_options(options)
                .await
                .map_err(|error| ZqlzError::Driver(format!("MongoDB find failed: {}", error)))?;
            cursor
                .try_collect::<Vec<Document>>()
                .await
                .map_err(|error| ZqlzError::Driver(format!("MongoDB cursor failed: {}", error)))
        })
        .await?;
        Ok(Self::documents_to_query_result(
            documents,
            start.elapsed().as_millis() as u64,
        ))
    }

    async fn count_documents(
        &self,
        database: &str,
        collection: &str,
        filter_json: Option<&str>,
    ) -> Result<u64> {
        self.ensure_not_closed()?;
        let collection = self
            .client
            .database(database)
            .collection::<Document>(collection);
        let filter = Self::parse_document_json(filter_json)?;
        run_mongodb_future(async move {
            collection
                .count_documents(filter)
                // An exact count scans every match, which must not hold up the page.
                .max_time(std::time::Duration::from_secs(2))
                .await
                .map_err(|error| ZqlzError::Driver(format!("MongoDB count failed: {}", error)))
        })
        .await
    }

    async fn is_document_view(&self, database: &str, collection: &str) -> Result<bool> {
        self.ensure_not_closed()?;
        let database = self.client.database(database);
        let filter = bson::doc! { "name": collection };
        run_mongodb_future(async move {
            let mut cursor = database
                .list_collections()
                .filter(filter)
                .await
                .map_err(|error| {
                    ZqlzError::Driver(format!("Failed to list MongoDB collections: {}", error))
                })?;
            let exists = cursor.advance().await.map_err(|error| {
                ZqlzError::Driver(format!(
                    "Failed to read MongoDB collection metadata: {}",
                    error
                ))
            })?;
            if !exists {
                return Ok(false);
            }
            let specification = cursor.deserialize_current().map_err(|error| {
                ZqlzError::Driver(format!(
                    "Failed to parse MongoDB collection metadata: {}",
                    error
                ))
            })?;
            Ok(matches!(
                specification.collection_type,
                CollectionType::View
            ))
        })
        .await
    }

    async fn aggregate_documents(&self, request: DocumentAggregateRequest) -> Result<QueryResult> {
        self.ensure_not_closed()?;
        let start = Instant::now();
        let collection = self
            .client
            .database(&request.database)
            .collection::<Document>(&request.collection);
        let mut pipeline = Self::parse_pipeline_json(&request.pipeline_json)?;
        if request.limit > 0 {
            pipeline.push(bson::doc! { "$limit": request.limit.min(i64::MAX as u64) as i64 });
        }
        let documents = run_mongodb_future(async move {
            let cursor = collection.aggregate(pipeline).await.map_err(|error| {
                ZqlzError::Driver(format!("MongoDB aggregate failed: {}", error))
            })?;
            cursor
                .try_collect::<Vec<Document>>()
                .await
                .map_err(|error| ZqlzError::Driver(format!("MongoDB cursor failed: {}", error)))
        })
        .await?;
        Ok(Self::documents_to_query_result(
            documents,
            start.elapsed().as_millis() as u64,
        ))
    }

    async fn get_document(&self, request: DocumentGetRequest) -> Result<String> {
        self.ensure_not_closed()?;
        let collection = self
            .client
            .database(&request.database)
            .collection::<Document>(&request.collection);
        let id = Self::parse_id_json(&request.id_json)?;
        let document = run_mongodb_future(async move {
            collection
                .find_one(bson::doc! { "_id": id })
                .await
                .map_err(|error| ZqlzError::Driver(format!("MongoDB find failed: {}", error)))
        })
        .await?
        .ok_or_else(|| ZqlzError::NotFound("MongoDB document _id".to_string()))?;
        document_model::to_editable_json(&document).map_err(ZqlzError::Driver)
    }

    async fn insert_document(&self, request: DocumentSaveRequest) -> Result<Value> {
        let collection = self
            .client
            .database(&request.database)
            .collection::<Document>(&request.collection);
        let document = Self::parse_required_document_json(&request.document_json, "document")?;
        let result = run_mongodb_future(async move {
            collection
                .insert_one(document)
                .await
                .map_err(|error| Self::format_mongodb_write_error("insert", &error))
        })
        .await?;
        Ok(Self::bson_to_value(&result.inserted_id))
    }

    async fn replace_document(&self, request: DocumentReplaceRequest) -> Result<()> {
        let collection = self
            .client
            .database(&request.database)
            .collection::<Document>(&request.collection);
        let id = Self::parse_id_json(&request.id_json)?;
        let document = Self::parse_required_document_json(&request.document_json, "document")?;
        let expected =
            Self::parse_required_document_json(&request.expected_json, "expected document")?;
        let unchanged = bson::doc! {
            "_id": id,
            "$expr": { "$eq": ["$$ROOT", { "$literal": expected }] },
        };
        let result = run_mongodb_future(async move {
            collection
                .replace_one(unchanged, document)
                .await
                .map_err(|error| Self::format_mongodb_write_error("replace", &error))
        })
        .await?;
        if result.matched_count == 0 {
            return Err(ZqlzError::Driver(
                "The document changed or was deleted after it was opened. Reload it to see the \
                 current version."
                    .to_string(),
            ));
        }
        Ok(())
    }

    async fn update_document_cell(&self, request: DocumentCellUpdateRequest) -> Result<()> {
        let collection = self
            .client
            .database(&request.database)
            .collection::<Document>(&request.collection);
        let id = Self::parse_id_json(&request.id_json)?;
        let value = bson::to_bson(&request.new_value.to_json_value()).unwrap_or(Bson::Null);
        let result = run_mongodb_future(async move {
            collection
                .update_one(
                    bson::doc! { "_id": id },
                    bson::doc! { "$set": { request.field_path: value } },
                )
                .await
                .map_err(|error| Self::format_mongodb_write_error("update", &error))
        })
        .await?;
        if result.matched_count == 0 {
            return Err(ZqlzError::NotFound("MongoDB document _id".to_string()));
        }
        Ok(())
    }

    async fn delete_documents(
        &self,
        request: DocumentDeleteRequest,
    ) -> Result<DocumentDeleteOutcome> {
        let collection = self
            .client
            .database(&request.database)
            .collection::<Document>(&request.collection);
        let mut outcome = DocumentDeleteOutcome::default();
        for id_json in request.ids_json {
            let id = match Self::parse_id_json(&id_json) {
                Ok(id) => id,
                Err(error) => {
                    outcome.errors.push(format!("{}: {}", id_json, error));
                    if !request.continue_on_error {
                        return Ok(outcome);
                    }
                    continue;
                }
            };
            let delete_result = {
                let collection = collection.clone();
                run_mongodb_future(async move {
                    collection
                        .delete_one(bson::doc! { "_id": id })
                        .await
                        .map_err(|error| {
                            ZqlzError::Driver(format!("MongoDB delete failed: {}", error))
                        })
                })
                .await
            };
            match delete_result {
                Ok(result) if result.deleted_count > 0 => outcome.deleted_ids.push(id_json),
                Ok(_) => outcome
                    .errors
                    .push(format!("{}: document not found", id_json)),
                Err(error) => outcome.errors.push(format!("{}: {}", id_json, error)),
            }
            if !outcome.errors.is_empty() && !request.continue_on_error {
                return Ok(outcome);
            }
        }
        Ok(outcome)
    }

    async fn sample_schema(
        &self,
        request: DocumentSchemaSampleRequest,
    ) -> Result<Vec<DocumentInferredField>> {
        if request.sample_size == 0 {
            return Ok(Vec::new());
        }
        let collection = self
            .client
            .database(&request.database)
            .collection::<Document>(&request.collection);
        let sample_size = request.sample_size.min(i32::MAX as u64) as i32;
        run_mongodb_future(async move {
            let cursor = collection
                .aggregate(vec![bson::doc! { "$sample": { "size": sample_size } }])
                .await
                .map_err(|error| {
                    ZqlzError::Driver(format!("MongoDB schema sample failed: {}", error))
                })?;
            let documents = cursor
                .try_collect::<Vec<Document>>()
                .await
                .map_err(|error| ZqlzError::Driver(format!("MongoDB cursor failed: {}", error)))?;
            Ok(infer_schema_from_documents(&documents))
        })
        .await
    }

    async fn get_collection_validator(
        &self,
        database: &str,
        collection: &str,
    ) -> Result<DocumentCollectionValidator> {
        let database_handle = self.client.database(database);
        let database = database.to_owned();
        let collection = collection.to_owned();
        run_mongodb_future(async move {
            let mut cursor = database_handle
                .run_cursor_command(bson::doc! {
                    "listCollections": 1,
                    "filter": { "name": &collection },
                    "nameOnly": false,
                })
                .await
                .map_err(|error| {
                    ZqlzError::Driver(format!(
                        "Failed to read MongoDB collection validator: {error}"
                    ))
                })?;
            let metadata = cursor
                .try_next()
                .await
                .map_err(|error| {
                    ZqlzError::Driver(format!(
                        "Failed to read MongoDB collection metadata: {error}"
                    ))
                })?
                .ok_or_else(|| {
                    ZqlzError::NotFound(format!("MongoDB collection {database}.{collection}"))
                })?;
            let options = metadata.get_document("options").map_err(|error| {
                ZqlzError::Driver(format!("Invalid MongoDB collection metadata: {error}"))
            })?;
            Ok(DocumentCollectionValidator {
                database,
                collection,
                validator_json: options
                    .get("validator")
                    .cloned()
                    .map(Bson::into_canonical_extjson),
                validation_level: options.get_str("validationLevel").ok().map(str::to_owned),
                validation_action: options.get_str("validationAction").ok().map(str::to_owned),
            })
        })
        .await
    }

    async fn set_collection_validator(
        &self,
        request: DocumentCollectionValidatorUpdate,
    ) -> Result<()> {
        let database = self.client.database(&request.database);
        let command = validator_command(request)?;
        run_mongodb_future(async move {
            database.run_command(command).await.map_err(|error| {
                ZqlzError::Driver(format!(
                    "Failed to apply MongoDB collection validator: {error}"
                ))
            })?;
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod schema_tests {
    use super::*;
    use bson::doc;

    #[test]
    fn infers_dotted_paths_and_distinguishes_missing_and_null() {
        let fields = infer_schema_from_documents(&[
            doc! { "profile": { "contact": { "email": "a@example.test" }, "present": true } },
            doc! { "profile": { "contact": { "email": Bson::Null } } },
            doc! { "profile": { "contact": {} } },
            doc! {},
        ]);
        let field = |name| {
            fields
                .iter()
                .find(|field| field.name == name)
                .expect("inferred path")
        };
        assert_eq!(field("profile").types, ["document"]);
        assert_eq!(field("profile.contact").occurrence_count, 3);
        let email = field("profile.contact.email");
        assert_eq!(email.sample_size, 4);
        assert_eq!(email.occurrence_count, 2);
        assert_eq!(email.prevalence_percent(), 50.0);
        assert_eq!(
            email.type_counts,
            BTreeMap::from([("null".into(), 1), ("string".into(), 1)])
        );
        assert!(!email.is_required);
    }

    #[test]
    fn counts_array_elements_by_type_and_array_paths_once_per_document() {
        let fields = infer_schema_from_documents(&[
            doc! {
                "values": [Bson::Int32(1), Bson::Int64(2), Bson::String("three".into())],
                "items": [{ "code": 1 }, { "code": 3 }],
                "matrix": [[1, 2]],
            },
            doc! { "values": [], "items": [{ "name": "uncoded" }], "matrix": [] },
        ]);
        let field = |name| {
            fields
                .iter()
                .find(|field| field.name == name)
                .expect("inferred path")
        };
        assert!(field("values").is_required);
        assert_eq!(field("values").prevalence_percent(), 100.0);
        assert_eq!(field("values[]").types, ["int", "long", "string"]);
        assert_eq!(field("values[]").occurrence_count, 1);
        assert!(field("items[]").is_required);
        assert_eq!(field("items[]").type_counts.get("document"), Some(&3));
        assert_eq!(field("items[].code").type_counts.get("int"), Some(&2));
        assert_eq!(field("items[].code").occurrence_count, 1);
        assert!(!field("items[].code").is_required);
        assert_eq!(field("matrix[]").types, ["array"]);
        assert_eq!(field("matrix[][]").type_counts.get("int"), Some(&2));
    }

    #[test]
    fn infers_no_fields_for_an_empty_sample() {
        assert!(infer_schema_from_documents(&[]).is_empty());
        assert!(infer_schema_from_documents(&[Document::new()]).is_empty());
    }

    #[test]
    fn validator_command_distinguishes_omission_from_clear_and_rejects_non_objects() -> Result<()> {
        let mut request = DocumentCollectionValidatorUpdate {
            database: "test".into(),
            collection: "items".into(),
            validator_json: None,
            validation_level: None,
            validation_action: None,
        };
        assert_eq!(
            validator_command(request.clone())?,
            doc! { "collMod": "items" }
        );
        request.validator_json = Some(serde_json::json!({}));
        assert_eq!(
            validator_command(request.clone())?,
            doc! { "collMod": "items", "validator": {} }
        );
        request.validator_json = Some(serde_json::json!([1, 2]));
        assert!(validator_command(request).is_err());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable local MongoDB (ZQLZ_TEST_MONGODB_URI)"]
    async fn samples_schema_and_round_trips_validator_on_live_mongodb()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let uri = std::env::var("ZQLZ_TEST_MONGODB_URI")?;
        let client = Client::with_uri_str(uri).await?;
        let database_name = format!("zqlz_schema_test_{}", ObjectId::new().to_hex());
        let connection = MongoDbConnection::new(client.clone(), database_name.clone());
        let database = client.database(&database_name);
        let result = async {
            let collection_name = "items.dotted";
            let collection = database.collection::<Document>(collection_name);
            collection.insert_many([
                doc! { "name": "first", "details": { "tags": ["x", "y"] } },
                doc! { "name": "second" },
            ]).await?;
            let fields = connection.sample_schema(DocumentSchemaSampleRequest {
                database: database_name.clone(),
                collection: collection_name.into(),
                sample_size: 50,
            }).await?;
            assert!(fields.iter().any(|field| field.name == "details.tags[]"
                && field.sample_size == 2 && field.occurrence_count == 1));

            let current = connection.get_collection_validator(&database_name, collection_name).await?;
            assert_eq!(current.validator_json, None);
            assert!(matches!(
                connection.get_collection_validator(&database_name, "not-found").await,
                Err(ZqlzError::NotFound(_))
            ));

            let rule = serde_json::json!({ "$jsonSchema": {
                "bsonType": "object", "required": ["name"],
                "properties": { "name": { "bsonType": "string", "minLength": { "$numberInt": "1" } } }
            } });
            let mut request = DocumentCollectionValidatorUpdate {
                database: database_name.clone(),
                collection: collection_name.into(),
                validator_json: Some(rule.clone()),
                validation_level: Some("strict".into()),
                validation_action: Some("error".into()),
            };
            connection.set_collection_validator(request.clone()).await?;
            let current = connection.get_collection_validator(&database_name, collection_name).await?;
            assert_eq!(current.validator_json, Some(rule));
            assert_eq!(current.validation_level.as_deref(), Some("strict"));
            assert_eq!(current.validation_action.as_deref(), Some("error"));
            assert!(collection.insert_one(doc! { "name": 123 }).await.is_err());

            request.validator_json = Some(serde_json::json!({}));
            connection.set_collection_validator(request).await?;
            collection.insert_one(doc! { "name": 123 }).await?;
            Ok::<(), Box<dyn std::error::Error>>(())
        }.await;
        let cleanup = database.drop().await;
        result?;
        cleanup?;
        Ok(())
    }
}

#[cfg(test)]
mod gridfs_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn gridfs_filename_filter_is_literal_and_case_insensitive() {
        assert!(gridfs_filter(None).is_empty());
        assert!(gridfs_filter(Some("")).is_empty());
        assert_eq!(
            gridfs_filter(Some("Report (1).*")),
            bson::doc! { "filename": { "$regex": r"Report \(1\)\.\*", "$options": "i" } }
        );
    }

    #[test]
    fn gridfs_ids_and_metadata_preserve_bson_types() -> Result<()> {
        let hex = "507f1f77bcf86cd799439011";
        let object_id = ObjectId::parse_str(hex).expect("fixture is a valid ObjectId");
        assert_eq!(gridfs_id(json!(hex))?, Bson::ObjectId(object_id));
        assert_eq!(
            gridfs_id(json!({ "$oid": hex }))?,
            Bson::ObjectId(object_id)
        );
        assert_eq!(gridfs_id(json!("named"))?, Bson::String("named".into()));
        assert_eq!(gridfs_id(json!(42))?, Bson::Int32(42));
        assert!(gridfs_id(json!({ "$oid": "bad" })).is_err());
        assert!(gridfs_id(json!({ "$ne": "other" })).is_err());

        let file = bson::from_document(bson::doc! {
            "_id": hex, "filename": "fixture.txt", "length": 42_i64, "chunkSize": 16,
            "uploadDate": bson::DateTime::from_millis(0),
            "metadata": { "contentType": "text/plain", "owner": "test" },
        })
        .expect("fixture is a GridFS file");
        let info = gridfs_file_info(file);
        assert_eq!(info.id, hex);
        assert_eq!(gridfs_id(info.id_json)?, Bson::String(hex.into()));
        assert_eq!(info.filename, "fixture.txt");
        assert_eq!(info.length, 42);
        assert_eq!(info.chunk_size, 16);
        assert_eq!(info.upload_date.as_deref(), Some("1970-01-01T00:00:00Z"));
        assert_eq!(info.content_type.as_deref(), Some("text/plain"));
        assert_eq!(
            info.metadata,
            Some(json!({"contentType": "text/plain", "owner": "test"}))
        );
        Ok(())
    }

    #[test]
    fn gridfs_upload_uses_written_metadata_when_readback_is_unavailable() -> Result<()> {
        let id = Bson::ObjectId(ObjectId::new());
        for readback in [Ok(None), Err(MongoError::custom("read unavailable"))] {
            let file = uploaded_gridfs_file_info(readback, || {
                gridfs_file_info_from_parts(
                    id.clone(),
                    "empty.txt".into(),
                    0,
                    GRIDFS_DEFAULT_CHUNK_SIZE_BYTES,
                    None,
                    Some(bson::doc! { "contentType": "text/plain" }),
                )
            });
            assert_eq!(gridfs_id(file.id_json)?, id);
            assert_eq!(file.filename, "empty.txt");
            assert_eq!(file.length, 0);
            assert_eq!(file.chunk_size, GRIDFS_DEFAULT_CHUNK_SIZE_BYTES);
            assert_eq!(file.upload_date, None);
            assert_eq!(file.content_type.as_deref(), Some("text/plain"));
            assert_eq!(file.metadata, Some(json!({ "contentType": "text/plain" })));
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires ZQLZ_GRIDFS_TEST_URI pointing to a disposable MongoDB server"]
    async fn gridfs_live_round_trip() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let uri = std::env::var("ZQLZ_GRIDFS_TEST_URI")?;
        let database = format!("zqlz_gridfs_test_{}", Uuid::new_v4().simple());
        let bucket = "test.assets".to_string();
        let client = Client::with_uri_str(uri).await?;
        let connection = MongoDbConnection::new(client.clone(), database.clone());
        let directory = std::env::temp_dir().join(&database);
        tokio::fs::create_dir(&directory).await?;
        let source = directory.join("source.bin");
        let destination = directory.join("destination.bin");
        let payload = vec![137; TRANSFER_BUFFER_BYTES * 3 + 1];
        tokio::fs::write(&source, &payload).await?;
        let upload = GridFsUploadRequest {
            database: database.clone(),
            bucket: bucket.clone(),
            filename: "Report [1].bin".into(),
            local_path: source,
            chunk_size_bytes: Some(128 * 1024),
            metadata: Some(json!({"contentType": "application/octet-stream"})),
        };
        let list = GridFsListRequest {
            database: database.clone(),
            bucket: bucket.clone(),
            filename_filter: Some("report [1]".into()),
            limit: Some(1),
            skip: None,
        };
        let cancelled = Arc::new(AtomicBool::new(false));
        let callback: GridFsProgressCallback = Arc::new({
            let cancelled = cancelled.clone();
            move |progress| {
                if progress.bytes_transferred > 0 {
                    cancelled.store(true, Ordering::Relaxed);
                }
            }
        });
        assert_eq!(
            connection
                .list_gridfs_files(list.clone())
                .await?
                .total_count,
            Some(0)
        );
        assert!(matches!(
            connection
                .upload_gridfs_file(upload.clone(), cancelled.clone(), Some(callback.clone()))
                .await,
            Err(ZqlzError::Cancelled)
        ));
        let database_handle = client.database(&database);
        let chunks = database_handle.collection::<Document>(&format!("{bucket}.chunks"));
        assert_eq!(chunks.count_documents(Document::new()).await?, 0);
        let file = connection
            .upload_gridfs_file(upload, Arc::default(), None)
            .await?;
        assert_eq!(file.length, payload.len() as u64);
        assert_eq!(
            file.content_type.as_deref(),
            Some("application/octet-stream")
        );
        let listed = connection.list_gridfs_files(list.clone()).await?;
        assert_eq!(listed.total_count, Some(1));
        assert_eq!(listed.files, vec![file.clone()]);
        let download = GridFsDownloadRequest {
            database: database.clone(),
            bucket: bucket.clone(),
            file_id: file.id_json.clone(),
            destination_path: destination.clone(),
        };
        tokio::fs::write(&destination, b"keep").await?;
        cancelled.store(false, Ordering::Relaxed);
        assert!(matches!(
            connection
                .download_gridfs_file(download.clone(), cancelled, Some(callback))
                .await,
            Err(ZqlzError::Cancelled)
        ));
        assert_eq!(tokio::fs::read(&destination).await?, b"keep");
        let mut entries = tokio::fs::read_dir(&directory).await?;
        while let Some(entry) = entries.next_entry().await? {
            assert!(!entry.file_name().to_string_lossy().ends_with(".part"));
        }
        assert_eq!(
            connection
                .download_gridfs_file(download, Arc::default(), None)
                .await?,
            payload.len() as u64,
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            let permissions = tokio::fs::metadata(&destination).await?.permissions();
            assert_eq!(permissions.mode() & 0o777, 0o600);
        }
        assert_eq!(tokio::fs::read(destination).await?, payload);
        connection
            .delete_gridfs_file(GridFsDeleteRequest {
                database: database.clone(),
                bucket,
                file_id: file.id_json,
            })
            .await?;
        assert!(connection.list_gridfs_files(list).await?.files.is_empty());
        assert_eq!(chunks.count_documents(Document::new()).await?, 0);
        database_handle.drop().await?;
        tokio::fs::remove_dir_all(directory).await?;
        Ok(())
    }
}
