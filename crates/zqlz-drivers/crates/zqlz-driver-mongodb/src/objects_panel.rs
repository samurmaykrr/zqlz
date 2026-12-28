use std::collections::HashSet;

use zqlz_core::{
    DocumentAdminObjectInfo, DocumentCollectionInfo, DocumentDatabaseObjects, DocumentFunctionInfo,
    DocumentGridFsBucketInfo, DocumentIndexInfo, ObjectFormMode, ObjectsPanelAction,
    ObjectsPanelColumn, ObjectsPanelData, ObjectsPanelManifest, ObjectsPanelObjectKind,
    ObjectsPanelObjectRef, ObjectsPanelRow,
};

fn document_objects_panel_columns() -> Vec<ObjectsPanelColumn> {
    vec![
        ObjectsPanelColumn::new("name", "Name")
            .width(300.0)
            .min_width(150.0)
            .resizable(true)
            .sortable(),
        ObjectsPanelColumn::new("database", "Database")
            .width(180.0)
            .min_width(120.0)
            .resizable(true)
            .sortable(),
        ObjectsPanelColumn::new("type", "Type")
            .width(120.0)
            .min_width(80.0)
            .resizable(true)
            .sortable(),
        ObjectsPanelColumn::new("options", "Options")
            .width(180.0)
            .min_width(120.0)
            .resizable(true)
            .sortable(),
        ObjectsPanelColumn::new("document_count", "Documents")
            .width(100.0)
            .min_width(70.0)
            .resizable(false)
            .sortable()
            .text_right(),
        ObjectsPanelColumn::new("index_count", "Indexes")
            .width(80.0)
            .min_width(60.0)
            .resizable(false)
            .sortable()
            .text_right(),
        ObjectsPanelColumn::new("size", "Size")
            .width(90.0)
            .min_width(60.0)
            .resizable(false)
            .sortable()
            .text_right(),
    ]
}

pub fn document_databases_and_objects(objects: &DocumentDatabaseObjects) -> ObjectsPanelData {
    let columns = document_objects_panel_columns();
    let mut rows = Vec::new();
    let DocumentDatabaseObjects {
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
    } = objects;

    for collection in collections {
        let mut values = std::collections::BTreeMap::new();
        values.insert("name".to_string(), collection.name.clone());
        values.insert("database".to_string(), collection.database.clone());
        values.insert("type".to_string(), collection.collection_type.clone());
        let watchable = if collection.supports_change_streams() {
            "yes"
        } else {
            "no"
        };
        values.insert("watchable".to_string(), watchable.to_string());
        values.insert(
            "options".to_string(),
            document_collection_options_summary(collection),
        );
        values.insert(
            "document_count".to_string(),
            collection
                .document_count
                .map(|count| count.to_string())
                .unwrap_or_else(|| "-".to_string()),
        );
        values.insert(
            "index_count".to_string(),
            collection
                .index_count
                .map(|count| count.to_string())
                .unwrap_or_else(|| "-".to_string()),
        );
        values.insert(
            "size".to_string(),
            collection
                .size_bytes
                .map(format_size)
                .unwrap_or_else(|| "-".to_string()),
        );

        let object_type = if collection.collection_type == "view" {
            "document_view"
        } else {
            "document_collection"
        };
        rows.push(ObjectsPanelRow {
            name: collection.name.clone(),
            schema: None,
            object_type: object_type.to_string(),
            object_ref: Some(
                ObjectsPanelObjectRef::new(object_type, collection.name.clone())
                    .with_database_option(Some(collection.database.clone())),
            ),
            values,
            redis_database_index: None,
            key_value_info: None,
        });
    }

    for index in indexes {
        push_document_index_row(&mut rows, index);
    }

    for function in functions {
        push_document_function_row(&mut rows, function);
    }

    for bucket in gridfs_buckets {
        push_document_gridfs_row(&mut rows, bucket);
    }

    for object in users {
        push_document_admin_row(&mut rows, object, "document_user");
    }

    for object in roles {
        push_document_admin_row(&mut rows, object, "document_role");
    }

    for object in search_indexes {
        push_document_admin_row(&mut rows, object, "document_search_index");
    }

    for object in vector_indexes {
        push_document_admin_row(&mut rows, object, "document_vector_index");
    }

    for object in server {
        push_document_admin_row(&mut rows, object, "document_server");
    }

    for object in sharding {
        push_document_admin_row(&mut rows, object, "document_sharding");
    }

    let mut identities = HashSet::new();
    rows.retain(|row| {
        row.object_ref
            .as_ref()
            .is_none_or(|object_ref| identities.insert(object_ref.identity_key.clone()))
    });

    ObjectsPanelData { columns, rows }
}

fn document_collection_options_summary(collection: &DocumentCollectionInfo) -> String {
    let mut options = Vec::new();
    if collection.validator_json.is_some() {
        options.push("validator");
    }
    if collection.collation_json.is_some() {
        options.push("collation");
    }
    if collection.timeseries_json.is_some() {
        options.push("time-series");
    }
    if collection
        .options_json
        .as_ref()
        .and_then(|options| options.get("capped"))
        .and_then(|value| value.as_bool())
        .unwrap_or(false)
    {
        options.push("capped");
    }
    if collection.clustered_index_json.is_some() {
        options.push("clustered");
    }
    if collection.change_stream_pre_and_post_images == Some(true) {
        options.push("pre/post-images");
    }

    if options.is_empty() {
        "-".to_string()
    } else {
        options.join(", ")
    }
}

fn document_index_options_summary(index: &DocumentIndexInfo) -> String {
    let mut options = Vec::new();
    if index.unique {
        options.push("unique");
    }
    if index.sparse {
        options.push("sparse");
    }
    if index.ttl_seconds.is_some() {
        options.push("ttl");
    }
    if index.partial_filter_json.is_some() {
        options.push("partial");
    }
    if index.collation_json.is_some() {
        options.push("collation");
    }
    for option_name in ["wildcardProjection", "weights", "hidden"] {
        if index.options_json.get(option_name).is_some() {
            options.push(option_name);
        }
    }

    if options.is_empty() {
        "-".to_string()
    } else {
        options.join(", ")
    }
}

fn document_admin_options_summary(object: &DocumentAdminObjectInfo) -> String {
    if let Some(reason) = &object.unavailable_reason {
        return document_admin_error_state(reason).to_string();
    }

    let mut options = Vec::new();
    if object
        .details_json
        .get("roles")
        .and_then(|value| value.as_array())
        .is_some_and(|roles| !roles.is_empty())
    {
        options.push("roles");
    }
    if object
        .details_json
        .get("privileges")
        .and_then(|value| value.as_array())
        .is_some_and(|privileges| !privileges.is_empty())
    {
        options.push("privileges");
    }
    if object.details_json.get("latestDefinition").is_some()
        || object.details_json.get("mappings").is_some()
        || object.details_json.get("synonyms").is_some()
    {
        options.push("definition");
    }
    if object.details_json.get("key").is_some() {
        options.push("shard key");
    }
    if object.details_json.get("chunks").is_some() || object.details_json.get("chunk").is_some() {
        options.push("chunks");
    }
    if object.details_json.get("zones").is_some() || object.details_json.get("zone").is_some() {
        options.push("zones");
    }
    if object.kind == "server" && !object.details_json.is_null() {
        options.push("metadata");
    }

    if options.is_empty() {
        "-".to_string()
    } else {
        options.join(", ")
    }
}

fn document_admin_error_state(reason: &str) -> &'static str {
    let reason = reason.to_ascii_lowercase();
    let command_code = reason.split_once("error code ").and_then(|(_, rest)| {
        rest.split(|character: char| !character.is_ascii_digit())
            .next()?
            .parse::<u32>()
            .ok()
    });
    if command_code == Some(13)
        || reason.contains("unauthorized")
        || reason.contains("not authorized")
    {
        "unauthorized"
    } else if command_code == Some(59)
        || [
            "commandnotfound",
            "not supported",
            "$listsearchindexes",
            "not running with --shardsvr",
            "no such command",
        ]
        .iter()
        .any(|message| reason.contains(message))
    {
        "unsupported"
    } else {
        "unavailable"
    }
}

fn push_document_index_row(rows: &mut Vec<ObjectsPanelRow>, index: &DocumentIndexInfo) {
    let mut values = std::collections::BTreeMap::new();
    values.insert("name".to_string(), index.name.clone());
    values.insert("database".to_string(), index.database.clone());
    values.insert("type".to_string(), format!("index:{}", index.kind));
    values.insert("options".to_string(), document_index_options_summary(index));
    values.insert("document_count".to_string(), "-".to_string());
    values.insert("index_count".to_string(), "-".to_string());
    values.insert("size".to_string(), "-".to_string());

    rows.push(ObjectsPanelRow {
        name: index.name.clone(),
        schema: Some(index.collection.clone()),
        object_type: "document_index".to_string(),
        object_ref: Some(
            ObjectsPanelObjectRef::new("document_index", index.name.clone())
                .with_database_option(Some(index.database.clone()))
                .with_schema_option(Some(index.collection.clone())),
        ),
        values,
        redis_database_index: None,
        key_value_info: None,
    });
}

fn push_document_function_row(rows: &mut Vec<ObjectsPanelRow>, function: &DocumentFunctionInfo) {
    let mut values = std::collections::BTreeMap::new();
    values.insert("name".to_string(), function.name.clone());
    values.insert("database".to_string(), function.database.clone());
    values.insert("type".to_string(), "function".to_string());
    values.insert("options".to_string(), "-".to_string());
    values.insert("document_count".to_string(), "-".to_string());
    values.insert("index_count".to_string(), "-".to_string());
    values.insert("size".to_string(), "-".to_string());

    rows.push(ObjectsPanelRow {
        name: function.name.clone(),
        schema: Some("system.js".to_string()),
        object_type: "document_function".to_string(),
        object_ref: Some(
            ObjectsPanelObjectRef::new("document_function", function.name.clone())
                .with_database_option(Some(function.database.clone()))
                .with_schema_option(Some("system.js".to_string())),
        ),
        values,
        redis_database_index: None,
        key_value_info: None,
    });
}

fn push_document_gridfs_row(rows: &mut Vec<ObjectsPanelRow>, bucket: &DocumentGridFsBucketInfo) {
    let mut values = std::collections::BTreeMap::new();
    values.insert("name".to_string(), bucket.name.clone());
    values.insert("database".to_string(), bucket.database.clone());
    values.insert("type".to_string(), "gridfs_bucket".to_string());
    values.insert("options".to_string(), "-".to_string());
    values.insert(
        "document_count".to_string(),
        bucket
            .file_count
            .map(|count| count.to_string())
            .unwrap_or_else(|| "-".to_string()),
    );
    values.insert("index_count".to_string(), "-".to_string());
    values.insert(
        "size".to_string(),
        bucket
            .size_bytes
            .map(format_size)
            .unwrap_or_else(|| "-".to_string()),
    );

    rows.push(ObjectsPanelRow {
        name: bucket.name.clone(),
        schema: Some(bucket.files_collection.clone()),
        object_type: "document_gridfs_bucket".to_string(),
        object_ref: Some(
            ObjectsPanelObjectRef::new("document_gridfs_bucket", bucket.name.clone())
                .with_database_option(Some(bucket.database.clone()))
                .with_schema_option(Some(bucket.files_collection.clone())),
        ),
        values,
        redis_database_index: None,
        key_value_info: None,
    });
}

fn push_document_admin_row(
    rows: &mut Vec<ObjectsPanelRow>,
    object: &DocumentAdminObjectInfo,
    object_type: &'static str,
) {
    let (database, schema, name) = match object_type {
        "document_search_index" | "document_vector_index" => {
            let collection = object
                .details_json
                .get("collection")
                .and_then(|value| value.as_str());
            (object.database.as_str(), collection, object.name.as_str())
        }
        "document_sharding" => match (object.kind.as_str(), object.name.as_str()) {
            ("sharded_collection", _) => ("config", Some("collections"), object.name.as_str()),
            ("chunk", _) => ("config", Some("chunks"), object.name.as_str()),
            ("zone", _) => ("config", Some("tags"), object.name.as_str()),
            ("sharding", "config.collections") => ("config", None, "collections"),
            ("sharding", "config.chunks") => ("config", None, "chunks"),
            ("sharding", "config.tags") => ("config", None, "tags"),
            _ => (object.database.as_str(), None, object.name.as_str()),
        },
        _ => (object.database.as_str(), None, object.name.as_str()),
    };
    let mut values = std::collections::BTreeMap::new();
    let display_name = match (object_type, schema) {
        ("document_search_index" | "document_vector_index", Some(collection)) => {
            format!("{collection}.{name}")
        }
        _ => object.name.clone(),
    };
    values.insert("name".to_string(), display_name);
    values.insert("database".to_string(), database.to_string());
    values.insert("type".to_string(), object.kind.clone());
    values.insert(
        "options".to_string(),
        document_admin_options_summary(object),
    );
    values.insert("document_count".to_string(), "-".to_string());
    values.insert("index_count".to_string(), "-".to_string());
    values.insert("size".to_string(), "-".to_string());

    rows.push(ObjectsPanelRow {
        name: name.to_string(),
        schema: schema.map(str::to_string),
        object_type: object_type.to_string(),
        object_ref: Some(
            ObjectsPanelObjectRef::new(object_type, name)
                .with_database_option(Some(database.to_string()))
                .with_schema_option(schema.map(str::to_string)),
        ),
        values,
        redis_database_index: None,
        key_value_info: None,
    });
}

pub fn document_databases_and_objects_with_manifest(
    objects: &DocumentDatabaseObjects,
) -> (ObjectsPanelData, ObjectsPanelManifest) {
    (
        document_databases_and_objects(objects),
        document_objects_panel_manifest(),
    )
}

pub fn document_objects_panel_manifest() -> ObjectsPanelManifest {
    let columns = document_objects_panel_columns();
    let kind = |id: &str, singular, plural, icon, policy| {
        let mut actions = vec![ObjectsPanelAction::new("open", "Open")];
        if matches!(
            policy,
            DocumentRowPolicy::Design | DocumentRowPolicy::Inspect
        ) {
            actions.push(ObjectsPanelAction::new("inspect", "Inspect"));
        }
        if id == "document_collection" {
            actions.push(
                ObjectsPanelAction::new("pro:watch_changes", "Watch Changes")
                    .single_selection()
                    .paid()
                    .only_when("watchable", &["yes"]),
            );
        }
        if id == "document_collection" {
            actions.push(
                ObjectsPanelAction::new("schema_explorer", "Schema & Validator").single_selection(),
            );
        }
        let edit_label = match policy {
            DocumentRowPolicy::Design => Some("Design"),
            DocumentRowPolicy::Edit => Some("Edit"),
            _ => None,
        };
        if let Some(label) = edit_label {
            actions.push(
                ObjectsPanelAction::new("design", label)
                    .single_selection()
                    .object_form(id, ObjectFormMode::Edit),
            );
        }
        actions.extend([
            ObjectsPanelAction::new("copy_name", "Copy Name"),
            ObjectsPanelAction::new("copy_qualified_name", "Copy Qualified Name"),
        ]);
        if matches!(
            policy,
            DocumentRowPolicy::Design | DocumentRowPolicy::Edit | DocumentRowPolicy::Drop
        ) {
            actions.push(
                ObjectsPanelAction::new("delete", "Drop")
                    .destructive()
                    .object_form(id, ObjectFormMode::Drop),
            );
        }
        actions.push(ObjectsPanelAction::new("refresh", "Refresh"));

        ObjectsPanelObjectKind::new(id, singular, plural)
            .icon_key(icon)
            .columns(columns.clone())
            .row_actions(actions)
            .default_row_action("open")
    };

    use DocumentRowPolicy::{Design, Drop, Edit, Inspect, ReadOnly};
    ObjectsPanelManifest {
        object_kinds: vec![
            kind(
                "document_collection",
                "Collection",
                "Collections",
                "table",
                Design,
            ),
            kind("document_view", "View", "Views", "view", Design),
            kind("document_index", "Index", "Indexes", "index", Drop),
            kind(
                "document_function",
                "Stored Function",
                "Stored Functions",
                "function",
                ReadOnly,
            )
            .advanced(),
            kind(
                "document_gridfs_bucket",
                "GridFS Bucket",
                "GridFS Buckets",
                "schema",
                Inspect,
            )
            .advanced(),
            kind("document_user", "User", "Users", "policy", Edit).advanced(),
            kind("document_role", "Role", "Roles", "policy", Edit).advanced(),
            kind(
                "document_search_index",
                "Search Index",
                "Search Indexes",
                "index",
                ReadOnly,
            )
            .advanced(),
            kind(
                "document_vector_index",
                "Vector Index",
                "Vector Indexes",
                "index",
                ReadOnly,
            )
            .advanced(),
            kind(
                "document_server",
                "Server Command",
                "Server Commands",
                "foreign_server",
                ReadOnly,
            )
            .advanced(),
            kind(
                "document_sharding",
                "Sharding Entry",
                "Sharding Entries",
                "schema",
                ReadOnly,
            )
            .advanced(),
        ],
        toolbar_actions: vec![
            ObjectsPanelAction::new("refresh", "Refresh")
                .icon_key("refresh")
                .refreshes_objects_panel(),
            ObjectsPanelAction::new("new_document_collection", "New Collection")
                .icon_key("create")
                .object_form("document_collection", ObjectFormMode::Create),
            ObjectsPanelAction::new("new_document_view", "New View")
                .icon_key("create")
                .object_form("document_view", ObjectFormMode::Create),
            ObjectsPanelAction::new("new_document_index", "New Index")
                .icon_key("create")
                .object_form("document_index", ObjectFormMode::Create),
            ObjectsPanelAction::new("new_document_user", "New User")
                .icon_key("create")
                .object_form("document_user", ObjectFormMode::Create),
            ObjectsPanelAction::new("new_document_role", "New Role")
                .icon_key("create")
                .object_form("document_role", ObjectFormMode::Create),
        ],
    }
}

enum DocumentRowPolicy {
    Design,
    Drop,
    Edit,
    Inspect,
    ReadOnly,
}

fn format_size(bytes: u64) -> String {
    const UNITS: [&str; 4] = ["B", "KB", "MB", "GB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zqlz_core::format_qualified_object_name;

    #[test]
    fn empty_catalog_retains_all_mongodb_object_kinds() -> zqlz_core::Result<()> {
        let (data, manifest) =
            document_databases_and_objects_with_manifest(&DocumentDatabaseObjects::default());
        assert!(data.rows.is_empty());
        manifest.validate()?;
        assert_eq!(
            manifest
                .object_kinds
                .iter()
                .map(|kind| kind.id.as_str())
                .collect::<Vec<_>>(),
            [
                "document_collection",
                "document_view",
                "document_index",
                "document_function",
                "document_gridfs_bucket",
                "document_user",
                "document_role",
                "document_search_index",
                "document_vector_index",
                "document_server",
                "document_sharding",
            ]
        );
        for kind in &manifest.object_kinds {
            assert!(!kind.columns.is_empty());
            assert!(kind.icon_key.is_some());
            assert_eq!(kind.default_row_action_id.as_deref(), Some("open"));
        }
        Ok(())
    }

    #[test]
    fn schema_explorer_is_a_single_collection_action() {
        let manifest = document_objects_panel_manifest();
        for kind in &manifest.object_kinds {
            let actions = kind
                .row_actions
                .iter()
                .filter(|action| action.id == "schema_explorer")
                .collect::<Vec<_>>();
            if kind.id == "document_collection" {
                assert!(
                    matches!(actions.as_slice(), [action] if action.label == "Schema & Validator"
                        && action.requires_single_selection)
                );
            } else {
                assert!(actions.is_empty(), "{}", kind.id);
            }
        }
    }

    fn admin_object(database: &str, kind: &str, name: &str) -> DocumentAdminObjectInfo {
        DocumentAdminObjectInfo {
            database: database.to_string(),
            kind: kind.to_string(),
            name: name.to_string(),
            details_json: serde_json::Value::Null,
            unavailable_reason: None,
        }
    }

    #[test]
    fn catalog_qualifies_objects_using_native_database_and_collection() {
        let search_index = |database, collection| DocumentAdminObjectInfo {
            details_json: serde_json::json!({ "collection": collection }),
            ..admin_object(database, "search_index", "text.index")
        };
        let server = admin_object("admin", "server", "buildInfo");
        let data = document_databases_and_objects(&DocumentDatabaseObjects {
            functions: vec![DocumentFunctionInfo {
                database: "app".to_string(),
                name: "format".to_string(),
                body: String::new(),
            }],
            gridfs_buckets: vec![DocumentGridFsBucketInfo {
                database: "app".to_string(),
                name: "fs".to_string(),
                files_collection: "fs.files".to_string(),
                chunks_collection: "fs.chunks".to_string(),
                file_count: None,
                size_bytes: None,
            }],
            users: vec![admin_object("app", "user", "reporter")],
            roles: vec![admin_object("app", "role", "reader")],
            search_indexes: vec![
                search_index("app", "first.collection"),
                search_index("app", "second.collection"),
                search_index("other", "first.collection"),
            ],
            vector_indexes: vec![DocumentAdminObjectInfo {
                details_json: serde_json::json!({ "collection": "first.collection" }),
                ..admin_object("app", "vector_search_index", "vectors")
            }],
            server: vec![server.clone(), server],
            sharding: vec![
                admin_object("admin", "sharding", "listShards"),
                admin_object("app", "sharded_collection", "app.orders"),
                admin_object("app", "chunk", "app.orders chunk 0"),
                admin_object("app", "zone", "app.orders zone east"),
            ],
            ..Default::default()
        });
        let names: Vec<_> = data
            .rows
            .iter()
            .filter_map(|row| {
                let object_ref = row.object_ref.as_ref()?;
                assert_eq!(row.schema, object_ref.schema);
                assert_eq!(row.name, object_ref.name);
                Some(format_qualified_object_name(object_ref))
            })
            .collect();
        assert_eq!(
            names,
            [
                "app.system.js.format",
                "app.fs.files.fs",
                "app.reporter",
                "app.reader",
                "app.first.collection.text.index",
                "app.second.collection.text.index",
                "other.first.collection.text.index",
                "app.first.collection.vectors",
                "admin.buildInfo",
                "admin.listShards",
                "config.collections.app.orders",
                "config.chunks.app.orders chunk 0",
                "config.tags.app.orders zone east",
            ]
        );
    }

    #[test]
    fn only_collections_offer_watch_changes() {
        let manifest = document_objects_panel_manifest();
        let watching: Vec<_> = manifest
            .object_kinds
            .iter()
            .filter(|kind| {
                kind.row_actions
                    .iter()
                    .any(|action| action.id == "pro:watch_changes")
            })
            .map(|kind| kind.id.as_str())
            .collect();
        assert_eq!(watching, ["document_collection"]);
    }

    #[test]
    fn watch_changes_is_left_off_collections_mongodb_cannot_watch() {
        let collection = |database: &str, collection_type: &str| DocumentCollectionInfo {
            database: database.to_string(),
            name: collection_type.to_string(),
            collection_type: collection_type.to_string(),
            document_count: None,
            size_bytes: None,
            index_count: None,
            options_json: None,
            validator_json: None,
            collation_json: None,
            view_on: None,
            pipeline_json: None,
            timeseries_json: None,
            clustered_index_json: None,
            change_stream_pre_and_post_images: None,
        };
        let mut profile = collection("app", "collection");
        profile.name = "system.profile".to_string();
        let (data, manifest) =
            document_databases_and_objects_with_manifest(&DocumentDatabaseObjects {
                collections: vec![
                    profile,
                    collection("app", "collection"),
                    collection("app", "timeseries"),
                    collection("admin", "collection"),
                    collection("local", "collection"),
                    collection("config", "collection"),
                ],
                ..Default::default()
            });
        let watch = manifest
            .object_kinds
            .iter()
            .flat_map(|kind| &kind.row_actions)
            .find(|action| action.id == "pro:watch_changes")
            .expect("the action");
        let offered: Vec<_> = data
            .rows
            .iter()
            .map(|row| watch.offered_for(&row.values))
            .collect();
        assert_eq!(offered, [false, true, false, false, false, false]);
    }

    #[test]
    fn command_failures_are_distinct_from_empty_results() {
        for (reason, expected) in [
            (None, "-"),
            (
                Some("not authorized to run $listSearchIndexes"),
                "unauthorized",
            ),
            (Some("Unauthorized"), "unauthorized"),
            (
                Some("Kind: Command failed: Error code 13 (): denied"),
                "unauthorized",
            ),
            (Some("CommandNotFound"), "unsupported"),
            (Some("Error code 59 (): missing"), "unsupported"),
            (Some("feature not supported"), "unsupported"),
            (
                Some("Unrecognized pipeline stage name: '$listSearchIndexes'"),
                "unsupported",
            ),
            (Some("not running with --shardsvr"), "unsupported"),
            (Some("no such command"), "unsupported"),
            (
                Some("Error code 133 (): failed to satisfy read preference"),
                "unavailable",
            ),
        ] {
            let mut object = admin_object("app", "user", "usersInfo");
            object.unavailable_reason = reason.map(str::to_string);
            let mut rows = Vec::new();
            push_document_admin_row(&mut rows, &object, "document_user");
            assert_eq!(
                rows.first()
                    .and_then(|row| row.values.get("options"))
                    .map(String::as_str),
                Some(expected),
                "{reason:?}",
            );
        }
    }
}
