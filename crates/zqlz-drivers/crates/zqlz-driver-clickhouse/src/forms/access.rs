//! Users, roles and what they may do.

use zqlz_core::ObjectFormMode::{Create, Drop, Edit};
use zqlz_core::{ObjectFormMode, ObjectFormSpec, Result, ZqlzError};

use super::fields::*;
use super::{Context, definition_form, definition_statements, drop_form};
use crate::sql::{quote_identifier, quote_string};

const AUTHENTICATION: &[&str] = &[
    "sha256_password",
    "double_sha1_password",
    "bcrypt_password",
    "scram_sha256_password",
    "plaintext_password",
    "no_password",
    "sha256_hash",
    "double_sha1_hash",
    "bcrypt_hash",
    "ldap",
    "kerberos",
    "ssl_certificate",
    "ssh_key",
    "http",
    "jwt",
];

const HOSTS: &[&str] = &["ANY", "LOCAL", "IP", "NAME", "REGEXP", "LIKE", "NONE"];

const SETTINGS_HELP: &str = "One per line: name = value [MIN x] [MAX y] [CONST|WRITABLE|CHANGEABLE_IN_READONLY], or PROFILE 'name'";

fn authentication_fields(method: &[&str]) -> Vec<zqlz_core::ObjectFormField> {
    vec![
        select("auth_method", "Sign In With", method),
        password("password", "Password or Hash"),
        text("auth_detail", "Server, Certificate or Key").help_text(
            "Server name for ldap and http, realm for kerberos, common name for ssl_certificate, type and public key for ssh_key",
        ),
        text("valid_until", "Valid Until").placeholder("2027-01-01"),
    ]
}

fn authentication(form: &Submission) -> Result<String> {
    let Some(method) = form.text("auth_method") else {
        return Ok(String::new());
    };
    let detail = || {
        form.text("auth_detail")
            .ok_or_else(|| missing("Server, certificate or key"))
    };
    let how = match method {
        "no_password" => "WITH no_password".to_string(),
        "ldap" => format!("WITH ldap SERVER {}", quote_string(detail()?)),
        "kerberos" => match form.text("auth_detail") {
            Some(realm) => format!("WITH kerberos REALM {}", quote_string(realm)),
            None => "WITH kerberos".to_string(),
        },
        "ssl_certificate" => {
            let name = detail()?;
            // Such as `DNS:client.example.com`, which only an alternative name looks like.
            let is_alternative = ["DNS:", "URI:", "IP:", "email:"]
                .iter()
                .any(|prefix| name.starts_with(prefix));
            let field = if is_alternative { "SAN" } else { "CN" };
            format!("WITH ssl_certificate {field} {}", quote_string(name))
        }
        "ssh_key" => {
            // As in a public key file: `ssh-ed25519 AAAA… comment`.
            let mut words = detail()?.split_whitespace();
            let (Some(kind), Some(key)) = (words.next(), words.next()) else {
                return Err(ZqlzError::Query(
                    "An SSH key is its type and the public key, as in a .pub file".to_string(),
                ));
            };
            format!(
                "WITH ssh_key BY KEY {} TYPE {}",
                quote_string(key),
                quote_string(kind)
            )
        }
        "http" => format!(
            "WITH http SERVER {} SCHEME 'Basic'",
            quote_string(detail()?)
        ),
        "jwt" => "WITH jwt".to_string(),
        method => {
            let secret = form.raw("password");
            if secret.is_empty() {
                return Err(missing("Password"));
            }
            format!("WITH {method} BY {}", quote_string(secret))
        }
    };
    Ok(format!("IDENTIFIED {how}"))
}

fn host_clause(form: &Submission) -> Result<Option<String>> {
    let Some(kind) = form.text("host_kind") else {
        return Ok(None);
    };
    if matches!(kind, "ANY" | "LOCAL" | "NONE") {
        return Ok(Some(format!("HOST {kind}")));
    }
    let hosts = form.list("hosts");
    if hosts.is_empty() {
        return Err(missing("Hosts"));
    }
    let hosts: Vec<_> = hosts
        .into_iter()
        .map(|host| format!("{kind} {}", quote_string(host)))
        .collect();
    Ok(Some(format!("HOST {}", hosts.join(", "))))
}

/// `SHOW CREATE` of the object as an `ALTER`, which keeps who has it.
async fn alter_definition(context: &Context<'_>, what: &str) -> Result<String> {
    let name = quote_identifier(&context.name());
    let object = match what {
        "ROW POLICY" | "MASKING POLICY" => format!(
            "{name} ON {}",
            crate::sql::qualified_name(&context.database(), &context.table_name())
        ),
        _ => name,
    };
    let created = context
        .lookup(&format!("SHOW CREATE {what} {object}"), &[])
        .await?;
    Ok(created.replacen("CREATE ", "ALTER ", 1))
}

pub(super) async fn spec(context: &Context<'_>) -> Result<Option<ObjectFormSpec>> {
    let mode = context.mode;
    let cluster = || cluster_field(context.cluster);
    let storage =
        || text("storage", "Access Storage").help_text("Where to keep it, when there are several");
    let to = || {
        text("to", "To")
            .placeholder("analyst, ALL EXCEPT admin")
            .help_text("Users and roles it is for")
    };
    let or_replace = || checkbox("or_replace", "Replace an Existing One");
    let if_not_exists = || checkbox("if_not_exists", "If Not Exists");
    let database = || text("database", "Database").value(context.database());
    let table = || {
        text("table", "Table")
            .value(context.table_name())
            .required()
    };
    let spec = match (context.kind, mode) {
        ("user", Create) => form(
            "user",
            mode,
            "Create User",
            vec![
                section("User", {
                    let mut fields = vec![text("name", "Name").required()];
                    fields.extend(authentication_fields(AUTHENTICATION));
                    fields
                }),
                section(
                    "Access",
                    vec![
                        select("host_kind", "Allowed Hosts", HOSTS),
                        list("hosts", "Hosts").placeholder("10.0.0.0/8"),
                        text("roles", "Roles").placeholder("analyst, reader"),
                        text("default_database", "Default Database"),
                        text("grantees", "Grantees")
                            .placeholder("ANY")
                            .help_text("Who the user may pass privileges on to"),
                        list("settings", "Settings").help_text(SETTINGS_HELP),
                    ],
                ),
                section(
                    "Options",
                    vec![storage(), if_not_exists(), or_replace(), cluster()],
                ),
            ],
        ),
        ("user", Edit) => {
            let row = context
                .row(
                    "SELECT default_database, arrayStringConcat(default_roles_list, ', '), default_roles_all FROM system.users WHERE name = ?",
                    &[&context.name()],
                )
                .await?;
            let value = |index: usize| row.get(index).cloned().unwrap_or_default();
            let default_roles = if value(2) == "1" && value(1).is_empty() {
                "ALL".to_string()
            } else {
                value(1)
            };
            let mut methods = vec![""];
            methods.extend(AUTHENTICATION);
            let mut hosts = vec![""];
            hosts.extend(HOSTS);
            form(
                "user",
                mode,
                "Edit User",
                vec![
                    section("User", {
                        let mut fields = vec![text("name", "Name").value(context.name()).required()];
                        fields.extend(authentication_fields(&methods));
                        fields.push(
                            checkbox("add_authentication", "Keep the Current Ways to Sign In")
                                .help_text("Adds the one above to them"),
                        );
                        fields
                    }),
                    section(
                        "Access",
                        vec![
                            select("host_kind", "New Allowed Hosts", &hosts),
                            list("hosts", "Hosts"),
                            text("default_roles", "Default Roles").value(default_roles),
                            text("default_database", "Default Database").value(value(0)),
                            text("grantees", "New Grantees"),
                            list("settings", "Settings to Add or Change").help_text(SETTINGS_HELP),
                            text("drop_settings", "Settings to Drop"),
                            cluster(),
                        ],
                    ),
                ],
            )
        }
        ("role", Create) => form(
            "role",
            mode,
            "Create Role",
            vec![section(
                "Role",
                vec![
                    text("name", "Name").required(),
                    list("settings", "Settings").help_text(SETTINGS_HELP),
                    storage(),
                    if_not_exists(),
                    or_replace(),
                    cluster(),
                ],
            )],
        ),
        ("role", Edit) => {
            definition_form(context, "Edit Role", alter_definition(context, "ROLE").await?)
        }
        ("settings_profile", Create) => form(
            context.kind,
            mode,
            "Create Settings Profile",
            vec![section(
                "Settings Profile",
                vec![
                    text("name", "Name").required(),
                    list("settings", "Settings").help_text(
                        "One per line: name = value [MIN x] [MAX y] [CONST|WRITABLE|CHANGEABLE_IN_READONLY], or INHERIT 'profile'",
                    ),
                    to(),
                    storage(),
                    if_not_exists(),
                    or_replace(),
                    cluster(),
                ],
            )],
        ),
        ("settings_profile", Edit) => definition_form(
            context,
            "Edit Settings Profile",
            alter_definition(context, "SETTINGS PROFILE").await?,
        ),
        ("quota", Create) => form(
            "quota",
            mode,
            "Create Quota",
            vec![section(
                "Quota",
                vec![
                    text("name", "Name").required(),
                    select(
                        "keyed_by",
                        "Counted Per",
                        &[
                            "",
                            "user_name",
                            "ip_address",
                            "forwarded_ip_address",
                            "client_key",
                            "client_key, user_name",
                            "client_key, ip_address",
                            "normalized_query_hash",
                        ],
                    ),
                    list("limits", "Limits")
                        .placeholder("1 hour MAX queries = 1000, errors = 100")
                        .help_text(
                            "One interval per line, with MAX limits, NO LIMITS or TRACKING ONLY",
                        ),
                    to(),
                    storage(),
                    if_not_exists(),
                    or_replace(),
                    cluster(),
                ],
            )],
        ),
        ("quota", Edit) => {
            definition_form(context, "Edit Quota", alter_definition(context, "QUOTA").await?)
        }
        ("row_policy", Create) => form(
            context.kind,
            mode,
            "Create Row Policy",
            vec![section(
                "Row Policy",
                vec![
                    text("name", "Name").required(),
                    database(),
                    text("table", "Table")
                        .value(context.table_name())
                        .placeholder("events, or * for every table")
                        .required(),
                    sql("using", "Using")
                        .placeholder("tenant = currentUser()")
                        .required()
                        .help_text("Only rows for which this holds are shown"),
                    select("restriction", "Combine As", &["PERMISSIVE", "RESTRICTIVE"]).help_text(
                        "A row has to pass one permissive policy and every restrictive one",
                    ),
                    to(),
                    storage(),
                    if_not_exists(),
                    or_replace(),
                    cluster(),
                ],
            )],
        ),
        ("row_policy", Edit) => definition_form(
            context,
            "Edit Row Policy",
            alter_definition(context, "ROW POLICY").await?,
        ),
        ("masking_policy", Create) => form(
            context.kind,
            mode,
            "Create Masking Policy",
            vec![section(
                "Masking Policy",
                vec![
                    text("name", "Name").required(),
                    database(),
                    table(),
                    sql("assignments", "Show")
                        .placeholder("email = '***', phone = substring(phone, 1, 3)")
                        .required(),
                    sql("condition", "Where"),
                    to(),
                    text("priority", "Priority"),
                    if_not_exists(),
                    or_replace(),
                    cluster(),
                ],
            )],
        ),
        ("masking_policy", Edit) => definition_form(
            context,
            "Edit Masking Policy",
            alter_definition(context, "MASKING POLICY").await?,
        ),
        ("grant", Create) | ("grant_to", Edit) => form(
            context.kind,
            mode,
            "Grant Privileges",
            vec![section(
                "Grant",
                vec![
                    text("privileges", "Privileges")
                        .placeholder("SELECT(id, name), INSERT")
                        .required(),
                    text("on", "On")
                        .value("*.*")
                        .placeholder("database.table, database.* or *.*")
                        .required(),
                    text("to", "To")
                        .value(if mode == Edit { context.name() } else { String::new() })
                        .required(),
                    checkbox("grant_option", "May Pass Them On"),
                    checkbox("replace", "Replace Current Privileges"),
                    cluster(),
                ],
            )],
        ),
        ("role_grant", Create) | ("role_grant_to", Edit) => form(
            context.kind,
            mode,
            "Grant Role",
            vec![section(
                "Grant",
                vec![
                    text("roles", "Roles").required(),
                    text("to", "To")
                        .value(if mode == Edit { context.name() } else { String::new() })
                        .required(),
                    checkbox("admin_option", "May Pass Them On"),
                    checkbox("replace", "Replace Current Roles"),
                    cluster(),
                ],
            )],
        ),
        ("grant" | "role_grant", Drop) => drop_form(context, "Revoke", vec![]),
        ("access_move", Edit) => form(
            context.kind,
            mode,
            "Move to Another Access Storage",
            vec![section(
                "Move",
                vec![
                    context.object_field(),
                    text("storage", "Access Storage").placeholder("replicated").required(),
                ],
            )],
        ),
        (
            "user" | "role" | "settings_profile" | "quota" | "row_policy" | "masking_policy",
            Drop,
        ) => drop_form(context, "Drop", vec![]),
        _ => return Ok(None),
    };
    Ok(Some(spec))
}

fn names(list: &str) -> String {
    let list = list.trim();
    // The names after EXCEPT are part of one phrase.
    if list.to_ascii_uppercase().contains(" EXCEPT ") {
        return list.to_string();
    }
    grantees(&crate::types::split_arguments(list))
}

pub(super) fn statements(
    kind: &str,
    mode: ObjectFormMode,
    form: &Submission,
) -> Result<Option<Vec<String>>> {
    let cluster = form.on_cluster();
    let one = |statement: String| Ok(Some(vec![statement]));
    let what = kind.replace('_', " ").to_ascii_uppercase();
    let create = || -> Result<String> {
        Ok(format!(
            "CREATE {what}{}{} {}",
            form.flag("if_not_exists", "IF NOT EXISTS"),
            form.flag("or_replace", "OR REPLACE"),
            quote_identifier(form.required("name", "Name")?)
        ))
    };
    let storage = form
        .text("storage")
        .map(|storage| format!("\nIN {}", quote_identifier(storage)))
        .unwrap_or_default();
    let settings = match form.list("settings") {
        entries if entries.is_empty() => String::new(),
        entries => format!("\nSETTINGS\n{}", lines(&entries)),
    };
    let to = form
        .text("to")
        .map(|to| format!("\nTO {}", names(to)))
        .unwrap_or_default();
    // Row and masking policies are named within a table.
    let policy_table = || match form.text("table") {
        Some("*") => format!("{}.*", quote_identifier(form.database())),
        Some(table) => form.any_table(table),
        None => String::new(),
    };

    match (kind, mode) {
        ("user", Create) => {
            let mut statement = format!("{}{cluster}", create()?);
            let authentication = authentication(form)?;
            if !authentication.is_empty() {
                statement.push_str(&format!("\n{authentication}"));
            }
            if let Some(until) = form.text("valid_until") {
                statement.push_str(&format!("\nVALID UNTIL {}", quote_string(until)));
            }
            if let Some(hosts) = host_clause(form)? {
                statement.push_str(&format!("\n{hosts}"));
            }
            statement.push_str(&storage);
            if let Some(database) = form.text("default_database") {
                statement.push_str(&format!(
                    "\nDEFAULT DATABASE {}",
                    quote_identifier(database)
                ));
            }
            if let Some(who) = form.text("grantees") {
                statement.push_str(&format!("\nGRANTEES {}", names(who)));
            }
            statement.push_str(&settings);
            let mut statements = vec![statement];
            if let Some(roles) = form.text("roles") {
                statements.push(format!(
                    "GRANT{cluster} {} TO {}",
                    names(roles),
                    quote_identifier(form.required("name", "Name")?)
                ));
            }
            Ok(Some(statements))
        }
        ("user", Edit) => {
            let user = quote_identifier(&form.object_name()?);
            let alter = |change: String| format!("ALTER USER {user}{cluster} {change}");
            let mut statements = Vec::new();
            let authentication = authentication(form)?;
            if !authentication.is_empty() {
                let add = if form.is_checked("add_authentication") {
                    "ADD "
                } else {
                    ""
                };
                statements.push(alter(format!("{add}{authentication}")));
            }
            if let Some(until) = form.text("valid_until") {
                statements.push(alter(format!("VALID UNTIL {}", quote_string(until))));
            }
            if let Some(hosts) = host_clause(form)? {
                statements.push(alter(hosts));
            }
            if form.is_changed("default_roles") {
                statements.push(alter(format!(
                    "DEFAULT ROLE {}",
                    names(form.text("default_roles").unwrap_or("NONE"))
                )));
            }
            if form.is_changed("default_database") {
                statements.push(alter(match form.text("default_database") {
                    Some(database) => format!("DEFAULT DATABASE {}", quote_identifier(database)),
                    None => "DEFAULT DATABASE NONE".to_string(),
                }));
            }
            if let Some(who) = form.text("grantees") {
                statements.push(alter(format!("GRANTEES {}", names(who))));
            }
            let settings = form.list("settings");
            if !settings.is_empty() {
                statements.push(alter(format!("MODIFY SETTINGS {}", settings.join(", "))));
            }
            if let Some(dropped) = form.text("drop_settings") {
                statements.push(alter(format!("DROP SETTINGS {dropped}")));
            }
            if form.is_changed("name") {
                statements.push(format!(
                    "ALTER USER {user} RENAME TO {}{cluster}",
                    quote_identifier(form.required("name", "Name")?)
                ));
            }
            Ok(Some(statements))
        }
        ("role", Create) => one(format!("{}{cluster}{storage}{settings}", create()?)),
        ("settings_profile", Create) => {
            one(format!("{}{cluster}{storage}{settings}{to}", create()?))
        }
        ("quota", Create) => {
            let keyed = form
                .text("keyed_by")
                .map(|key| format!("\nKEYED BY {key}"))
                .unwrap_or_default();
            let limits: Vec<String> = form
                .list("limits")
                .into_iter()
                .map(|limit| {
                    if limit.to_ascii_uppercase().starts_with("FOR ") {
                        limit.to_string()
                    } else {
                        format!("FOR INTERVAL {limit}")
                    }
                })
                .collect();
            let limits = if limits.is_empty() {
                String::new()
            } else {
                format!("\n{}", limits.join(",\n"))
            };
            one(format!(
                "{}{cluster}{storage}{keyed}{limits}{to}",
                create()?
            ))
        }
        ("row_policy", Create) => one(format!(
            "{}{cluster} ON {}{storage}\nFOR SELECT USING {}\nAS {}{to}",
            create()?,
            policy_table(),
            form.required("using", "Using")?,
            form.text("restriction").unwrap_or("PERMISSIVE"),
        )),
        ("masking_policy", Create) => one(format!(
            "{}{cluster} ON {}\nUPDATE {}{}{to}{}",
            create()?,
            policy_table(),
            form.required("assignments", "Show")?,
            form.clause("WHERE", "condition"),
            form.clause("PRIORITY", "priority"),
        )),
        ("role" | "settings_profile" | "quota" | "row_policy" | "masking_policy", Edit) => {
            definition_statements(form)
        }
        ("grant", Create) | ("grant_to", Edit) => one(format!(
            "GRANT{cluster} {} ON {} TO {}{}{}",
            form.required("privileges", "Privileges")?,
            form.required("on", "On")?,
            names(form.required("to", "To")?),
            form.flag("grant_option", "WITH GRANT OPTION"),
            form.flag("replace", "WITH REPLACE OPTION"),
        )),
        ("role_grant", Create) | ("role_grant_to", Edit) => one(format!(
            "GRANT{cluster} {} TO {}{}{}",
            names(form.required("roles", "Roles")?),
            names(form.required("to", "To")?),
            form.flag("admin_option", "WITH ADMIN OPTION"),
            form.flag("replace", "WITH REPLACE OPTION"),
        )),
        ("grant" | "role_grant", Drop) => {
            let object = form.object()?;
            let grantee = object
                .signature
                .as_deref()
                .ok_or_else(|| missing("The user or role"))?;
            // The name of a grant is how it reads, such as `SELECT(id) ON shop.*`.
            let what = if kind == "grant" {
                object.name.clone()
            } else {
                quote_identifier(&object.name)
            };
            one(format!(
                "REVOKE{cluster} {what} FROM {}",
                quote_identifier(grantee)
            ))
        }
        ("access_move", Edit) => {
            let object = form.object()?;
            one(format!(
                "MOVE {} {} TO {}",
                object.kind_id.replace('_', " ").to_ascii_uppercase(),
                quote_identifier(&object.name),
                quote_identifier(form.required("storage", "Access storage")?)
            ))
        }
        ("row_policy" | "masking_policy", Drop) => one(format!(
            "DROP {what} {} ON {}{cluster}",
            quote_identifier(&form.object_name()?),
            form.parent_policy_table()?
        )),
        ("user" | "role" | "settings_profile" | "quota", Drop) => one(format!(
            "DROP {what} {}{cluster}",
            quote_identifier(&form.object_name()?)
        )),
        _ => Ok(None),
    }
}

impl Submission {
    /// A policy on every table of a database has no table of its own.
    fn parent_policy_table(&self) -> Result<String> {
        match self.object()?.signature.as_deref() {
            None | Some("" | "*") => Ok(format!("{}.*", quote_identifier(self.database()))),
            Some(_) => self.parent_table(),
        }
    }
}
