//! SQL fragments and queries the DDL generator reads the catalog with.

/// Catalog comment of the `information_schema.views` row.
pub(super) const VIEW_COMMENT: &str = "(
                    SELECT pg_catalog.obj_description(c.oid, 'pg_class')
                    FROM pg_catalog.pg_class c
                    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = table_schema AND c.relname = table_name
                 )";

/// Catalog comment of the `pg_matviews` row.
pub(super) const MATVIEW_COMMENT: &str = "(
                    SELECT pg_catalog.obj_description(c.oid, 'pg_class')
                    FROM pg_catalog.pg_class c
                    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = schemaname AND c.relname = matviewname
                 )";

/// Standalone and `serial` sequences; callers add a schema filter. An identity column's sequence is
/// part of its column. `pg_sequence_last_value` raises an error without a privilege on the sequence.
pub(super) const LIST_SEQUENCES: &str = "SELECT n.nspname, c.relname,
                    pg_catalog.format_type(q.seqtypid, NULL),
                    q.seqstart, q.seqmin, q.seqmax, q.seqincrement,
                    CASE WHEN pg_catalog.has_sequence_privilege(c.oid, 'USAGE, SELECT')
                         THEN pg_catalog.pg_sequence_last_value(c.oid) END,
                    pg_catalog.pg_get_userbyid(c.relowner),
                    pg_catalog.obj_description(c.oid, 'pg_class')
                 FROM pg_catalog.pg_sequence q
                 JOIN pg_catalog.pg_class c ON c.oid = q.seqrelid
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                 WHERE NOT EXISTS (
                     SELECT 1 FROM pg_catalog.pg_depend d
                     WHERE d.classid = 'pg_catalog.pg_class'::regclass
                       AND d.objid = c.oid AND d.deptype = 'i'
                 )";

/// Collation of `pg_attribute a` when it is not the default of its type `t`.
pub(super) const ATTRIBUTE_COLLATION: &str = "(
                                 SELECT format('%I.%I', cn.nspname, co.collname)
                                 FROM pg_catalog.pg_collation co
                                 JOIN pg_catalog.pg_namespace cn ON cn.oid = co.collnamespace
                                 WHERE co.oid = a.attcollation AND co.oid <> t.typcollation
                             )";

/// Sequence options of identity column `a`, unless they are what a plain `AS IDENTITY` gives.
pub(super) const IDENTITY_OPTIONS: &str = "(
                                 SELECT format('START WITH %s INCREMENT BY %s MINVALUE %s MAXVALUE %s CACHE %s%s',
                                     q.seqstart, q.seqincrement, q.seqmin, q.seqmax, q.seqcache,
                                     CASE WHEN q.seqcycle THEN ' CYCLE' END)
                                 FROM pg_catalog.pg_depend dep
                                 JOIN pg_catalog.pg_sequence q ON q.seqrelid = dep.objid
                                 WHERE dep.classid = 'pg_catalog.pg_class'::regclass
                                   AND dep.refclassid = 'pg_catalog.pg_class'::regclass
                                   AND dep.refobjid = a.attrelid AND dep.refobjsubid = a.attnum
                                   AND dep.deptype = 'i'
                                   AND (q.seqstart, q.seqincrement, q.seqmin, q.seqcache, q.seqcycle, q.seqmax)
                                       IS DISTINCT FROM (1, 1, 1, 1, false, CASE q.seqtypid
                                           WHEN 'int2'::regtype THEN 32767
                                           WHEN 'int4'::regtype THEN 2147483647
                                           ELSE 9223372036854775807 END)
                             )";

/// Definition of index `pg_class c`. `pg_get_indexdef` writes a partitioned index as `ON ONLY`,
/// which would leave it off every partition.
pub(super) const INDEX_DEFINITION: &str = "CASE WHEN c.relkind = 'I'
                             THEN replace(pg_catalog.pg_get_indexdef(c.oid, 0, true),
                                 quote_ident(c.relname) || ' ON ONLY ',
                                 quote_ident(c.relname) || ' ON ')
                             ELSE pg_catalog.pg_get_indexdef(c.oid, 0, true) END";

/// User-defined types the columns of table `$1.$2` need, including the types those are built from,
/// which come first.
pub(super) const COLUMN_TYPES: &str = "WITH RECURSIVE used(oid, depth) AS (
                     SELECT a.atttypid, 0
                     FROM pg_catalog.pg_attribute a
                     JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = $1 AND c.relname = $2
                       AND a.attnum > 0 AND NOT a.attisdropped
                     UNION
                     SELECT part.oid, used.depth + 1
                     FROM used
                     JOIN pg_catalog.pg_type t ON t.oid = used.oid
                     CROSS JOIN LATERAL (
                         SELECT t.typelem
                         UNION ALL
                         SELECT t.typbasetype
                         UNION ALL
                         SELECT r.rngsubtype FROM pg_catalog.pg_range r WHERE r.rngtypid = t.oid
                         UNION ALL
                         SELECT a.atttypid FROM pg_catalog.pg_attribute a
                         WHERE a.attrelid = t.typrelid AND a.attnum > 0 AND NOT a.attisdropped
                     ) part(oid)
                     WHERE part.oid <> 0
                 )
                 SELECT n.nspname, t.typname
                 FROM used
                 JOIN pg_catalog.pg_type t ON t.oid = used.oid
                 JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
                 LEFT JOIN pg_catalog.pg_class c ON c.oid = t.typrelid
                 WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
                   AND (t.typtype IN ('e', 'd', 'r') OR c.relkind = 'c')
                   AND NOT EXISTS (
                       SELECT 1 FROM pg_catalog.pg_depend d
                       WHERE d.classid = 'pg_catalog.pg_type'::regclass
                         AND d.objid = t.oid AND d.deptype = 'e'
                   )
                 GROUP BY n.nspname, t.typname
                 ORDER BY max(used.depth) DESC, t.typname";

/// Statements for the settings of table `$1.$2` that `CREATE TABLE` has no clause for.
pub(super) const TABLE_SETTINGS: &str = "WITH rel AS (
                     SELECT c.oid, c.relkind, c.relrowsecurity, c.relreplident, n.nspname,
                            format('%I.%I', n.nspname, c.relname) AS name
                     FROM pg_catalog.pg_class c
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p', 'f')
                 ), settings(position, detail, statement) AS (
                     SELECT 1, 0, format('ALTER TABLE %s REPLICA IDENTITY %s;', rel.name,
                         CASE rel.relreplident
                             WHEN 'f' THEN 'FULL'
                             WHEN 'n' THEN 'NOTHING'
                             ELSE (SELECT format('USING INDEX %I', ic.relname)
                                   FROM pg_catalog.pg_index i
                                   JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
                                   WHERE i.indrelid = rel.oid AND i.indisreplident)
                         END)
                     FROM rel WHERE rel.relkind <> 'f' AND (rel.relreplident IN ('f', 'n') OR EXISTS (
                         SELECT 1 FROM pg_catalog.pg_index i
                         WHERE rel.relreplident = 'i' AND i.indrelid = rel.oid AND i.indisreplident))
                     UNION ALL
                     SELECT 2, 0, format('ALTER TABLE %s ENABLE ROW LEVEL SECURITY;', rel.name)
                     FROM rel WHERE rel.relrowsecurity
                     UNION ALL
                     SELECT 3, d.objsubid, CASE WHEN d.objsubid = 0
                         THEN format('COMMENT ON %s %s IS %L;',
                             CASE WHEN rel.relkind = 'f' THEN 'FOREIGN TABLE' ELSE 'TABLE' END,
                             rel.name, d.description)
                         ELSE format('COMMENT ON COLUMN %s.%I IS %L;', rel.name, a.attname, d.description)
                     END
                     FROM rel
                     JOIN pg_catalog.pg_description d
                       ON d.classoid = 'pg_catalog.pg_class'::regclass AND d.objoid = rel.oid
                     LEFT JOIN pg_catalog.pg_attribute a
                       ON a.attrelid = rel.oid AND a.attnum = d.objsubid
                     UNION ALL
                     SELECT 4, i.indexrelid::int8, format('COMMENT ON INDEX %I.%I IS %L;',
                         rel.nspname, ic.relname, d.description)
                     FROM rel
                     JOIN pg_catalog.pg_index i ON i.indrelid = rel.oid
                     JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
                     JOIN pg_catalog.pg_description d
                       ON d.classoid = 'pg_catalog.pg_class'::regclass AND d.objoid = ic.oid
                     WHERE NOT EXISTS (
                         SELECT 1 FROM pg_catalog.pg_inherits h WHERE h.inhrelid = i.indexrelid)
                 )
                 SELECT statement FROM settings ORDER BY position, detail";

/// Row-security policies of table `$1.$2`, and `FORCE`, which would stop the table's own owner from
/// loading rows.
pub(super) const TABLE_ROW_SECURITY: &str =
    "SELECT format('CREATE POLICY %I ON %I.%I AS %s FOR %s TO %s%s%s;',
                     p.policyname, p.schemaname, p.tablename, p.permissive, p.cmd,
                     (SELECT string_agg(quote_ident(role), ', ') FROM unnest(p.roles) role),
                     ' USING (' || p.qual || ')', ' WITH CHECK (' || p.with_check || ')')
                 FROM pg_catalog.pg_policies p
                 WHERE p.schemaname = $1 AND p.tablename = $2
                 UNION ALL
                 SELECT format('ALTER TABLE %I.%I FORCE ROW LEVEL SECURITY;', n.nspname, c.relname)
                 FROM pg_catalog.pg_class c
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = $1 AND c.relname = $2 AND c.relforcerowsecurity";
