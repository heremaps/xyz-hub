/*
 * Copyright (C) 2017-2026 HERE Europe B.V.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-License-Identifier: Apache-2.0
 * License-Filename: LICENSE
 */

/*
 * Copyright (C) 2017-2026 HERE Europe B.V.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-License-Identifier: Apache-2.0
 * License-Filename: LICENSE
 */

/**
 * Install required extensions
 * This runs only on a new database: it returns at once if postgis is installed already.
 * It also installs the optional H3 extensions (h3, h3_postgis and postgis_raster, which h3_postgis requires) into the schema
 * h3_ext, so on an existing database without them, they have to be created manually.
 */
DO $initializeDatabase$
    DECLARE
        config_schema_name text := 'xyz_config';
        original_search_path text := current_setting('search_path');
    BEGIN
        IF EXISTS(SELECT extname FROM pg_extension WHERE extname = 'postgis') THEN
            --Skip init of db
            RETURN;
        END IF;

        -- Install required extensions
        CREATE EXTENSION IF NOT EXISTS postgis SCHEMA public;
        CREATE EXTENSION IF NOT EXISTS postgis_topology;
        CREATE EXTENSION IF NOT EXISTS tsm_system_rows SCHEMA public;
        CREATE EXTENSION IF NOT EXISTS dblink SCHEMA public;
        CREATE EXTENSION IF NOT EXISTS plv8 SCHEMA pg_catalog;

        IF EXISTS ( SELECT 1 FROM pg_settings WHERE name IN ( 'rds.extensions', 'rds.allowed_extensions', 'rds.superuser_variables' ) ) THEN
            CREATE EXTENSION IF NOT EXISTS aws_s3 CASCADE;
            CREATE EXTENSION IF NOT EXISTS aws_lambda CASCADE;
        ELSE
            CREATE EXTENSION IF NOT EXISTS plpython3u CASCADE;
            CREATE EXTENSION IF NOT EXISTS aws_s3 CASCADE;
        END IF;

        --The H3 extensions are optional: without them only the H3 features (hexbin clustering, h3Index) do not work.
        --h3 and h3_postgis go into the dedicated schema h3_ext, which the queries reference explicitly, never into "public".
        IF (SELECT count(*) FROM pg_available_extensions WHERE name IN ('h3', 'h3_postgis', 'postgis_raster')) < 3 THEN
            RAISE WARNING 'The extensions h3, h3_postgis and postgis_raster are not all available. H3 features will not work.';
        ELSE
            --A subtransaction, so that a failure does not roll back the other extensions and fail the script on every retry
            BEGIN
                --No VERSION clause: the default version of the database is used. No CASCADE: it would put postgis_raster into h3_ext.
                CREATE EXTENSION IF NOT EXISTS postgis_raster SCHEMA public;
                CREATE SCHEMA IF NOT EXISTS h3_ext;
                CREATE EXTENSION IF NOT EXISTS h3 SCHEMA h3_ext;
                CREATE EXTENSION IF NOT EXISTS h3_postgis SCHEMA h3_ext;
                GRANT USAGE ON SCHEMA h3_ext TO PUBLIC;
            EXCEPTION
                --E.g., a conflicting object from a manual attempt
                WHEN unique_violation OR duplicate_object THEN
                    RAISE WARNING 'The H3 extensions could not be installed, an object exists already: %', SQLERRM;
                WHEN insufficient_privilege THEN
                    RAISE WARNING 'Missing privileges to install the H3 extensions. H3 features will not work: %', SQLERRM;
                --Transient errors fail the script, so that the installer retries it instead of skipping the extensions
                WHEN query_canceled OR lock_not_available OR deadlock_detected OR serialization_failure THEN
                    RAISE;
                --Any other error must not fail the installation of the other extensions and of this script
                WHEN OTHERS THEN
                    RAISE WARNING 'The H3 extensions could not be installed: % (SQLSTATE %)', SQLERRM, SQLSTATE;
            END;
        END IF;

        -- Deprecated - can be removed once xyz_config.xyz_idxs_status is not used anymore
        EXECUTE format('CREATE SCHEMA IF NOT EXISTS %I', config_schema_name);

        --Ensure to restore the original search path because some of the installations above might have changed it
        EXECUTE format('SET search_path = %s', original_search_path);
END;
$initializeDatabase$;

/**
 * Returns a context field's value.
 */
CREATE OR REPLACE FUNCTION context(key TEXT) RETURNS JSONB AS $BODY$
BEGIN
    RETURN (current_setting('xyz.queryContext')::JSONB)[key];
    EXCEPTION WHEN OTHERS THEN RETURN NULL;
END
$BODY$ LANGUAGE plpgsql VOLATILE;

/**
 * Sets the context (a static map) for the current query / transaction.
 */
CREATE OR REPLACE FUNCTION context(context JSONB) RETURNS VOID AS $BODY$
BEGIN
    PERFORM set_config('xyz.queryContext', context::TEXT, false);
END
$BODY$ LANGUAGE plpgsql VOLATILE;

/**
 * Returns the whole context object.
 */
CREATE OR REPLACE FUNCTION context() RETURNS JSONB AS $BODY$
BEGIN
    RETURN current_setting('xyz.queryContext')::JSONB;
    EXCEPTION WHEN OTHERS THEN RETURN '{}'::JSONB;
END
$BODY$ LANGUAGE plpgsql VOLATILE;

/**
 * Sets a context field to the specified value for the current query / transaction.
 */
CREATE OR REPLACE FUNCTION context(key TEXT, value ANYELEMENT) RETURNS VOID AS $BODY$
BEGIN
    --Inject / overwrite the field
    PERFORM context(jsonb_set(context(), ARRAY[key], to_jsonb(value), true));
END
$BODY$ LANGUAGE plpgsql VOLATILE;

/**
 * This function is like coalesce() except that it returns the *index* of the first
 * non-null element within the specified array.
 */
CREATE OR REPLACE FUNCTION coalesce_subscript(anyarray) RETURNS integer AS $BODY$
    SELECT i
    FROM generate_subscripts($1, 1) AS i
    WHERE $1[i] IS NOT NULL
    ORDER BY i
    LIMIT 1;
$BODY$ LANGUAGE SQL IMMUTABLE
PARALLEL SAFE;

CREATE OR REPLACE FUNCTION array_reverse(anyarray) RETURNS anyarray LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE AS $BODY$
    SELECT array_agg(val ORDER BY ordinality DESC)
    FROM unnest($1) WITH ORDINALITY AS t(val, ordinality);
$BODY$;

/**
 * This function can be used to write logs, if we run in Async mode.
 */
CREATE OR REPLACE FUNCTION write_log(log_msg text, log_source text, log_level text DEFAULT 'INFO') RETURNS VOID AS
$BODY$
DECLARE
BEGIN
--     CREATE TABLE IF NOT EXISTS common."logs"
--     (
--         pid integer,
--         ts TIMESTAMP,
--         log text ,
--         level text ,
--         source text
--     );

    INSERT INTO common.logs(pid, ts, log , level , source)
				VALUES (pg_backend_pid(), NOW(), log_msg, log_source, log_level);
END
$BODY$
LANGUAGE plpgsql VOLATILE;

/**
 * This function can be used to get the count of a table.
 * It will use the pg_class.reltuples value if the table has more than estimate_from_threshold rows.
 * Otherwise it will run a count query.
 */
CREATE OR REPLACE FUNCTION calculate_space_statistics(
    IN space_table regclass,
    IN space_ext_table regclass,
    IN context text
)
RETURNS TABLE(table_size bigint, table_count bigint, is_estimated boolean, min_version bigint, max_version bigint) AS
$BODY$
DECLARE
    count_table bigint :=0;
	count_ext_table bigint :=0;
BEGIN
	IF context NOT IN ('DEFAULT','SUPER','EXTENSION') THEN
		RAISE EXCEPTION 'Unknown context: %!', context;
	END IF;

	--min_version is always 0 here, the Hub computes the real lower bound (see FeatureTaskHandler)
	IF space_ext_table IS NULL THEN
		EXECUTE format(
		    'SELECT 0::BIGINT, MAX(version), xyz_tree_total_relation_size(%1$L) FROM %1$s',
		    space_table
		) INTO min_version, max_version, table_size;

		RETURN QUERY SELECT table_size, A.table_count, A.is_estimated, min_version, max_version
		FROM fetch_table_count(space_table) A;
	ELSE
		EXECUTE format('SELECT 0::BIGINT, MAX(version), xyz_tree_total_relation_size(%1$L) FROM %1$s',
			(CASE context
				WHEN 'SUPER' THEN space_ext_table
				ELSE space_table
			END)
		) INTO min_version, max_version, table_size;

		CASE context
		    WHEN 'SUPER' THEN RETURN QUERY SELECT table_size, A.table_count, A.is_estimated, min_version, max_version
				FROM fetch_table_count(space_ext_table) A;
		    WHEN 'EXTENSION' THEN RETURN QUERY SELECT table_size, A.table_count, A.is_estimated, min_version, max_version
				FROM fetch_table_count(space_table) A;
		    WHEN 'DEFAULT' THEN
				table_size = table_size + xyz_tree_total_relation_size(space_ext_table);
				RETURN QUERY
					SELECT table_size, SUM(C.table_count)::BIGINT, BOOL_OR(C.is_estimated), min_version, max_version
					FROM(
						SELECT A.table_count, A.is_estimated FROM fetch_table_count(space_table) A
						UNION ALL
						SELECT B.table_count,B.is_estimated FROM fetch_table_count(space_ext_table) B
					) C;
		END CASE;
	END IF;
END;
$BODY$
LANGUAGE plpgsql STABLE
PARALLEL SAFE;

/**
 * This function can be used to get the count of a table.
 * It will use the pg_class.reltuples value if the table has more than estimate_from_threshold rows.
 * Otherwise it will run a count query.
 */
CREATE OR REPLACE FUNCTION fetch_table_count(
    IN space_table regclass,
	IN estimate_from_threshold INTEGER DEFAULT 300000
)
RETURNS TABLE(table_count bigint, is_estimated boolean) AS
$BODY$
BEGIN
	--Summed over the leaves, so that it stays current for a partitioned head, which autovacuum never analyzes
	table_count := xyz_tree_reltuples(space_table);

	--TODO: table_count = -1 => limit query runtime to max 2sec

	IF table_count <= estimate_from_threshold THEN
		is_estimated = false;
		EXECUTE format('SELECT COUNT(1) FROM %s WHERE operation NOT IN(''H'',''J'',''D'') ', space_table) INTO table_count;
	ELSE
		is_estimated = true;
	END IF;

    RETURN NEXT;
END;
$BODY$
LANGUAGE plpgsql STABLE
PARALLEL SAFE;

/**
 * Lists the leaves of the partition tree of a table, i.e. the partitions that hold the rows.
 * For a table which is neither partitioned nor a partition, that is the table itself. For a partition without partitions of
 * its own (e.g. a single head partition), it is the partition itself. For a partitioned table, it is every partition below it
 * which is not partitioned again (e.g. the hash partitions of a hash-partitioned head), and nothing if it has none.
 */
CREATE OR REPLACE FUNCTION xyz_tree_leaves(rel REGCLASS) RETURNS SETOF REGCLASS AS
$BODY$
    SELECT relid FROM pg_partition_tree(rel) WHERE isleaf
    UNION ALL
    SELECT rel WHERE NOT EXISTS (SELECT 1 FROM pg_partition_tree(rel));
$BODY$
LANGUAGE sql STABLE STRICT
PARALLEL SAFE;

/**
 * Returns the total disk size (incl. indexes and TOAST) of all leaves of the partition tree of a table.
 * A partitioned table has no storage of its own, so for a single table or partition this is pg_total_relation_size() of it,
 * and for a partitioned table the sum over its leaves.
 */
CREATE OR REPLACE FUNCTION xyz_tree_total_relation_size(rel REGCLASS) RETURNS BIGINT AS
$BODY$
    SELECT COALESCE(sum(pg_total_relation_size(leaf)), 0)::BIGINT FROM xyz_tree_leaves(rel) leaf;
$BODY$
LANGUAGE sql STABLE STRICT
PARALLEL SAFE;

/**
 * Returns the estimated row count (pg_class.reltuples) of a table, summed over all leaves of its partition tree.
 * Returns -1 ("unknown") if any leaf was never analyzed or if there is no leaf.
 * Autovacuum analyzes the leaves only, never a partitioned parent, so the sum stays current where the parent's value does not.
 */
CREATE OR REPLACE FUNCTION xyz_tree_reltuples(rel REGCLASS) RETURNS DOUBLE PRECISION AS
$BODY$
    SELECT CASE WHEN count(*) = 0 OR bool_or(c.reltuples < 0) THEN -1 ELSE sum(c.reltuples::DOUBLE PRECISION) END
    FROM xyz_tree_leaves(rel) leaf JOIN pg_class c ON c.oid = leaf;
$BODY$
LANGUAGE sql STABLE STRICT
PARALLEL SAFE;

/**
 * Returns the n of TABLESAMPLE SYSTEM_ROWS(n) for a sample of about sample_rows rows of a table in total.
 * SYSTEM_ROWS(n) returns up to n rows from each leaf of a partitioned table, so this is sample_rows divided by the number of
 * leaves, rounded up. For a table which is neither partitioned nor a partition, or a partition without partitions of its own,
 * it is sample_rows.
 */
CREATE OR REPLACE FUNCTION xyz_tree_sample_rows(rel REGCLASS, sample_rows INTEGER) RETURNS INTEGER AS
$BODY$
    SELECT ceil(sample_rows::NUMERIC / GREATEST(count(*), 1))::INTEGER FROM xyz_tree_leaves(rel);
$BODY$
LANGUAGE sql STABLE STRICT
PARALLEL SAFE;

/**
 * Returns the basis of a row count estimate from the planner statistics of a table (e.g. reltuples * selectivity of a bbox), as one
 * row: the leaf of its partition tree with the most rows, and the rows of all its leaves.
 * The leaves of a hash-partitioned head split the rows by a hash of the id, so every leaf has the same spatial distribution, and
 * the selectivity of one leaf stands for all of them. A partitioned table has no statistics of its own.
 * Unlike xyz_tree_reltuples(), a leaf which was never analyzed counts as empty, as it does in a sum of per-leaf estimates; the rows
 * are -1 ("unknown") only if no leaf was analyzed or if there is no leaf.
 * For a table without partitions, this is the table itself and its own reltuples. A partitioned table without partitions
 * returns itself and -1.
 */
CREATE OR REPLACE FUNCTION xyz_tree_estimation_basis(rel REGCLASS) RETURNS TABLE(leaf REGCLASS, reltuples DOUBLE PRECISION) AS
$BODY$
    SELECT COALESCE(l.leaf, rel), r.reltuples
    FROM (SELECT CASE WHEN count(*) = 0 OR bool_and(c.reltuples < 0) THEN -1
                      ELSE sum(GREATEST(c.reltuples, 0)::DOUBLE PRECISION) END AS reltuples
          FROM xyz_tree_leaves(rel) t JOIN pg_class c ON c.oid = t) r
      LEFT JOIN LATERAL (SELECT c.oid::REGCLASS AS leaf FROM xyz_tree_leaves(rel) t JOIN pg_class c ON c.oid = t
                         ORDER BY c.reltuples DESC, c.oid LIMIT 1) l ON true;
$BODY$
LANGUAGE sql STABLE STRICT
PARALLEL SAFE;

/**
 * Lists the hash partitions of a hash-partitioned table (e.g. a hash-partitioned head), ordered by remainder.
 * Returns no row for any other table. Works on a detached head as well.
 */
CREATE OR REPLACE FUNCTION xyz_hash_leaves(head REGCLASS) RETURNS TABLE(modulus INT, remainder INT, leaf REGCLASS) AS
$BODY$
    SELECT bound[1]::INT, bound[2]::INT, c.oid::REGCLASS
    FROM pg_inherits i
      JOIN pg_class c ON c.oid = i.inhrelid
      CROSS JOIN LATERAL regexp_match(pg_get_expr(c.relpartbound, c.oid),
          '^FOR VALUES WITH \(modulus (\d+), remainder (\d+)\)$') bound
    WHERE i.inhparent = head AND bound IS NOT NULL
    ORDER BY 2;
$BODY$
LANGUAGE sql STABLE STRICT
PARALLEL SAFE;

/**
 * Lists the history partitions of a space table (the root), ordered by the lower bound of their version range.
 * These are the direct range partitions of the root whose upper bound is a number. The head partition's upper bound is
 * MAXVALUE, so it is never listed, and neither is any partition of the head.
 */
CREATE OR REPLACE FUNCTION xyz_history_partitions(root REGCLASS) RETURNS TABLE(partition REGCLASS, range_min BIGINT, range_max BIGINT) AS
$BODY$
    SELECT c.oid::REGCLASS, bound[1]::BIGINT, bound[2]::BIGINT
    FROM pg_inherits i
      JOIN pg_class c ON c.oid = i.inhrelid
      CROSS JOIN LATERAL regexp_match(pg_get_expr(c.relpartbound, c.oid),
          '^FOR VALUES FROM \(''(-?\d+)''\) TO \(''(-?\d+)''\)$') bound
    WHERE i.inhparent = root AND bound IS NOT NULL
    ORDER BY 2;
$BODY$
LANGUAGE sql STABLE STRICT
PARALLEL SAFE;

/**
 *  register code of requirerd js libs in gobalThis
 *  select require( 'libmod1', 'libmod2', 'libmod3' )
 *  select require(variadic array['libmod1','libmod2','libmod3'] )
 */
CREATE OR REPLACE FUNCTION require(VARIADIC modules text[])
RETURNS void AS $body$
  for (let i = 0; i < modules.length; i++) {
    const name = modules[i];

    if (!name || typeof name !== "string")
      continue;

    if (!globalThis[name]) {
      plv8.elog(NOTICE, `Loading module: ${name}`);
      try {
        const libSqlName = 'libjs_' + name;
        const res = plv8.execute(`SELECT ${libSqlName}()`);
        globalThis[name] = res.length > 0 ? new Function("return " + res[0][libSqlName])()
            : `Unable to load code for module: ${name}`;
        plv8.elog(NOTICE, `Loaded module source: ${res[0][libSqlName].substring(0, 25)}`);
      }
      catch (err) {
        plv8.elog(NOTICE, `Loading module ${name} failed: ` + err.message);
      }
    }
  }
$body$
LANGUAGE plv8 IMMUTABLE
PARALLEL UNSAFE;
