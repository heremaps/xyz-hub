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
-- ####################################################################################################################
-- Common helper functions ---

/**
 * s3_plugin_config(format TEXT)
 *
 * Returns plugin column names and options for S3 import/export based on the given format.
 *
 * Supported formats:
 *   - csv_json_wkb: Returns columns 'jsondata,geo' with default CSV options.
 *   - csv_geojson: Returns column 'jsondata' with default CSV options.
 *   - geojson: Returns column 'jsondata' with custom CSV options (special delimiter and quote).
 *   - rows_jsonb_v1: Returns the columns 'id,jsondata,geo,i' with the text format: one final row per line, tab-separated,
 *     \N for NULL, no header (row format version 1 of an import into an empty layer).
 *
 * Raises an exception if the format is not supported.
 *
 * @param format TEXT: The format type (e.g., 'csv_json_wkb', 'csv_geojson', 'geojson', 'rows_jsonb_v1').
 * @return TABLE(plugin_columns TEXT, plugin_options TEXT)
 */
CREATE OR REPLACE FUNCTION s3_plugin_config(format TEXT)
    RETURNS TABLE(plugin_columns TEXT, plugin_options TEXT)
    LANGUAGE 'plpgsql'
    IMMUTABLE
    PARALLEL SAFE
AS $BODY$
BEGIN
    plugin_options := '(FORMAT CSV, ENCODING ''UTF8'', DELIMITER '','', QUOTE  ''"'',  ESCAPE '''''''')';
    format := lower(format);

    IF format = 'csv_json_wkb' OR format = 'csv_jsonwkb' THEN
        plugin_columns := 'jsondata,geo';
    ELSEIF format = 'csv_geojson' THEN
        plugin_columns := 'jsondata';
    ELSEIF format = 'geojson' THEN
        plugin_columns := 'jsondata';
        plugin_options := format('(FORMAT CSV, ENCODING ''UTF8'', DELIMITER %1$L , QUOTE  %2$L)', CHR(2), CHR(1));
    ELSEIF format = 'fast_import_into_empty' THEN
        plugin_columns := 'id,author,version,operation,jsondata,geo,searchable';
        plugin_options := 'DELIMITER '','' CSV ENCODING  ''UTF8'' QUOTE ''"'' ESCAPE '''''''' ';
    ELSEIF format = 'rows_jsonb_v1' THEN
        plugin_columns := 'id,jsondata,geo,i';
        plugin_options := '(FORMAT text, ENCODING ''UTF8'')';
    ELSE
        RAISE EXCEPTION 'Format ''%'' not supported! ',format
            USING HINT = 'geojson | csv_geojson | csv_json_wkb | rows_jsonb_v1 are available',
                ERRCODE = 'XYZ40';
    END IF;

    RETURN NEXT;
END;
$BODY$;

/**
 * get_table_reference(schema TEXT, tbl TEXT, type TEXT = 'DEFAULT')
 *
 * Returns the REGCLASS reference for a table, optionally with a prefix and/or suffix based on the type.
 *
 * - If type is 'JOB_TABLE' or 'TRIGGER_TABLE', adds 'job_data_' as prefix.
 * - If type is 'TRIGGER_TABLE', adds '_trigger_tbl' as suffix.
 * - Otherwise, uses the table name as-is.
 *
 * @param schema TEXT: The schema name.
 * @param tbl TEXT: The table name.
 * @param type TEXT: The table type ('DEFAULT', 'JOB_TABLE', 'TRIGGER_TABLE').
 * @return REGCLASS: The table reference.
 */
CREATE OR REPLACE FUNCTION get_table_reference(schema TEXT, tbl TEXT, type TEXT = 'DEFAULT')
    RETURNS REGCLASS
    LANGUAGE 'plpgsql'
    STABLE
    PARALLEL SAFE
AS $BODY$
DECLARE
    prefix TEXT := '';
    suffix TEXT := '';
BEGIN
    IF type = 'JOB_TABLE' OR type = 'TMP_TABLE' THEN
       prefix = 'job_data_';
    END IF;

    IF type = 'TMP_TABLE' THEN
       suffix = '_tmp_tbl_';
    END IF;

    RETURN (schema ||'.'|| '"' || prefix || tbl || suffix ||'"')::REGCLASS;
END;
$BODY$;

/**
 * get_stepid_from_work_table(trigger_tbl REGCLASS)
 *
 * Extracts the step ID from a trigger table name.
 *
 * Assumes the table name format is 'job_data_<stepId>_trigger_tbl'.
 * Removes the 'job_data_' prefix and '_trigger_tbl' suffix to return the step ID.
 *
 * @param trigger_tbl REGCLASS: The trigger table reference.
 * @return TEXT: The extracted step ID.
 */
CREATE OR REPLACE FUNCTION get_stepid_from_work_table(trigger_tbl REGCLASS)
RETURNS TEXT
    LANGUAGE 'plpgsql'
    STABLE
    PARALLEL SAFE
AS $BODY$
BEGIN
    RETURN regexp_replace(substring(trigger_tbl::TEXT from length('job_data_') + 1), '_trigger_tbl', '');
END;
$BODY$;

/**
 * get_work_table_name(schema TEXT, step_id TEXT)
 *
 * Returns the REGCLASS reference for a work table based on the schema and step ID.
 * The table name format is 'job_data_<step_id>'.
 *
 * @param schema TEXT: The schema name.
 * @param step_id TEXT: The step identifier.
 * @return REGCLASS: The work table reference.
 */
CREATE OR REPLACE FUNCTION get_work_table_name(schema TEXT, step_id TEXT)
    RETURNS REGCLASS
    LANGUAGE 'plpgsql'
    STABLE
    PARALLEL SAFE
AS $BODY$
BEGIN
    RETURN (schema ||'.'|| '"job_data_' || step_id || '"')::REGCLASS;
END;
$BODY$;

-- ####################################################################################################################
-- Retry helpers (shared between execute_import_from_s3 / execute_export_to_s3 / send_task_progress) ---

/**
 * is_retryable_s3_error(state TEXT, message TEXT)
 *
 * Returns TRUE if the given error of an aws_s3 import / export is considered transient / retryable.
 *
 * Covered classes:
 *   - 40001 serialization_failure
 *   - 40P01 deadlock_detected
 *   - 55P03 lock_not_available
 *   - 23505 unique_violation           (import only in practice)
 *   - 23P01 exclusion_violation        (import only in practice)
 *   - 53300 too_many_connections
 *   - 08xxx connection_exception family
 *   - 22P02 invalid_text_representation (import only in practice)
 *   - 22P04 bad_copy_file_format        (import only in practice)
 *   - 58000 system_error / could not upload to Amazon S3  (export)
 * Not covered (TBD: clarify):
 *   - 57P01 admin_shutdown
 * Special case:
 *   - XX000 internal_error "Unable to generate pre-signed url, look at engine log for details." (import)
 *     aws_s3 raises it once its own (sub-second) pre-signed URL validation retries are exhausted,
 *     e.g. on S3 503 SlowDown. NOTE: aws_s3 raises the same message for permanent problems
 *     (missing IAM role, wrong bucket / region). The cause is only visible in the engine log,
 *     so those are retried as well and fail after max_attempts.
 *   - 38000 external_routine_exception "S3 stream failed '...'" (import / export)
 *     aws_s3 raises it if the connection to S3 breaks while the object is being streamed,
 *     e.g. "peer closed connection without sending TLS close_notify". 38000 itself is a generic code
 *     used by extensions and PL handlers, so only the aws_s3 stream failures are matched by message.
 *     Added also a special case for S3 503 SlowDown.
 */
CREATE OR REPLACE FUNCTION is_retryable_s3_error(state TEXT, message TEXT)
    RETURNS BOOLEAN
    LANGUAGE 'sql'
    IMMUTABLE
    PARALLEL SAFE
AS $BODY$
    SELECT state IN (
        '40001', '40P01', '55P03',
        '23505', '23P01',
        '53300',
        '08000', '08001', '08003', '08006', '08004',
       -- '57P01', TBD: clarify
        '22P02', '22P04',
        '58000'
    )
    OR (state = 'XX000' AND COALESCE(message, '') ILIKE '%pre-signed url%')
    OR (state = '38000' AND COALESCE(message, '') ILIKE 'S3 stream failed%')
    OR (state = '38000' AND COALESCE(message, '') ILIKE '%reduce your request rate%');
$BODY$;

/**
 * is_retryable_lambda_error(state TEXT, message TEXT)
 *
 * Returns TRUE if the given error of an aws_lambda.invoke() call is considered transient / retryable.
 *
 * Covered:
 *   - XX000 internal_error "invoke API failed"
 *     aws_lambda raises it if the Invoke API request itself fails (e.g. "Unable to connect to endpoint").
 *     In that case the event never reached Lambda, so Lambda's own async retries do not apply.
 *     The actual cause is only contained in the error DETAIL.
 *     XX000 is a catch-all code, so the decision is based on the message.
 */
CREATE OR REPLACE FUNCTION is_retryable_lambda_error(state TEXT, message TEXT)
    RETURNS BOOLEAN
    LANGUAGE 'sql'
    IMMUTABLE
    PARALLEL SAFE
AS $BODY$
    SELECT state = 'XX000' AND COALESCE(message, '') = 'invoke API failed';
$BODY$;

/**
 * retry_backoff_ms(attempts INT, base_delay_ms INT, max_ms INT)
 *
 * Computes exponential backoff delay in milliseconds:
 *   delay = min(base_delay_ms * 2^attempts, max_ms)
 */
CREATE OR REPLACE FUNCTION retry_backoff_ms(
        attempts INT,
        base_delay_ms INT DEFAULT 10000,
        max_ms INT DEFAULT 600000
    )
    RETURNS INT
    LANGUAGE 'sql'
    IMMUTABLE
    PARALLEL SAFE
AS $BODY$
    SELECT LEAST(base_delay_ms * (2 ^ attempts), max_ms)::INT;
$BODY$;

/**
 * wait_before_retry(label TEXT, state TEXT, message TEXT, detail TEXT, attempts INT, max_attempts INT,
 *                   base_delay_ms INT, max_ms INT)
 *
 * To be called from the exception handler of a retrying function, once the caught error was classified
 * as retryable.
 *
 * Behavior:
 *   - If attempts >= max_attempts: raises the final error with the original SQLSTATE. The message contains
 *     label, SQLSTATE, message and DETAIL of the last error, so the cause also ends up in the step's
 *     error message (the failure callback only transports SQLSTATE and SQLERRM).
 *   - Otherwise: sleeps for retry_backoff_ms(attempts, base_delay_ms, max_ms).
 *
 * The DETAIL has to be passed in by the caller, because GET STACKED DIAGNOSTICS only works inside
 * the exception handler itself.
 *
 * Returns:
 *   - VOID
 */
CREATE OR REPLACE FUNCTION wait_before_retry(
        label TEXT,
        state TEXT,
        message TEXT,
        detail TEXT,
        attempts INT,
        max_attempts INT,
        base_delay_ms INT DEFAULT 10000,
        max_ms INT DEFAULT 600000
    )
    RETURNS VOID
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
BEGIN
    IF attempts >= max_attempts THEN
        RAISE EXCEPTION '% failed after % attempts. SQLSTATE: %, Message: %, Detail: %',
            label, max_attempts, state, message, COALESCE(NULLIF(detail, ''), '-')
                USING ERRCODE = state;
    END IF;

    PERFORM pg_sleep(retry_backoff_ms(attempts, base_delay_ms, max_ms) / 1000.0);
END;
$BODY$;

-- ####################################################################################################################
-- Import related helper functions ---

/**
 * Function: tasked_import_from_s3_trigger_for_empty_layer
 * (for tasked import into empty layers)
 *
 * Purpose:
 *   Trigger function to enrich a feature during import from S3 into an empty layer.
 *   It updates the NEW row with metadata and processed geometry.
 *
 * Arguments:
 *   - TG_ARGV[0]: author (TEXT) - The author of the import.
 *   - TG_ARGV[1]: curVersion (BIGINT) - The version to assign to the feature.
 *   - TG_ARGV[2]: retain_meta (BOOLEAN) - Whether to retain existing metadata.
 *
 * Behavior:
 *   - Calls import_from_s3_enrich_feature to process the incoming feature.
 *   - Sets NEW.version and NEW.author.
 *   - Updates NEW.id, NEW.operation, NEW.geo, and NEW.jsondata with enriched values.
 *   - Returns the modified NEW row for further processing.
 *
 * Returns:
 *   - The enriched NEW row (trigger return).
 */
CREATE OR REPLACE FUNCTION tasked_import_from_s3_trigger_for_empty_layer()
    RETURNS trigger
AS $BODY$
DECLARE
    author TEXT := TG_ARGV[0];
    curVersion BIGINT := TG_ARGV[1];
    retain_meta BOOLEAN := TG_ARGV[2]::BOOLEAN;
    feature RECORD;
BEGIN
    -- Skip features marked as deleted
    IF (NEW.jsondata::JSONB#>>'{properties,@ns:com:here:xyz,deleted}')::BOOLEAN IS TRUE THEN
        RETURN NULL;
    END IF;

    SELECT new_jsondata, new_geo, new_operation, new_id
        from import_from_s3_enrich_feature(NEW.jsondata, NEW.geo, retain_meta)
    INTO feature;

    NEW.version = curVersion;
    NEW.author = author;

    NEW.id = feature.new_id;
    NEW.operation = feature.new_operation;
    --NOTE: No xyz_reduce_precision here. import_from_s3_enrich_feature already reduced the precision, and applying
    --it twice is a measurable waste: it round trips the geometry through WKT, which cost about 12% of this path.
    NEW.geo = feature.new_geo;
    NEW.jsondata = feature.new_jsondata;

    RETURN NEW;
END;
$BODY$
    LANGUAGE plpgsql VOLATILE;

/**
 * Function: import_from_s3_enrich_feature
 * (used in plain trigger function - without calling write_features)
 *
 * Purpose:
 *   Enriches a GeoJSON feature for import from S3, ensuring required metadata and geometry are set.
 *   - Assigns a random ID if missing.
 *   - Removes the 'bbox' property.
 *   - Sets the 'type' to 'Feature'.
 *   - Injects metadata (`createdAt`, `updatedAt`) into the properties.
 *   - Optionally retains existing metadata if `retain_meta` is true.
 *   - Extracts and processes geometry from the feature or uses the provided geometry.
 *   - Reduces geometry precision.
 *
 * Arguments:
 *   - jsondata (JSONB): The input feature data.
 *   - geo (geometry): The geometry to use if not present in `jsondata`.
 *   - retain_meta (BOOLEAN, default FALSE): Whether to retain existing metadata.
 *
 * Returns:
 *   - new_jsondata (JSONB): The enriched feature data.
 *   - new_geo (geometry): The processed geometry.
 *   - new_operation (character): The operation type ('I' for insert).
 *   - new_id (TEXT): The feature ID.
 *
 * NOTE on inlining this into the trigger:
 *   Doing so would save the per row SPI call plus the one row tuplestore of this SETOF function, but it was
 *   measured to be worth only about 3% of the import (50k features: 5.74 s versus 5.54 s), while it would remove
 *   the only separately testable unit of this path. Behavior is pinned by EmptyLayerEnrichmentIT.
 */
CREATE OR REPLACE FUNCTION import_from_s3_enrich_feature(IN jsondata JSONB, geo geometry(GeometryZ,4326), retain_meta BOOLEAN DEFAULT FALSE)
    RETURNS TABLE(new_jsondata JSONB, new_geo geometry(GeometryZ,4326), new_operation character, new_id TEXT)
AS $BODY$
DECLARE
    fid TEXT := jsondata->>'id';
    createdAt BIGINT := FLOOR(EXTRACT(epoch FROM NOW()) * 1000);
    --TODO: Align with featureWriter. Currently we are also writing version and author there into the metadata.
    meta JSONB := jsonb_build_object('createdAt', createdAt, 'updatedAt', createdAt);
    properties JSONB;
    geometry_json JSONB;
BEGIN
    IF fid IS NULL THEN
        fid := xyz_random_string(10);
    END IF;

    /*
     * The properties have to be an object, otherwise the metadata below can not be attached to them.
     * Without this coercion a feature whose properties are missing, null or a scalar would silently end up
     * without createdAt and updatedAt, because jsonb_set does not create the intermediate level of a path.
     */
    properties := CASE
        WHEN jsonb_typeof(jsondata->'properties') = 'object' THEN jsondata->'properties'
        ELSE '{}'::JSONB
    END;

    IF retain_meta THEN
        meta := coalesce(jsonb_set(meta, '{createdAt}', (properties->'@ns:com:here:xyz'->>'createdAt')::JSONB), meta);
        meta := coalesce(jsonb_set(meta, '{updatedAt}', (properties->'@ns:com:here:xyz'->>'updatedAt')::JSONB), meta);
    END IF;

    geometry_json := jsondata->'geometry';
    IF geometry_json IS NOT NULL THEN
        -- GeoJson Feature Import
        new_geo := ST_Force3D(ST_GeomFromGeoJSON(NULLIF(geometry_json, 'null'::JSONB)));
    ELSE
        new_geo := ST_Force3D(geo);
    END IF;
    --NOTE: The precision reduction happens here only. The caller must not apply it a second time, it is expensive
    new_geo := xyz_reduce_precision(new_geo, false);

    /*
     * JSONB values are immutable, so every operator applied to one copies the whole document. The result is
     * therefore built in a single construction: the keys which get authoritative values are removed in one pass
     * (the array form of the delete operator) and the merge puts them back. The order of the keys in the output
     * does not depend on this, because JSONB always stores object keys sorted.
     * NOTE: As before, the xyz namespace is replaced rather than merged, so namespace entries of the input are
     * intentionally not carried over.
     */
    new_jsondata := (jsondata - ARRAY['bbox', 'geometry', 'id', 'type', 'properties'])
        || jsonb_build_object(
            'id', fid,
            'type', 'Feature',
            'properties', properties || jsonb_build_object('@ns:com:here:xyz', meta)
        );
    new_operation := 'I';
    new_id := fid;

    RETURN NEXT;
END
$BODY$
LANGUAGE plpgsql VOLATILE;

/**
 * Normalizes one GeoJSON feature for the default express import path.
 *
 * Geometry is extracted into the PostGIS column while the remaining feature is
 * kept as JSONB. Timestamps are added later, after the target operation has
 * been determined.
 *
 * id_was_generated reports whether the returned feature_id had to be generated because the input
 * carried no usable one. The caller needs that information to persist the generated id back into
 * the staging table, and returning it here avoids parsing the whole input document again just to
 * re-answer a question which was already answered while normalizing.
 *
 * NOTE on why this stays a PL/pgSQL function which is called per row:
 *   Turning this into a non volatile LANGUAGE sql function, so that the planner inlines it into a
 *   set based statement, was tried and measured to be about twice as slow (50k features: 0.56 s as a
 *   function versus 1.07 s inlined). The reason is that PostgreSQL offers no way to bind an
 *   intermediate expression inside a query: subqueries and LATERAL subqueries get flattened by the
 *   planner, which substitutes the expression at every reference. In the inlined variant the plan
 *   contained the TEXT to JSONB cast of the input 15 times, so every row was parsed 15 times instead
 *   of once. The local variables of this function are what provides that binding, and they are worth
 *   more than the per call overhead they cost, which was measured at about 2.3 us per row (roughly
 *   17% of the normalization time).
 *   Behavior is pinned by ExpressNormalizationIT, so a future attempt can be validated cheaply.
 */
--CREATE OR REPLACE can not change the return type of an existing function, and id_was_generated was added to it
DROP FUNCTION IF EXISTS normalize_default_import_feature(TEXT);
CREATE OR REPLACE FUNCTION normalize_default_import_feature(input_jsondata TEXT)
    RETURNS TABLE(
        feature_id TEXT,
        normalized_jsondata JSONB,
        normalized_geo geometry(GeometryZ, 4326),
        is_deleted BOOLEAN,
        id_was_generated BOOLEAN
    )
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
DECLARE
    feature JSONB := input_jsondata::JSONB;
    properties JSONB;
    metadata JSONB;
    geometry_json JSONB;
BEGIN
    IF jsonb_typeof(feature) != 'object' THEN
        RAISE EXCEPTION 'Imported entity must be a GeoJSON object.'
            USING ERRCODE = 'XYZ40';
    END IF;

    feature_id := CASE
        WHEN jsonb_typeof(feature->'id') = 'string' THEN NULLIF(feature->>'id', '')
        ELSE NULL
    END;
    id_was_generated := feature_id IS NULL;
    IF id_was_generated THEN
        feature_id := xyz_random_string(16);
    END IF;

    properties := CASE
        WHEN jsonb_typeof(feature->'properties') = 'object' THEN feature->'properties'
        ELSE '{}'::JSONB
    END;
    metadata := CASE
        WHEN jsonb_typeof(properties->'@ns:com:here:xyz') = 'object'
            THEN properties->'@ns:com:here:xyz'
        ELSE '{}'::JSONB
    END;

    /*
     * Reading the flag off the namespace is equivalent to reading it off the fully rebuilt and null stripped
     * document: ->> yields SQL NULL for a JSON null, so an explicit "deleted": null still ends up as false.
     * Determining it this early lets a deletion skip the document reconstruction below entirely.
     */
    is_deleted := COALESCE((metadata->>'deleted')::BOOLEAN, false);
    IF is_deleted THEN
        normalized_jsondata := jsonb_build_object(
            'type', 'Feature',
            'id', feature_id,
            'properties', jsonb_build_object(
                '@ns:com:here:xyz', jsonb_build_object('deleted', true)
            )
        );
        normalized_geo := NULL;
        RETURN NEXT;
        RETURN;
    END IF;

    geometry_json := feature->'geometry';
    normalized_geo := CASE
        WHEN geometry_json IS NULL OR geometry_json = 'null'::JSONB THEN NULL
        ELSE xyz_reduce_precision(ST_Force3D(ST_GeomFromGeoJSON(geometry_json)), false)
    END;

    /*
     * JSONB values are immutable, so every operator applied to one copies the whole document. Building the result
     * in a single construction therefore matters: the keys which get authoritative values are removed in one pass
     * (the array form of the delete operator), and the merge puts them back. Note that the order of the keys in
     * the output does not depend on the construction, because JSONB always stores object keys sorted.
     *
     * Removing the geometry here rather than after the null stripping is equivalent, because a "geometry": null
     * would be dropped by either of the two.
     */
    normalized_jsondata := jsonb_strip_nulls(
        (feature - ARRAY['bbox', 'geometry', 'id', 'type', 'properties'])
        || jsonb_build_object(
            'id', feature_id,
            'type', 'Feature',
            'properties', properties || jsonb_build_object('@ns:com:here:xyz', metadata)
        )
    );
    RETURN NEXT;
END;
$BODY$;

/**
 * Function: execute_import_from_s3
 * (used for tasked import with retries)
 *
 * Purpose:
 *   Imports data from an S3 bucket into a target table using the AWS S3 extension.
 *   Supports automatic retries with exponential backoff for transient errors
 *   (see is_retryable_s3_error() and wait_before_retry()).
 *
 * Arguments:
 *   - schema (TEXT): The schema name (not directly used in the function).
 *   - target_tbl (REGCLASS): The target table to import data into.
 *   - format (TEXT): The import format (used to fetch plugin config).
 *   - s3_bucket (TEXT): The S3 bucket name.
 *   - s3_key (TEXT): The S3 object key.
 *   - s3_region (TEXT): The AWS region of the S3 bucket.
 *   - max_attempts (INT, default 6): Maximum number of retry attempts.
 *   - attempts (INT, default 0): Current attempt count (internal, for recursion).
 *
 * Returns:
 *   - TEXT: Import statistics (e.g., '20 rows imported').
 */
CREATE OR REPLACE FUNCTION execute_import_from_s3(
        schema TEXT,
        target_tbl REGCLASS,
        format TEXT,
        s3_bucket TEXT, s3_key TEXT, s3_region TEXT,
        max_attempts INT DEFAULT 6,
        attempts INT DEFAULT 0
	)
RETURNS TEXT
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
DECLARE
    config RECORD;
    import_statistics TEXT;
    error_detail TEXT;
BEGIN
    SELECT * FROM s3_plugin_config(format) into config;

    EXECUTE format(
            'SELECT aws_s3.table_import_from_s3( '
                ||' ''%1$s'', '
                ||'	%2$L, '
                ||'	%3$L, '
                ||' aws_commons.create_s3_uri(%4$L,%5$L,%6$L)) ',
            target_tbl,
            config.plugin_columns,
            config.plugin_options,
            s3_bucket,
            s3_key,
            s3_region) INTO import_statistics;

    RETURN import_statistics;

    EXCEPTION WHEN OTHERS THEN
        -- A row file never changes after it was written, so a row the COPY rejects for its content fails the same way on every
        -- attempt: raise it at once, with the object key. The other formats retry 22P02 and 22P04 as before.
        IF lower(format) = 'rows_jsonb_v1' AND SQLSTATE IN ('22P04', '22P02', '22003', '22023', '22021', '23502') THEN
            GET STACKED DIAGNOSTICS error_detail = PG_EXCEPTION_DETAIL;
            RAISE EXCEPTION 'Import of % failed: %', s3_key, SQLERRM USING ERRCODE = SQLSTATE, DETAIL = error_detail;
        END IF;

        IF NOT is_retryable_s3_error(SQLSTATE, SQLERRM) THEN
            RAISE;
        END IF;

        GET STACKED DIAGNOSTICS error_detail = PG_EXCEPTION_DETAIL;
        -- Raises once max_attempts is reached, otherwise exponential backoff: 10 s, 20 s, 40 s .. capped at 600 s
        PERFORM wait_before_retry(format('Import of %L', s3_key), SQLSTATE, SQLERRM, error_detail,
            attempts, max_attempts);

        RETURN execute_import_from_s3(
            schema,
            target_tbl,
            format,
            s3_bucket,
            s3_key,
            s3_region,
            max_attempts,
            attempts + 1
        );
END;
$BODY$;

/**
 * Function: execute_export_to_s3
 * (used for tasked export with retries)
 *
 * Purpose:
 *   Exports data from RDS to an S3 bucket using the AWS S3 extension.
 *   Supports automatic retries with exponential backoff for transient errors
 *   (see is_retryable_s3_error() and wait_before_retry()).
 *
 * Arguments:
 *   - s3_bucket (TEXT): The target S3 bucket.
 *   - s3_path (TEXT): The target S3 object key/path.
 *   - s3_region (TEXT): The AWS region of the S3 bucket.
 *   - content_query (TEXT): SQL query producing the content to export.
 *   - max_attempts (INT, default 6): Maximum number of retry attempts.
 *   - attempts (INT, default 0): Current attempt count (internal, for recursion).
 *
 * Returns:
 *   - TABLE(rows_uploaded BIGINT, files_uploaded BIGINT, bytes_uploaded BIGINT):
 *     Export statistics returned by aws_s3.query_export_to_s3.
 */
CREATE OR REPLACE FUNCTION execute_export_to_s3(
        s3_bucket TEXT, s3_path TEXT, s3_region TEXT,
        content_query TEXT,
        max_attempts INT DEFAULT 6,
        attempts INT DEFAULT 0
    )
RETURNS TABLE(rows_uploaded BIGINT, files_uploaded BIGINT, bytes_uploaded BIGINT)
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
DECLARE
    config RECORD;
    export_statistics RECORD;
    error_detail TEXT;
BEGIN
    SELECT * FROM s3_plugin_config('GEOJSON') INTO config;

    EXECUTE format(
           'SELECT * from aws_s3.query_export_to_s3( '
                ||' ''%1$s'', '
                ||' aws_commons.create_s3_uri(%2$L,%3$L,%4$L),'
                ||' %5$L )',
            format('select jsondata || jsonb_build_object(''''geometry'''', ST_AsGeoJSON(geo, 8)::jsonb) from (%1$s) X',
                    REPLACE(content_query, '''', '''''')),
            s3_bucket,
            s3_path,
            s3_region,
            REGEXP_REPLACE(config.plugin_options, '[\(\)]', '', 'g')
            ) INTO export_statistics;

    rows_uploaded := export_statistics.rows_uploaded;
    files_uploaded := export_statistics.files_uploaded;
    bytes_uploaded := export_statistics.bytes_uploaded;
    RETURN NEXT;

    EXCEPTION WHEN OTHERS THEN
        IF NOT is_retryable_s3_error(SQLSTATE, SQLERRM) THEN
            RAISE;
        END IF;

        GET STACKED DIAGNOSTICS error_detail = PG_EXCEPTION_DETAIL;
        -- Raises once max_attempts is reached, otherwise exponential backoff: 10 s, 20 s, 40 s .. capped at 600 s
        PERFORM wait_before_retry(format('Export to %L', s3_path), SQLSTATE, SQLERRM, error_detail,
            attempts, max_attempts);

        RETURN QUERY SELECT * FROM execute_export_to_s3(
            s3_bucket,
            s3_path,
            s3_region,
            content_query,
            max_attempts,
            attempts + 1
        );
END;
$BODY$;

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

-- ####################################################################################################################
-- Task related functions --

/**
 * Function: get_task_item_and_statistics
 *
 * Purpose:
 *   Retrieves statistics about tasks and fetches the next available task item for processing.
 *   - Returns total, started, finalized task counts.
 *   - Returns the next unlocked task item, or indicates if no work is left.
 *
 * Behavior:
 *   1. Gets the current context.
 *   2. Queries the job table for total, started, and finalized tasks.
 *   3. If all tasks are finalized, returns an empty result.
 *   4. Otherwise, attempts to lock and retrieve the next unstarted task.
 *   5. If a task is found, marks it as started and returns it.
 *   6. If all unstarted tasks are locked, waits and retries.
 *   7. If no unstarted tasks exist, returns an empty result.
 *
 * Returns:
 *   TABLE (
 *     total INT,         -- Total number of tasks
 *     started INT,       -- Number of started tasks
 *     finalized INT,     -- Number of finalized tasks
 *     task_id INT,       -- Task identifier (-1 if no work)
 *     task_input JSONB   -- Task input data (empty if no work)
 *   )
 */
CREATE OR REPLACE FUNCTION get_task_item_and_statistics()
    RETURNS TABLE (total INT, started INT, finalized INT, task_id INT, task_input JSONB) AS $$
DECLARE
    v_total INT := 0;
    v_started INT := 0;
    v_finalized INT := 0;
    task_item RECORD;
    ctx JSONB;
BEGIN
    SELECT context() INTO ctx;
    -- Use lock to serialize access to the critical section per step/job table
    PERFORM pg_advisory_xact_lock(hashtext(ctx->>'stepId'));

    -- Get statistics
    EXECUTE format(
            'SELECT
                 COUNT(1)::int,
                 COALESCE(SUM((A.started = true)::int), 0)::int,
                 COALESCE(SUM((A.finalized = true)::int), 0)::int
             FROM %1$s A;',
           get_table_reference(ctx->>'schema', ctx->>'stepId' ,'JOB_TABLE')
    ) INTO v_total, v_started, v_finalized;

    -- No work left
    IF v_total = v_finalized THEN
        RETURN QUERY SELECT v_total, v_started, v_finalized, -1, '{"type" : "Empty"}'::JSONB;
        RETURN;
    END IF;

    -- Retrieve next task_item (will be NULL if all are locked)
    EXECUTE format('SELECT B.task_id, B.task_input
            FROM %1$s B
            WHERE B.started = false
            ORDER BY random()
            LIMIT 1
            FOR UPDATE SKIP LOCKED;',
           get_table_reference(ctx->>'schema', ctx->>'stepId' ,'JOB_TABLE')
    ) INTO task_item;

    -- If a task is found, mark it as started
    IF task_item.task_id IS NOT NULL THEN
        EXECUTE format(
            'UPDATE %1$s C
                SET started = true, started_at = now()
            WHERE C.task_id = %2$L;',
            get_table_reference(ctx->>'schema', ctx->>'stepId' ,'JOB_TABLE'),
            task_item.task_id
       );

       RETURN QUERY SELECT v_total, v_started + 1, v_finalized, task_item.task_id, task_item.task_input;
       RETURN;
    END IF;

    -- no unstarted tasks exist
    -- some started tasks are still running
    -- so return task_id = -1 and let running tasks finish.
    RETURN QUERY
        SELECT
            v_total,
            v_started,
            v_finalized,
            -1,
            '{"type":"Empty"}'::JSONB;
END;
$$ LANGUAGE plpgsql VOLATILE;

/**
 * Function: update_task_item_and_get_task_item_and_statistics
 *
 * Purpose:
 *   Finalizes a task item and returns the updated task statistics together with
 *   the next task item to process, if one is available.
 *
 * Concurrency:
 *   The function acquires a transaction-scoped advisory lock based on the current
 *   stepId. This serializes all callbacks for the same step/job table across
 *   sessions and database connections.
 *
 *   The lock protects the complete finalization decision path:
 *     1. merge the task output and mark the current task as finalized
 *     2. recompute total/started/finalized counters
 *     3. determine whether all tasks are finalized
 *     4. claim the next unstarted task, if any
 *
 *   The lock is released automatically when the surrounding transaction ends.
 *
 * Parameters:
 *   p_task_id:
 *     ID of the task item to finalize.
 *
 *   p_task_output:
 *     JSONB payload to merge into the task item's task_output column.
 *
 *   p_finalized:
 *     Value to write to the finalized flag. Defaults to true.
 *
 * Returns:
 *   TABLE (
 *     total INT,        -- Total number of task items
 *     started INT,      -- Number of task items marked as started
 *     finalized INT,    -- Number of task items marked as finalized
 *     task_id INT,      -- Claimed next task ID, or -1 if no task is available
 *     task_input JSONB, -- Input payload of the claimed task, or {"type":"Empty"}
 *     update_applied BOOLEAN -- Whether the callback updated a non-finalized task
 *   )
 *   If no task is updated, returns the current counters with task_id = -1 without claiming another task.
 *
 * Notes:
 *   The actual statistics calculation and next-task claiming are delegated to
 *   get_task_item_and_statistics(), which uses the same advisory lock key. Re-
 *   acquiring the same transaction-level advisory lock in the same transaction
 *   is safe and does not block.
 */
DROP FUNCTION IF EXISTS update_task_item_and_get_task_item_and_statistics(INT, JSONB, BOOLEAN);
CREATE OR REPLACE FUNCTION update_task_item_and_get_task_item_and_statistics(
    p_task_id INT,
    p_task_output JSONB,
    p_finalized BOOLEAN DEFAULT true
)
    RETURNS TABLE (total INT, started INT, finalized INT, task_id INT, task_input JSONB, update_applied BOOLEAN) AS $$
DECLARE
    v_updated_rows BIGINT;
    v_total INT := 0;
    v_started INT := 0;
    v_finalized INT := 0;
    ctx JSONB;
BEGIN
    SELECT context() INTO ctx;
    -- Set provided task as finalized and store output
    PERFORM pg_advisory_xact_lock(hashtext(ctx->>'stepId'));

    EXECUTE format(
        'UPDATE %1$s t
            SET task_output = (
                    COALESCE(t.task_output, ''{}''::JSONB) || %2$L::JSONB
                ) || jsonb_build_object(
                    ''taskOutput'',
                    COALESCE(t.task_output->''taskOutput'', ''{}''::JSONB)
                    || COALESCE((%2$L::JSONB)->''taskOutput'', ''{}''::JSONB)
                ),
                updated_at = now(), finalized = %3$L
          WHERE t.task_id = %4$L AND t.finalized = false;',
        get_table_reference(ctx->>'schema', ctx->>'stepId', 'JOB_TABLE'),
        p_task_output::TEXT,
        p_finalized,
        p_task_id
    );
    GET DIAGNOSTICS v_updated_rows = ROW_COUNT;

    IF v_updated_rows = 0 THEN
        -- Claim nothing, but allow a redelivered callback to recover a lost completion report.
        EXECUTE format(
            'SELECT COUNT(1)::int,
                    COALESCE(SUM((A.started = true)::int), 0)::int,
                    COALESCE(SUM((A.finalized = true)::int), 0)::int
               FROM %1$s A;',
            get_table_reference(ctx->>'schema', ctx->>'stepId', 'JOB_TABLE')
        ) INTO v_total, v_started, v_finalized;

        RETURN QUERY SELECT v_total, v_started, v_finalized, -1, '{"type":"Empty"}'::JSONB, false;
        RETURN;
    END IF;

    RETURN QUERY SELECT n.total, n.started, n.finalized, n.task_id, n.task_input, true
        FROM get_task_item_and_statistics() n;
END;
$$ LANGUAGE plpgsql VOLATILE;

/**
 * Function: send_task_progress
 *
 * Purpose:
 *   Sends a progress report built by report_task_progress() to the step Lambda.
 *   It runs in the thread asyncify() starts after the COMMIT of the task transaction (see report_task_progress()).
 *
 * Arguments:
 *   - lambda_function_arn (TEXT): ARN of the Lambda function to invoke.
 *   - lambda_region (TEXT): AWS region of the Lambda function.
 *   - request_body (JSON): The UPDATE_CALLBACK request built by report_task_progress().
 *
 * Behavior:
 *   - Invokes the Lambda function asynchronously ('Event') with the request body.
 *   - Retries transient Invoke API failures (see is_retryable_lambda_error()) with exponential backoff:
 *     1 s, 2 s, 4 s, 8 s, 16 s. Afterwards the error is raised (see wait_before_retry()).
 *     A retried call may lead to a duplicate UPDATE_CALLBACK, if the failed request reached Lambda nevertheless.
 *     That is fine, as the step ignores duplicate task updates (Lambda delivers async events at least once anyway).
 *   - An exhausted retry raises in the follow-up thread, after the task transaction committed. No failure callback
 *     is sent then. The state check of the step finds the task query not running any longer and retries the task,
 *     which starts from the committed progress of the task.
 *
 * Returns:
 *   - VOID
 */
CREATE OR REPLACE FUNCTION send_task_progress(
    lambda_function_arn TEXT,
    lambda_region TEXT,
    request_body JSON
)
RETURNS VOID
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
DECLARE
    max_attempts CONSTANT INT := 5;
    attempts INT := 0;
    error_detail TEXT;
BEGIN
    LOOP
        BEGIN
            PERFORM aws_lambda.invoke(aws_commons.create_lambda_function_arn(lambda_function_arn, lambda_region),
                request_body, 'Event');
            RETURN;

            EXCEPTION WHEN OTHERS THEN
                IF NOT is_retryable_lambda_error(SQLSTATE, SQLERRM) THEN
                    RAISE;
                END IF;

                GET STACKED DIAGNOSTICS error_detail = PG_EXCEPTION_DETAIL;
                -- Raises once max_attempts is reached, otherwise exponential backoff: 1 s, 2 s, 4 s, 8 s, 16 s
                PERFORM wait_before_retry(format('Progress report of task %s', request_body->'processUpdate'->>'taskId'),
                    SQLSTATE, SQLERRM, error_detail, attempts, max_attempts, 1000, 16000);
        END;

        attempts := attempts + 1;
    END LOOP;
END
$BODY$;

/**
 * Function: report_task_progress
 *
 * Purpose:
 *   Reports the progress of a specific task to the step Lambda, but only after the task transaction committed.
 *
 * Arguments:
 *   - lambda_function_arn (TEXT): ARN of the Lambda function to invoke.
 *   - lambda_region (TEXT): AWS region of the Lambda function.
 *   - step_payload (JSON): Payload describing the current step context.
 *   - task_id (INT): Identifier of the task being reported.
 *   - task_output (JSONB): Output data of the task.
 *
 * Behavior:
 *   - Builds a JSON request with type 'SpaceBasedTaskUpdate', the task ID and the task output and registers
 *     SELECT send_task_progress(...) with asyncify(query, true). asyncify() keeps it in xyz.next_thread, and
 *     _create_asyncify_query_block() (ext.sql) starts it in a new thread after its COMMIT, the same mechanism as
 *     DatabaseBasedStep.deferAfterCommit(). send_task_progress() invokes the Lambda function.
 *   - Nothing is sent if the transaction or an enclosing EXCEPTION block rolls back, or if the backend is
 *     terminated before the COMMIT. A sent progress therefore always belongs to committed work.
 *   - The follow-up thread carries the labels of the task query, so a cancel of the step kills it as well and the
 *     state check of the step sees the task as running until the report was sent.
 *   - Only one deferred query can be registered per asyncify thread, a later registration replaces the earlier one.
 *     So a task query must call report_task_progress exactly once, as the last work of its transaction.
 *   - It stores nothing. The writer-side imports store the same task output as the committed progress of the task
 *     right before, in the same transaction (see store_committed_output()).
 *
 * Returns:
 *   - VOID
 */
CREATE OR REPLACE FUNCTION report_task_progress(
    lambda_function_arn TEXT,
	lambda_region TEXT,
	step_payload JSON,
	task_id INT,
	task_output JSONB
)
RETURNS VOID
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
DECLARE
    request_body JSON := json_build_object(
        'type','UPDATE_CALLBACK',
        'step', step_payload,
        'processUpdate', json_build_object(
            'type','SpaceBasedTaskUpdate',
            'taskId', task_id,
            'taskOutput', task_output
        )
    );
BEGIN
    PERFORM asyncify(format('SELECT send_task_progress(%L, %L, %L::JSON)',
        lambda_function_arn, lambda_region, request_body::TEXT), true);
END
$BODY$;

/**
 * Function: store_committed_output
 *
 * Purpose:
 *   Stores the output of a task of a writer-side import as the committed progress of the task (column committed_output
 *   of the job table of the step), in the same transaction as the data of the task. Retry and resume of the step
 *   restore task_output from it, so they start from the committed state.
 *
 * Arguments:
 *   - task_id (INT): Identifier of the task.
 *   - task_output (JSONB): Output data of the task, the same that is reported with report_task_progress() afterwards.
 *
 * Behavior:
 *   - The job table is resolved from the query context (schema, stepId) of the task query.
 *   - task_output is merged into committed_output, like the step merges a reported task output into task_output (see
 *     ImportQueryBuilder.buildTaskOutputMergeExpression()): its properties replace the stored ones, except for the counts
 *     in written, which are summed up. Every batch commits once, so each batch is counted once. The counts are only added
 *     for a greater endI: a batch stored again with the same endI (two queries of the task wrote the same batch) keeps the
 *     counts, like the step rejects its repeated report.
 *   - The update is skipped for finalized tasks and if the new progress.endI is lower than the stored one (a missing
 *     endI counts as -1), so the committed progress never moves backwards.
 *
 * Returns:
 *   - VOID
 */
CREATE OR REPLACE FUNCTION store_committed_output(
    task_id INT,
    task_output JSONB
)
RETURNS VOID
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
BEGIN
    EXECUTE format($fmt$UPDATE %s t SET committed_output = (COALESCE(t.committed_output, '{}'::JSONB) || $1) || CASE
            WHEN $1 -> 'written' IS NULL THEN '{}'::JSONB
            --The same endI again (two queries of the task wrote the same batch): keep the counts, count the batch once
            WHEN COALESCE(($1 #>> '{progress,endI}')::BIGINT, -1) <= COALESCE((t.committed_output #>> '{progress,endI}')::BIGINT, -1)
                THEN CASE WHEN t.committed_output ? 'written' THEN jsonb_build_object('written', t.committed_output -> 'written')
                    ELSE '{}'::JSONB END
            ELSE jsonb_build_object('written', jsonb_build_object(
                'inserted', COALESCE((t.committed_output #>> '{written,inserted}')::BIGINT, 0)
                          + COALESCE(($1 #>> '{written,inserted}')::BIGINT, 0),
                'updated', COALESCE((t.committed_output #>> '{written,updated}')::BIGINT, 0)
                          + COALESCE(($1 #>> '{written,updated}')::BIGINT, 0),
                'deleted', COALESCE((t.committed_output #>> '{written,deleted}')::BIGINT, 0)
                          + COALESCE(($1 #>> '{written,deleted}')::BIGINT, 0),
                'rows', COALESCE((t.committed_output #>> '{written,rows}')::BIGINT, 0)
                          + COALESCE(($1 #>> '{written,rows}')::BIGINT, 0)
            ))
        END
        WHERE t.task_id = $2 AND t.finalized = false
        AND COALESCE(($1 #>> '{progress,endI}')::BIGINT, -1) >= COALESCE((t.committed_output #>> '{progress,endI}')::BIGINT, -1)$fmt$,
        get_table_reference(context()->>'schema', context()->>'stepId', 'JOB_TABLE')) USING task_output, task_id;
END
$BODY$;

/**
 * Function: export_to_s3_perform
 * (tasked export to S3)
 *
 * Purpose:
 *   Exports data from RDS to S3 using the AWS S3 extension.
 *   Wraps the export in a DO block for dynamic execution and error handling.
 *   Reports progress to an AWS Lambda function.
 *
 * Arguments:
 *   - task_id (INT): Identifier for the export task.
 *   - s3_bucket (TEXT): Target S3 bucket.
 *   - s3_path (TEXT): Target S3 path.
 *   - s3_region (TEXT): AWS region for S3.
 *   - step_payload (JSON): Step context payload.
 *   - lambda_function_arn (TEXT): ARN of the Lambda function for progress reporting.
 *   - lambda_region (TEXT): AWS region of the Lambda function.
 *   - content_query (TEXT): SQL query for content to export.
 *   - failure_callback (TEXT): Callback to execute on failure.
 *
 * Behavior:
 *   - Fetches plugin config for GEOJSON format.
 *   - Executes export using aws_s3.query_export_to_s3.
 *   - Reports export statistics (bytes, rows, files) to Lambda.
 *   - On error, executes the failure callback.
 *
 * Returns:
 *   - VOID
 */
CREATE OR REPLACE FUNCTION export_to_s3_perform(
        task_id INT,
        s3_bucket TEXT, s3_path TEXT, s3_region TEXT,
        step_payload JSON,
        lambda_function_arn TEXT,
        lambda_region TEXT,
        content_query TEXT,
        failure_callback TEXT
	)
    RETURNS void
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
DECLARE
	sql_text TEXT;
BEGIN
	sql_text = $wrappedouter$ DO
	$wrappedinner$
	DECLARE
		export_statistics RECORD;
        task_id INT := $wrappedouter$||task_id||$wrappedouter$::INT;
		content_query TEXT := $x$$wrappedouter$||coalesce(content_query,'')||$wrappedouter$$x$::TEXT;
        s3_bucket TEXT := '$wrappedouter$||s3_bucket||$wrappedouter$'::TEXT;
		s3_path TEXT := '$wrappedouter$||s3_path||$wrappedouter$'::TEXT;
		s3_region TEXT := '$wrappedouter$||s3_region||$wrappedouter$'::TEXT;
		step_payload JSON := '$wrappedouter$||(step_payload::TEXT)||$wrappedouter$'::JSON;
		lambda_function_arn TEXT := '$wrappedouter$||lambda_function_arn||$wrappedouter$'::TEXT;
		lambda_region TEXT := '$wrappedouter$||lambda_region||$wrappedouter$'::TEXT;
	BEGIN
	    SELECT * FROM execute_export_to_s3(
	        s3_bucket,
	        s3_path,
	        s3_region,
	        content_query
	    ) INTO export_statistics;

		PERFORM report_task_progress(
			 lambda_function_arn,
			 lambda_region,
			 step_payload,
			 task_id,
		     jsonb_build_object(
                'bytes', export_statistics.bytes_uploaded,
                'rows', export_statistics.rows_uploaded,
                'files', export_statistics.files_uploaded::int,
			    'type', 'ExportOutput'
            )
		);

		EXCEPTION
		 	WHEN OTHERS THEN
		 		-- Export has failed
		 		BEGIN
		 			$wrappedouter$ || failure_callback || $wrappedouter$
		 		END;
	END;
	$wrappedinner$ $wrappedouter$;
	EXECUTE sql_text;
END;
$BODY$;

/**
 * Function: perform_import_from_s3_task
 * (tasked import from S3 into RDS)
 *
 * Purpose:
 *   Performs a tasked import from S3 into RDS, handling progress reporting and error callbacks.
 *   Wraps the import logic in a DO block for dynamic execution and error handling.
 *
 * Arguments:
 *   - task_id (INT): Identifier for the import task.
 *   - schema (TEXT): Target schema name.
 *   - target_tbl (REGCLASS): Target table for import.
 *   - format (TEXT): Import format (e\.g\., CSV_JSON_WKB, GEOJSON).
 *   - s3_bucket (TEXT): Source S3 bucket.
 *   - s3_key (TEXT): Source S3 object key.
 *   - s3_region (TEXT): AWS region for S3.
 *   - file_bytes (BIGINT): Size of the file to import.
 *   - step_payload (JSON): Step context payload.
 *   - lambda_function_arn (TEXT): ARN of the Lambda function for progress reporting.
 *   - lambda_region (TEXT): AWS region of the Lambda function.
 *   - failure_callback (TEXT): Callback to execute on failure.
 *
 * Behavior:
 *   - Executes the import using execute_import_from_s3.
 *   - Stores import statistics and file size as the committed progress of the task (store_committed_output) in the same
 *     transaction as the import and reports them to Lambda via report_task_progress, which sends them after the COMMIT.
 *   - On error, executes the failure callback.
 *
 * Returns:
 *   - VOID
 */
CREATE OR REPLACE FUNCTION perform_import_from_s3_task(
        task_id INT,
        schema TEXT,
        target_tbl REGCLASS,
        format TEXT,
        s3_bucket TEXT, s3_key TEXT, s3_region TEXT,
        file_bytes BIGINT,
        target_version BIGINT,
        replace_target_contents BOOLEAN,
        step_payload JSON,
        lambda_function_arn TEXT,
        lambda_region TEXT,
        failure_callback TEXT
	)
    RETURNS void
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
DECLARE
	sql_text TEXT;
BEGIN
	sql_text = $wrappedouter$ DO
	$wrappedinner$
	DECLARE
        import_statistics TEXT;
        task_output JSONB;

        task_id INT := $wrappedouter$||task_id||$wrappedouter$::INT;
        schema TEXT := '$wrappedouter$||schema||$wrappedouter$'::TEXT;
        target_tbl REGCLASS := '$wrappedouter$||target_tbl||$wrappedouter$'::REGCLASS;
        format TEXT := '$wrappedouter$||format||$wrappedouter$'::TEXT;
        s3_bucket TEXT := '$wrappedouter$||s3_bucket||$wrappedouter$'::TEXT;
		s3_key TEXT := '$wrappedouter$||s3_key||$wrappedouter$'::TEXT;
		s3_region TEXT := '$wrappedouter$||s3_region||$wrappedouter$'::TEXT;
        file_bytes BIGINT := '$wrappedouter$||file_bytes||$wrappedouter$'::BIGINT;
        target_version BIGINT := '$wrappedouter$||target_version||$wrappedouter$'::BIGINT;
        replace_target_contents BOOLEAN := '$wrappedouter$||replace_target_contents||$wrappedouter$'::BOOLEAN;
		step_payload JSON := '$wrappedouter$||(step_payload::TEXT)||$wrappedouter$'::JSON;
		lambda_function_arn TEXT := '$wrappedouter$||lambda_function_arn||$wrappedouter$'::TEXT;
		lambda_region TEXT := '$wrappedouter$||lambda_region||$wrappedouter$'::TEXT;
	BEGIN
        IF replace_target_contents THEN
            EXECUTE format('TRUNCATE TABLE %s RESTART IDENTITY', target_tbl);
        END IF;

        SELECT execute_import_from_s3(
            schema,
            target_tbl,
            format,
            s3_bucket,
            s3_key,
            s3_region
        ) INTO import_statistics;

        task_output := jsonb_build_object(
                'importStatistics', import_statistics,
                'fileBytes', file_bytes,
		        'targetVersion', target_version,
                'type', 'ImportOutput'
            );
        PERFORM store_committed_output(task_id, task_output);
		PERFORM report_task_progress(
			 lambda_function_arn,
			 lambda_region,
			 step_payload,
			 task_id,
		     task_output
		);

		EXCEPTION
		 	WHEN OTHERS THEN
		 		BEGIN
		 			$wrappedouter$ || failure_callback || $wrappedouter$
		 		END;
	END;
	$wrappedinner$ $wrappedouter$;
	EXECUTE sql_text;
END;
$BODY$;

/**
 * Function: perform_statement_task
 * (one statement of a task, e.g., one index of a leaf of a hash-partitioned head)
 *
 * Purpose:
 *   Runs one statement of a task in its own transaction, stores the number of the statement as the committed progress of the
 *   task and reports it to the step, so that the step starts the next statement of the task.
 *
 * Arguments:
 *   - task_id (INT): Identifier of the task.
 *   - leaf (TEXT): The table the statements of the task work on, reported in the task output.
 *   - statement_no (INT): The number of the statement within the statements of the task, starting at 1.
 *   - statement_count (INT): The number of statements of the task.
 *   - statement (TEXT): The statement. It must not contain the dollar-quote tags of this function.
 *   - unique_leaf (TEXT): The leaf whose unique index the statement builds, NULL for any other statement.
 *   - step_payload (JSON): Step context payload.
 *   - lambda_function_arn (TEXT): ARN of the Lambda function for progress reporting.
 *   - lambda_region (TEXT): AWS region of the Lambda function.
 *   - failure_callback (TEXT): Callback to execute on failure.
 *
 * Behavior:
 *   - Every value enters the executed block as a quoted literal, so a statement may contain quotes and dollar-quoted blocks.
 *   - If the statement fails with a unique violation and unique_leaf is set, it raises XYZ54 with the message
 *     'Duplicate ids in leaf <leaf>: <detail of the violation>', which names one duplicated id.
 *   - Stores {"type": "LeafIndexOutput", "leaf": ..., "progress": {"endI": statement_no}, "total": statement_count} as the
 *     committed progress of the task (store_committed_output) in the same transaction as the statement, and reports it with
 *     report_task_progress, which sends it after the COMMIT.
 *   - On error, executes the failure callback.
 *
 * Returns:
 *   - VOID
 */
CREATE OR REPLACE FUNCTION perform_statement_task(
        task_id INT,
        leaf TEXT,
        statement_no INT,
        statement_count INT,
        statement TEXT,
        unique_leaf TEXT,
        step_payload JSON,
        lambda_function_arn TEXT,
        lambda_region TEXT,
        failure_callback TEXT
	)
    RETURNS void
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
DECLARE
	sql_text TEXT;
BEGIN
	sql_text = $wrappedouter$ DO
	$wrappedinner$
	DECLARE
        task_output JSONB;
        violation_detail TEXT;

        task_id INT := $wrappedouter$ || task_id || $wrappedouter$::INT;
        leaf TEXT := $wrappedouter$ || quote_literal(leaf) || $wrappedouter$::TEXT;
        statement_no INT := $wrappedouter$ || statement_no || $wrappedouter$::INT;
        statement_count INT := $wrappedouter$ || statement_count || $wrappedouter$::INT;
        statement_text TEXT := $wrappedouter$ || quote_literal(statement) || $wrappedouter$::TEXT;
        unique_leaf TEXT := $wrappedouter$ || quote_nullable(unique_leaf) || $wrappedouter$::TEXT;
		step_payload JSON := $wrappedouter$ || quote_literal(step_payload::TEXT) || $wrappedouter$::JSON;
		lambda_function_arn TEXT := $wrappedouter$ || quote_literal(lambda_function_arn) || $wrappedouter$::TEXT;
		lambda_region TEXT := $wrappedouter$ || quote_literal(lambda_region) || $wrappedouter$::TEXT;
	BEGIN
        BEGIN
            EXECUTE statement_text;
        EXCEPTION
            WHEN unique_violation THEN
                IF unique_leaf IS NULL THEN
                    RAISE;
                END IF;
                GET STACKED DIAGNOSTICS violation_detail = PG_EXCEPTION_DETAIL;
                RAISE EXCEPTION 'Duplicate ids in leaf %: %', unique_leaf, violation_detail USING ERRCODE = 'XYZ54';
        END;

        task_output := jsonb_build_object(
                'type', 'LeafIndexOutput',
                'leaf', leaf,
                'progress', jsonb_build_object('endI', statement_no),
                'total', statement_count
            );
        PERFORM store_committed_output(task_id, task_output);
		PERFORM report_task_progress(
			 lambda_function_arn,
			 lambda_region,
			 step_payload,
			 task_id,
		     task_output
		);

		EXCEPTION
		 	WHEN OTHERS THEN
		 		BEGIN
		 			$wrappedouter$ || failure_callback || $wrappedouter$
		 		END;
	END;
	$wrappedinner$ $wrappedouter$;
	EXECUTE sql_text;
END;
$BODY$;

/**
 * Writes one bounded range of staged features without invoking the PLV8 FeatureWriter.
 *
 * The function currently supports the OLD_LAYOUT table shape used by tasked imports.
 * Duplicate IDs are collapsed to the last source row in this range and overwrite an
 * existing row at the same target version.
 *
 * NOTE on optimizing this function:
 *   The normalization and staging work below was optimized deliberately without touching the
 *   transaction shape, the set of rows written, the batch boundaries or the stale head detection, so
 *   that the behavior under concurrent readers and writers of the target space stays unchanged by
 *   construction rather than by testing. Three further ideas were considered and left out for that
 *   reason, since a target space is expected to be written to while an import runs:
 *     - Enlarging the batch window (target_mb) multiplies the number of HEAD rows locked by the
 *       UPDATE below and the time they are held, and it widens the window in which a concurrent
 *       writer can push a HEAD above current_version and turn the batch into an XYZ49 retry.
 *     - Merging the stale head probe into the writes query changes when and how that conflict is
 *       detected, which is exactly the semantics to keep constant.
 *     - Replacing the row loop by one set based statement is safe for locking but changes which rows
 *       land in which batch, and the byte budget boundary has no test coverage yet, because every
 *       scenario of the reused FeatureWriter suites writes a single feature per batch.
 */
--super_bound_version was added; without dropping the old signature, a reused versioned schema keeps both overloads and 9-arg calls become ambiguous
DROP FUNCTION IF EXISTS execute_express_import_batch(REGCLASS, REGCLASS, REGCLASS, TEXT, BIGINT, NUMERIC, TEXT, BIGINT, BOOLEAN);
--The counts were added to the result columns, which CREATE OR REPLACE can not change
DROP FUNCTION IF EXISTS execute_express_import_batch(REGCLASS, REGCLASS, REGCLASS, TEXT, BIGINT, NUMERIC, TEXT, BIGINT, BOOLEAN, BIGINT);
CREATE OR REPLACE FUNCTION execute_express_import_batch(
        source_tbl REGCLASS,
        target_tbl REGCLASS,
        super_tbl REGCLASS,
        space_context TEXT,
        range_start BIGINT,
        target_mb NUMERIC,
        author TEXT,
        current_version BIGINT,
        history_enabled BOOLEAN,
        super_bound_version BIGINT DEFAULT NULL
    )
RETURNS TABLE(
        pulled_count INT,
        pulled_bytes BIGINT,
        selected_range_start BIGINT,
        selected_range_end BIGINT,
        finished BOOLEAN,
        --What this batch has changed in the space as it is shown
        inserted_count BIGINT,
        updated_count BIGINT,
        deleted_count BIGINT
    )
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
DECLARE
    source_row RECORD;
    normalized RECORD;
    row_bytes BIGINT;
    target_bytes BIGINT;
    generated_id_count BIGINT;
    batch_timestamp BIGINT := FLOOR(EXTRACT(epoch FROM clock_timestamp()) * 1000);
    target_schema TEXT;
    target_table TEXT;
    super_join TEXT;
    super_version_predicate TEXT;
    sql_text TEXT;
    has_stale_head BOOLEAN;
    written_deletions BIGINT;
    is_composite BOOLEAN := super_tbl IS NOT NULL;
    is_old_layout BOOLEAN;
    previous_lock_timeout TEXT;
BEGIN
    IF source_tbl IS NULL OR target_tbl IS NULL THEN
        RAISE EXCEPTION 'source_tbl and target_tbl must be provided.'
            USING ERRCODE = 'XYZ40';
    END IF;
    IF range_start IS NULL THEN
        RAISE EXCEPTION 'range_start must be provided.'
            USING ERRCODE = 'XYZ40';
    END IF;
    IF target_mb IS NULL OR target_mb <= 0 THEN
        RAISE EXCEPTION 'target_mb must be provided and > 0.'
            USING ERRCODE = 'XYZ40';
    END IF;
    IF current_version IS NULL OR current_version <= 0 THEN
        RAISE EXCEPTION 'current_version must be provided and > 0.'
            USING ERRCODE = 'XYZ40';
    END IF;

    space_context := COALESCE(UPPER(space_context), 'DEFAULT');
    IF space_context NOT IN ('DEFAULT', 'EXTENSION') THEN
        RAISE EXCEPTION 'Unsupported space context: %', space_context
            USING ERRCODE = 'XYZ40';
    END IF;

    SELECT a.atttypid = 'jsonb'::REGTYPE
      INTO is_old_layout
      FROM pg_attribute a
     WHERE a.attrelid = target_tbl
       AND a.attname = 'jsondata'
       AND a.attnum > 0
       AND NOT a.attisdropped;
    IF NOT COALESCE(is_old_layout, false) THEN
        RAISE EXCEPTION 'Express import currently supports OLD_LAYOUT target tables only.'
            USING ERRCODE = 'XYZ40';
    END IF;

    target_bytes := (target_mb * 1024 * 1024)::BIGINT;
    pulled_count := 0;
    pulled_bytes := 0;
    generated_id_count := 0;
    selected_range_start := NULL;
    selected_range_end := NULL;
    finished := false;
    inserted_count := 0;
    updated_count := 0;
    deleted_count := 0;

    DROP TABLE IF EXISTS pg_temp.xyz_express_import_batch;
    CREATE TEMP TABLE xyz_express_import_batch (
        i BIGINT PRIMARY KEY,
        feature_id TEXT NOT NULL,
        normalized_jsondata JSONB NOT NULL,
        normalized_geo geometry(GeometryZ, 4326),
        is_deleted BOOLEAN NOT NULL,
        feature_bytes BIGINT NOT NULL,
        id_was_generated BOOLEAN NOT NULL
    ) ON COMMIT DROP;

    FOR source_row IN EXECUTE format(
        'SELECT i, jsondata FROM %s WHERE jsondata IS NOT NULL AND i >= $1 ORDER BY i',
        source_tbl
    ) USING range_start
    LOOP
        row_bytes := octet_length(source_row.jsondata);
        IF pulled_count > 0 AND pulled_bytes + row_bytes > target_bytes THEN
            EXIT;
        END IF;

        SELECT *
          INTO normalized
          FROM normalize_default_import_feature(source_row.jsondata);

        INSERT INTO pg_temp.xyz_express_import_batch(
            i, feature_id, normalized_jsondata, normalized_geo, is_deleted, feature_bytes, id_was_generated
        ) VALUES (
            source_row.i,
            normalized.feature_id,
            normalized.normalized_jsondata,
            normalized.normalized_geo,
            normalized.is_deleted,
            row_bytes,
            normalized.id_was_generated
        );

        IF normalized.id_was_generated THEN
            generated_id_count := generated_id_count + 1;
        END IF;

        pulled_count := pulled_count + 1;
        pulled_bytes := pulled_bytes + row_bytes;
        selected_range_start := COALESCE(selected_range_start, source_row.i);
        selected_range_end := source_row.i;
    END LOOP;

    IF pulled_count = 0 THEN
        finished := true;
        RETURN NEXT;
        RETURN;
    END IF;

    /*
     * Persist the generated ids back into the staging table, so that a resume or a retry of the same
     * range produces the same ids again. This is done as one set based statement after the pull loop
     * instead of one statement per row, and it is skipped entirely for the common case of inputs which
     * already carry their ids.
     */
    IF generated_id_count > 0 THEN
        EXECUTE format(
            'UPDATE %s s
                SET jsondata = jsonb_set(s.jsondata::JSONB, ''{id}'', to_jsonb(b.feature_id), true)::TEXT
               FROM pg_temp.xyz_express_import_batch b
              WHERE b.i = s.i
                AND b.id_was_generated',
            source_tbl
        );
    END IF;

    DROP TABLE IF EXISTS pg_temp.xyz_express_import_final;
    CREATE TEMP TABLE xyz_express_import_final ON COMMIT DROP AS
        SELECT DISTINCT ON (feature_id)
               i, feature_id, normalized_jsondata, normalized_geo, is_deleted, feature_bytes
          FROM pg_temp.xyz_express_import_batch
         ORDER BY feature_id, i DESC;
    CREATE UNIQUE INDEX ON xyz_express_import_final(feature_id);
    /*
     * A table created by CREATE TABLE AS carries no statistics, so the planner would fall back to
     * default estimates when this batch gets joined against the target table below. Since the batch
     * size varies by orders of magnitude between imports, those estimates decide between per row
     * index probes and a hash join over the HEAD partition. Analyzing it is cheap compared to a
     * badly planned join over the whole batch.
     */
    ANALYZE pg_temp.xyz_express_import_final;

    EXECUTE format(
        'SELECT EXISTS (
             SELECT 1
               FROM %s t
               JOIN pg_temp.xyz_express_import_final f ON f.feature_id = t.id
              WHERE t.next_version = max_bigint()
                AND t.version > $1
         )',
        target_tbl
    ) INTO has_stale_head USING current_version;
    IF has_stale_head THEN
        RAISE EXCEPTION 'The import target version % is older than an existing feature HEAD.', current_version
            USING HINT = 'Retry the unfinished import with a newly allocated target version.',
                  ERRCODE = 'XYZ49';
    END IF;

    -- A base space bound to a specific version exposes the rows which were live at that version, not its current HEAD
    super_version_predicate := CASE
        WHEN super_bound_version IS NULL THEN 'st.next_version = max_bigint()'
        ELSE format('st.version <= %s AND st.next_version > %s', super_bound_version, super_bound_version)
    END;

    super_join := CASE
        WHEN super_tbl IS NULL THEN
            'LEFT JOIN LATERAL (SELECT NULL::TEXT AS id, NULL::JSONB AS jsondata WHERE false) s ON true'
        ELSE format(
            'LEFT JOIN LATERAL (
                 SELECT st.id, st.jsondata
                   FROM %s st
                  WHERE st.id = f.feature_id
                    AND %s
                    AND st.operation != ''D''
                  LIMIT 1
             ) s ON true',
            super_tbl, super_version_predicate
        )
    END;

    DROP TABLE IF EXISTS pg_temp.xyz_express_import_writes;
    IF history_enabled THEN
        sql_text := format($fmt$
            CREATE TEMP TABLE xyz_express_import_writes ON COMMIT DROP AS
            WITH state AS (
                SELECT f.*,
                       p.id IS NOT NULL AS target_exists,
                       p.id IS NOT NULL AND p.operation != 'D' AS target_live,
                       p.operation AS target_operation,
                       p.jsondata AS target_jsondata,
                       current_row.id IS NOT NULL AS current_exists,
                       current_row.jsondata AS current_jsondata,
                       current_row.operation AS current_operation,
                       s.id IS NOT NULL AS super_exists,
                       s.jsondata AS super_jsondata
                  FROM pg_temp.xyz_express_import_final f
                  LEFT JOIN LATERAL (
                      SELECT t.id, t.operation, t.jsondata
                        FROM %1$s t
                       WHERE t.id = f.feature_id
                         AND t.version < $1
                         AND t.next_version IN (max_bigint(), $1)
                       ORDER BY t.version DESC
                       LIMIT 1
                  ) p ON true
                  LEFT JOIN LATERAL (
                      SELECT t.id, t.jsondata, t.operation
                        FROM %1$s t
                       WHERE t.id = f.feature_id
                         AND t.version = $1
                         AND t.next_version = max_bigint()
                       LIMIT 1
                  ) current_row ON true
                  %2$s
            ),
            classified AS (
                SELECT state.*,
                       CASE
                           WHEN NOT is_deleted THEN 'UPSERT'
                           WHEN $2 = 'DEFAULT' THEN 'UPSERT'
                           WHEN target_live THEN 'UPSERT'
                           ELSE 'NOOP'
                       END AS action,
                       CASE
                           WHEN NOT is_deleted THEN CASE WHEN target_live THEN 'U' ELSE 'I' END
                           WHEN $2 = 'DEFAULT' THEN
                               CASE
                                   WHEN NOT $4 THEN 'H'
                                   WHEN target_live THEN CASE WHEN super_exists THEN 'J' ELSE 'D' END
                                   ELSE 'H'
                               END
                           WHEN target_live THEN 'D'
                           ELSE NULL
                       END::CHAR AS operation,
                       --Whether the space showed the feature before this batch (also if an earlier batch of the import wrote it).
                       --A D row (unlike H / J) does not hide the feature of the base.
                       CASE
                           WHEN current_exists THEN current_operation NOT IN ('H', 'J') AND (current_operation != 'D' OR super_exists)
                           WHEN target_exists THEN target_operation NOT IN ('H', 'J') AND (target_operation != 'D' OR super_exists)
                           ELSE super_exists
                       END AS visible_before
                  FROM state
            )
            SELECT classified.*,
                   CASE
                       WHEN current_exists THEN
                           COALESCE((current_jsondata#>>'{properties,@ns:com:here:xyz,createdAt}')::BIGINT, $3)
                       -- A feature which is only inherited from the base space is modified, not created, by this write
                       WHEN operation = 'I' AND $2 = 'DEFAULT' AND super_exists THEN
                           COALESCE((super_jsondata#>>'{properties,@ns:com:here:xyz,createdAt}')::BIGINT, -1)
                       WHEN operation IN ('I', 'H') THEN $3
                       ELSE COALESCE(
                           (target_jsondata#>>'{properties,@ns:com:here:xyz,createdAt}')::BIGINT,
                           -1
                       )
                   END AS created_at
              FROM classified
        $fmt$, target_tbl, super_join);
        EXECUTE sql_text USING current_version, space_context, batch_timestamp, is_composite;

        SELECT n.nspname, c.relname
          INTO target_schema, target_table
          FROM pg_class c
          JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE c.oid = target_tbl;
        -- Creating the partition needs an ACCESS EXCLUSIVE lock on the root table, which a long-running reader can block.
        -- The wait is bounded to 200 ms. The partition of the batch's own version must exist, so a lock timeout (55P03) is
        -- not swallowed: it fails the batch, which is retryable. The previous lock_timeout is restored after the creation.
        previous_lock_timeout := current_setting('lock_timeout');
        PERFORM set_config('lock_timeout', '200ms', true);
        PERFORM xyz_create_history_partition(
            target_schema,
            target_table,
            FLOOR(current_version / 100000)::BIGINT,
            100000::BIGINT
        );
        PERFORM set_config('lock_timeout', previous_lock_timeout, true);

        EXECUTE format(
            'UPDATE %s t
                SET next_version = $1
               FROM pg_temp.xyz_express_import_writes w
              WHERE w.action = ''UPSERT''
                AND t.id = w.feature_id
                AND t.next_version = max_bigint()
                AND t.version < $1',
            target_tbl
        ) USING current_version;

        EXECUTE format($fmt$
            INSERT INTO %1$s AS tbl
                (id, version, operation, author, jsondata, geo)
            SELECT w.feature_id,
                   $1,
                   w.operation,
                   $2,
                   jsonb_set(
                       w.normalized_jsondata,
                       '{properties,@ns:com:here:xyz}',
                       COALESCE(
                           w.normalized_jsondata#>'{properties,@ns:com:here:xyz}',
                           '{}'::JSONB
                       ) || jsonb_build_object(
                           'createdAt', w.created_at,
                           'updatedAt', $3
                       ),
                       true
                   ),
                   w.normalized_geo
              FROM pg_temp.xyz_express_import_writes w
             WHERE w.action = 'UPSERT'
            ON CONFLICT (id, version, next_version) DO UPDATE SET
                operation = EXCLUDED.operation,
                author = EXCLUDED.author,
                jsondata = jsonb_set(
                    EXCLUDED.jsondata,
                    '{properties,@ns:com:here:xyz,createdAt}',
                    COALESCE(
                        tbl.jsondata#>'{properties,@ns:com:here:xyz,createdAt}',
                        EXCLUDED.jsondata#>'{properties,@ns:com:here:xyz,createdAt}'
                    )
                ),
                geo = EXCLUDED.geo
        $fmt$, target_tbl) USING current_version, author, batch_timestamp;

        --With history, every UPSERT is a new version, also if it does not differ. A deletion counts only if the feature was visible.
        SELECT COUNT(*) FILTER (WHERE NOT is_deleted AND NOT visible_before),
               COUNT(*) FILTER (WHERE NOT is_deleted AND visible_before),
               COUNT(*) FILTER (WHERE is_deleted AND visible_before)
          INTO inserted_count, updated_count, deleted_count
          FROM pg_temp.xyz_express_import_writes
         WHERE action = 'UPSERT';
    ELSE
        sql_text := format($fmt$
            CREATE TEMP TABLE xyz_express_import_writes ON COMMIT DROP AS
            SELECT f.*,
                   t.id IS NOT NULL AS target_exists,
                   t.id IS NOT NULL AND t.operation != 'D' AS target_live,
                   s.id IS NOT NULL AS super_exists,
                   --Whether the space showed the feature before (a D row does not hide the feature of the base)
                   CASE
                       WHEN t.id IS NOT NULL THEN t.operation NOT IN ('H', 'J') AND (t.operation != 'D' OR s.id IS NOT NULL)
                       ELSE s.id IS NOT NULL
                   END AS visible_before,
                   CASE
                       WHEN NOT f.is_deleted THEN 'UPSERT'
                       WHEN $1 != 'DEFAULT' THEN CASE WHEN t.id IS NOT NULL THEN 'DELETE' ELSE 'NOOP' END
                       WHEN NOT $2 THEN CASE WHEN t.id IS NOT NULL AND t.operation != 'D' THEN 'DELETE' ELSE 'UPSERT' END
                       WHEN t.id IS NOT NULL AND t.operation != 'D' AND s.id IS NULL THEN 'DELETE'
                       ELSE 'UPSERT'
                   END AS action,
                   CASE WHEN f.is_deleted THEN 'H' ELSE 'I' END::CHAR AS operation
              FROM pg_temp.xyz_express_import_final f
              LEFT JOIN LATERAL (
                  SELECT tt.id, tt.operation
                    FROM %1$s tt
                   WHERE tt.id = f.feature_id
                     AND tt.next_version = max_bigint()
                   LIMIT 1
              ) t ON true
              %2$s
        $fmt$, target_tbl, super_join);
        EXECUTE sql_text USING space_context, is_composite;

        --Counts each removed feature once, if it was visible (removing a deletion marker does not count)
        EXECUTE format($fmt$
            WITH deleted AS (
                DELETE FROM %1$s t
                 USING pg_temp.xyz_express_import_writes w
                 WHERE w.action = 'DELETE'
                   AND t.id = w.feature_id
                RETURNING t.id
            )
            SELECT COUNT(DISTINCT deleted.id)
              FROM deleted
              JOIN pg_temp.xyz_express_import_writes w ON w.feature_id = deleted.id
             WHERE w.visible_before
        $fmt$, target_tbl)
        INTO deleted_count;

        --Without history, an UPSERT which does not differ is skipped, so only the returned rows are counted
        EXECUTE format($fmt$
            WITH written AS (
                INSERT INTO %1$s AS tbl
                    (id, version, operation, author, jsondata, geo)
                SELECT w.feature_id,
                       $1,
                       w.operation,
                       $2,
                       jsonb_set(
                           w.normalized_jsondata,
                           '{properties,@ns:com:here:xyz}',
                           COALESCE(
                               w.normalized_jsondata#>'{properties,@ns:com:here:xyz}',
                               '{}'::JSONB
                           ) || jsonb_build_object(
                               'createdAt', $3,
                               'updatedAt', $3
                           ),
                           true
                       ),
                       w.normalized_geo
                  FROM pg_temp.xyz_express_import_writes w
                 WHERE w.action = 'UPSERT'
                ON CONFLICT (id, next_version) DO UPDATE SET
                    version = greatest(tbl.version, EXCLUDED.version),
                    operation = CASE WHEN EXCLUDED.operation = 'H' THEN 'J' ELSE 'U' END,
                    author = EXCLUDED.author,
                    jsondata = jsonb_set(
                        EXCLUDED.jsondata,
                        '{properties,@ns:com:here:xyz,createdAt}',
                        tbl.jsondata#>'{properties,@ns:com:here:xyz,createdAt}'
                    ),
                    geo = EXCLUDED.geo
                WHERE
                    EXCLUDED.jsondata #- ARRAY['properties', '@ns:com:here:xyz']
                        IS DISTINCT FROM tbl.jsondata #- ARRAY['properties', '@ns:com:here:xyz']
                    OR EXCLUDED.geo IS DISTINCT FROM tbl.geo
                RETURNING tbl.id
            )
            SELECT COUNT(*) FILTER (WHERE NOT w.is_deleted AND NOT w.visible_before),
                   COUNT(*) FILTER (WHERE NOT w.is_deleted AND w.visible_before),
                   COUNT(*) FILTER (WHERE w.is_deleted AND w.visible_before)
              FROM written
              JOIN pg_temp.xyz_express_import_writes w ON w.feature_id = written.id
        $fmt$, target_tbl)
        INTO inserted_count, updated_count, written_deletions
        USING current_version, author, batch_timestamp;

        deleted_count := deleted_count + written_deletions;
    END IF;

    RETURN NEXT;
EXCEPTION
    WHEN unique_violation THEN
        RAISE EXCEPTION 'The import target version % became stale while writing the batch.', current_version
            USING HINT = 'Retry the unfinished import with a newly allocated target version.',
                  ERRCODE = 'XYZ49';
END;
$BODY$;

/**
 * Executes one default-import range through the PostgreSQL express writer and
 * reports progress using the existing tasked-import callback protocol.
 * The progress is stored as the committed progress of the task (see store_committed_output()) in the same transaction
 * as the batch and sent to the step Lambda after the COMMIT (see report_task_progress()).
 */
--super_bound_version was added; drop the old signature so a reused versioned schema does not keep a stale overload
DROP FUNCTION IF EXISTS perform_express_import_from_tmp_table_task(INT, REGCLASS, REGCLASS, REGCLASS, TEXT, BIGINT, NUMERIC, TEXT, BIGINT, BOOLEAN, JSON, TEXT, TEXT, TEXT);
CREATE OR REPLACE FUNCTION perform_express_import_from_tmp_table_task(
        task_id INT,
        source_tbl REGCLASS,
        target_tbl REGCLASS,
        super_tbl REGCLASS,
        space_context TEXT,
        range_start BIGINT,
        target_mb NUMERIC,
        author TEXT,
        current_version BIGINT,
        history_enabled BOOLEAN,
        super_bound_version BIGINT,
        step_payload JSON,
        lambda_function_arn TEXT,
        lambda_region TEXT,
        failure_callback TEXT
    )
    RETURNS void
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
DECLARE
    sql_text TEXT;
BEGIN
    sql_text = $wrappedouter$ DO
    $wrappedinner$
    DECLARE
        batch_result RECORD;
        blank_rows BIGINT;
        last_i BIGINT;
        task_output JSONB;
        task_id INT := $wrappedouter$||task_id||$wrappedouter$::INT;
        source_tbl REGCLASS := to_regclass('$wrappedouter$||source_tbl::TEXT||$wrappedouter$');
        target_tbl REGCLASS := to_regclass('$wrappedouter$||target_tbl::TEXT||$wrappedouter$');
        super_tbl REGCLASS := to_regclass('$wrappedouter$||COALESCE(super_tbl::TEXT, '')||$wrappedouter$');
        space_context TEXT := '$wrappedouter$||space_context||$wrappedouter$'::TEXT;
        range_start BIGINT := $wrappedouter$||range_start||$wrappedouter$::BIGINT;
        target_mb NUMERIC := $wrappedouter$||target_mb||$wrappedouter$::NUMERIC;
        author TEXT := '$wrappedouter$||author||$wrappedouter$'::TEXT;
        current_version BIGINT := $wrappedouter$||current_version||$wrappedouter$::BIGINT;
        history_enabled BOOLEAN := $wrappedouter$||history_enabled||$wrappedouter$::BOOLEAN;
        -- COALESCE to the literal NULL, so that an unbound base does not collapse the whole generated statement
        super_bound_version BIGINT := $wrappedouter$||COALESCE(super_bound_version::TEXT, 'NULL')||$wrappedouter$::BIGINT;
        step_payload JSON := '$wrappedouter$||step_payload::TEXT||$wrappedouter$'::JSON;
        lambda_function_arn TEXT := '$wrappedouter$||lambda_function_arn||$wrappedouter$'::TEXT;
        lambda_region TEXT := '$wrappedouter$||lambda_region||$wrappedouter$'::TEXT;
    BEGIN
        SELECT *
          INTO batch_result
          FROM execute_express_import_batch(
              source_tbl,
              target_tbl,
              super_tbl,
              space_context,
              range_start,
              target_mb,
              author,
              current_version,
              history_enabled,
              super_bound_version
          );

        IF batch_result.finished THEN
            --Blank lines of the file are loaded as NULL rows, they are reported as processed, so that all rows of the task are counted
            EXECUTE format('SELECT count(*), max(i) FROM %s WHERE i >= %s', source_tbl, range_start)
                INTO blank_rows, last_i;
        END IF;

        IF batch_result.finished AND blank_rows > 0 THEN
            task_output := jsonb_build_object(
                    'progress', jsonb_build_object('type', 'ImportOutput$ImportProgress', 'tmpTableLoaded', false,
                        'startI', range_start, 'endI', last_i),
                    'expressImport', true,
                    'written', jsonb_build_object('inserted', 0, 'updated', 0, 'deleted', 0, 'rows', blank_rows),
                    'targetVersion', current_version,
                    'type', 'ImportOutput');
            PERFORM store_committed_output(task_id, task_output);
            PERFORM report_task_progress(lambda_function_arn, lambda_region, step_payload, task_id, task_output);
        ELSIF batch_result.finished THEN
            task_output := jsonb_build_object(
                    'progress', jsonb_build_object(
                        'type', 'ImportOutput$ImportProgress',
                        'tmpTableLoaded', true
                    ),
                    'type', 'ImportOutput'
                );
            PERFORM store_committed_output(task_id, task_output);
            PERFORM report_task_progress(
                lambda_function_arn,
                lambda_region,
                step_payload,
                task_id,
                task_output
            );
        ELSE
            task_output := jsonb_build_object(
                    'progress', jsonb_build_object(
                        'type', 'ImportOutput$ImportProgress',
                        'tmpTableLoaded', false,
                        'startI', batch_result.selected_range_start,
                        'endI', batch_result.selected_range_end
                    ),
                    'expressImport', true,
                    --Summed up per task (see ImportQueryBuilder)
                    'written', jsonb_build_object(
                        'inserted', batch_result.inserted_count,
                        'updated', batch_result.updated_count,
                        'deleted', batch_result.deleted_count,
                        --Including the blank ones (NULL) before this batch, the range of a batch starts after the previous one
                        'rows', batch_result.selected_range_end - range_start + 1
                    ),
                    'rows', batch_result.pulled_count,
                    'bytes', batch_result.pulled_bytes,
                    'oversizedSingleton',
                        batch_result.pulled_count = 1
                        AND batch_result.pulled_bytes > (target_mb * 1024 * 1024)::BIGINT,
                    'targetVersion', current_version,
                    'type', 'ImportOutput'
                );
            PERFORM store_committed_output(task_id, task_output);
            PERFORM report_task_progress(
                lambda_function_arn,
                lambda_region,
                step_payload,
                task_id,
                task_output
            );
        END IF;
    EXCEPTION
        WHEN OTHERS THEN
            BEGIN
                $wrappedouter$ || failure_callback || $wrappedouter$
            END;
    END;
    $wrappedinner$ $wrappedouter$;
    EXECUTE sql_text;
END;
$BODY$;

/**
 * Function: perform_import_from_tmp_table_task
 *
 * Purpose:
 *   Reads records from a temporary source table (jsondata TEXT) beginning at range_start,
 *   selecting rows until a target MB window is reached,
 *   builds a
 *   FeatureCollection, writes it using write_features, and reports task progress.
 *
 * Notes:
 *   - Rows are not deleted by this function.
 *   - Expects an i column (serial/bigserial) in the source table.
 *   - Selection starts at range_start and stops before cumulative bytes exceed target_mb or after max_features rows
 *     (no count limit if max_features is NULL). The batch is always a contiguous range of i, so a task resumes at the
 *     reported endI + 1.
 *   - Expects source rows to contain one GeoJSON Feature per jsondata entry.
 *   - The progress is stored as the committed progress of the task (see store_committed_output()) in the same transaction
 *     as the batch and sent to the step Lambda after the COMMIT (see report_task_progress()).
 */
CREATE OR REPLACE FUNCTION perform_import_from_tmp_table_task(
        task_id INT,
        source_tbl REGCLASS,
        range_start BIGINT,
        target_mb NUMERIC,
        max_features INT,
        author TEXT,
        currentVersion BIGINT,
        isPartial BOOLEAN,
        onExists TEXT,
        onNotExists TEXT,
        onVersionConflict TEXT,
        onMergeConflict TEXT,
        step_payload JSON,
        lambda_function_arn TEXT,
        lambda_region TEXT,
        failure_callback TEXT
	)
    RETURNS void
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
DECLARE
	sql_text TEXT;
BEGIN
	sql_text = $wrappedouter$ DO
	$wrappedinner$
	DECLARE
        feature_collection TEXT;
        write_result JSONB;
        pulled_count INT := 0;
        pulled_bytes BIGINT := 0;
        selected_range_start BIGINT := NULL;
        selected_range_end BIGINT := NULL;
        first_available_i BIGINT := NULL;
        first_available_bytes BIGINT := NULL;
        first_available_id TEXT := NULL;
        import_statistics TEXT;
        task_output JSONB;

        task_id INT := $wrappedouter$||task_id||$wrappedouter$::INT;
        source_tbl REGCLASS := '$wrappedouter$||coalesce(source_tbl::TEXT, $v$null$v$)||$wrappedouter$'::REGCLASS;
        range_start BIGINT := $wrappedouter$||coalesce(range_start::TEXT, $v$NULL$v$)||$wrappedouter$::BIGINT;
        target_mb NUMERIC := $wrappedouter$||coalesce(target_mb::TEXT, $v$NULL$v$)||$wrappedouter$::NUMERIC;
        max_features INT := $wrappedouter$||coalesce(max_features::TEXT, $v$NULL$v$)||$wrappedouter$::INT;
        author TEXT := '$wrappedouter$||author||$wrappedouter$'::TEXT;
        currentVersion BIGINT := $wrappedouter$||coalesce(currentVersion::TEXT, $v$NULL$v$)||$wrappedouter$::BIGINT;
        isPartial BOOLEAN := $wrappedouter$||coalesce(isPartial::TEXT, $v$NULL$v$)||$wrappedouter$::BOOLEAN;
        onExists TEXT := '$wrappedouter$||coalesce(onExists, $v$null$v$)||$wrappedouter$'::TEXT;
        onNotExists TEXT := '$wrappedouter$||coalesce(onNotExists, $v$null$v$)||$wrappedouter$'::TEXT;
        onVersionConflict TEXT := '$wrappedouter$||coalesce(onVersionConflict, $v$null$v$)||$wrappedouter$'::TEXT;
        onMergeConflict TEXT := '$wrappedouter$||coalesce(onMergeConflict, $v$null$v$)||$wrappedouter$'::TEXT;
		step_payload JSON := '$wrappedouter$||coalesce(step_payload::TEXT, $v$null$v$)||$wrappedouter$'::JSON;
		lambda_function_arn TEXT := '$wrappedouter$||lambda_function_arn||$wrappedouter$'::TEXT;
		lambda_region TEXT := '$wrappedouter$||lambda_region||$wrappedouter$'::TEXT;
	BEGIN
        IF range_start IS NULL THEN
            RAISE EXCEPTION 'range_start must be provided.' USING ERRCODE = 'XYZ40';
        END IF;

        IF target_mb IS NULL OR target_mb <= 0 THEN
            RAISE EXCEPTION 'target_mb must be provided and > 0.' USING ERRCODE = 'XYZ40';
        END IF;
        IF max_features IS NOT NULL AND max_features <= 0 THEN
            RAISE EXCEPTION 'max_features must be > 0 if provided.' USING ERRCODE = 'XYZ40';
        END IF;

        onExists = CASE WHEN onExists = 'null' THEN NULL ELSE onExists END;
        onNotExists = CASE WHEN onNotExists = 'null' THEN NULL ELSE onNotExists END;
        onVersionConflict = CASE WHEN onVersionConflict = 'null' THEN NULL ELSE onVersionConflict END;
        onMergeConflict = CASE WHEN onMergeConflict = 'null' THEN NULL ELSE onMergeConflict END;

        PERFORM context();

        EXECUTE format($fmt$
            WITH params AS (
                SELECT %2$s::BIGINT AS start_i,
                       (%3$s::NUMERIC * 1024 * 1024)::BIGINT AS target_bytes
            ),
            ordered AS (
                --jsondata stays TEXT here, it is only parsed for the selected rows (octet_length() does not detoast it)
                SELECT i,
                       jsondata,
                       octet_length(jsondata) AS feature_bytes,
                       SUM(octet_length(jsondata)) OVER (ORDER BY i) AS running_bytes
                  FROM (
                    --At most max_features rows, scanned along the primary key, so that neither the batch nor the scan of the
                    --remaining rows grows with the number of features
                    SELECT i, jsondata
                      FROM %1$s
                     WHERE jsondata IS NOT NULL
                       AND i >= %2$s
                     ORDER BY i
                     LIMIT %4$s
                  ) limited_rows
            ),
            selected AS (
                SELECT o.*
                  FROM ordered o
                 CROSS JOIN params p
                 WHERE o.running_bytes <= p.target_bytes
            ),
            first_row AS (
                --The first remaining row, read on its own, so that only this row is parsed for the ID in the error message
                SELECT i, octet_length(jsondata) AS feature_bytes, (jsondata::jsonb->>'id') AS feature_id
                  FROM %1$s
                 WHERE jsondata IS NOT NULL
                   AND i >= %2$s
                 ORDER BY i
                 LIMIT 1
            )
            SELECT jsonb_build_object(
                       'type', 'FeatureCollection',
                       'features', COALESCE(jsonb_agg(s.jsondata::jsonb ORDER BY s.i), '[]'::jsonb)
                   )::text as feature_collection,
                   COALESCE(COUNT(s.i), 0)::INT as pulled_count,
                   COALESCE(SUM(s.feature_bytes), 0)::BIGINT as pulled_bytes,
                   MIN(s.i)::BIGINT as minI,
                   MAX(s.i)::BIGINT as maxI,
                   MIN(fr.i)::BIGINT as first_available_i,
                   MIN(fr.feature_bytes)::BIGINT as first_available_bytes,
                   MIN(fr.feature_id) as first_available_id
              FROM selected s
              FULL JOIN first_row fr ON true
        $fmt$, source_tbl, range_start, target_mb, coalesce(max_features::TEXT, 'ALL'))
        INTO feature_collection, pulled_count, pulled_bytes, selected_range_start, selected_range_end, first_available_i, first_available_bytes, first_available_id;

        -- No more rows in the source table at or after range_start -> tmp table fully processed
        IF first_available_i IS NULL THEN
            --Blank lines of the file are loaded as NULL rows, they are reported as processed, so that all rows of the task are counted
            EXECUTE format('SELECT count(*), max(i) FROM %s WHERE i >= %s', source_tbl, range_start)
                INTO pulled_count, selected_range_end;
            IF pulled_count > 0 THEN
                task_output := jsonb_build_object(
                        'progress', jsonb_build_object('type', 'ImportOutput$ImportProgress', 'tmpTableLoaded', false,
                            'startI', range_start, 'endI', selected_range_end),
                        'written', jsonb_build_object('inserted', 0, 'updated', 0, 'deleted', 0, 'rows', pulled_count),
                        'targetVersion', currentVersion,
                        'type', 'ImportOutput');
                PERFORM store_committed_output(task_id, task_output);
                PERFORM report_task_progress(lambda_function_arn, lambda_region, step_payload, task_id, task_output);
                RETURN;
            END IF;
            task_output := jsonb_build_object(
                    'progress', jsonb_build_object(
                        'type', 'ImportOutput$ImportProgress',
                        'tmpTableLoaded', true
                    ),
                    'type', 'ImportOutput'
                );
            PERFORM store_committed_output(task_id, task_output);
            PERFORM report_task_progress(
                 lambda_function_arn,
                 lambda_region,
                 step_payload,
                 task_id,
                 task_output
            );
            RETURN;
        END IF;

        -- There are unprocessed rows, but the very next feature alone already exceeds the target window -> fail
        IF pulled_count = 0 THEN
            RAISE EXCEPTION 'Feature with id=''%'' with ''%'' bytes exceeds the per-batch limit of ''%'' MB! (Batch i=''%'')',
                COALESCE(first_available_id, '<no-id>'), first_available_bytes, target_mb, first_available_i
            USING HINT = 'Remove features which are exceeding the limit from your datasets.',
                  ERRCODE = 'XYZ40';
        END IF;

        SELECT write_features(
                feature_collection,
                'FeatureCollection',
                author,
                false,
                currentVersion,
                onExists,
                onNotExists,
                onVersionConflict,
                onMergeConflict,
                isPartial
                )::jsonb
        INTO write_result;

        task_output := jsonb_build_object(
                'progress', jsonb_build_object(
                    'type', 'ImportOutput$ImportProgress',
                    'tmpTableLoaded', false,
                    'startI', selected_range_start,
                    'endI', selected_range_end
                ),
		        'targetVersion', currentVersion,
                'type', 'ImportOutput'
            --Summed up per task (see ImportQueryBuilder). Without counts, it is left out, so that the import does not count anything.
            --The rows include the blank ones (NULL) before this batch, the range of a batch starts after the previous one.
            ) || CASE WHEN write_result->'insertedCount' IS NOT NULL THEN jsonb_build_object('written', jsonb_build_object(
                    'inserted', (write_result->>'insertedCount')::BIGINT,
                    'updated', (write_result->>'updatedCount')::BIGINT,
                    'deleted', (write_result->>'deletedCount')::BIGINT,
                    'rows', selected_range_end - range_start + 1
                )) ELSE '{}'::JSONB END;
        PERFORM store_committed_output(task_id, task_output);
		PERFORM report_task_progress(
			 lambda_function_arn,
			 lambda_region,
			 step_payload,
			 task_id,
		     task_output
		);

		EXCEPTION
		 	WHEN OTHERS THEN
		 		BEGIN
		 			$wrappedouter$ || failure_callback || $wrappedouter$
		 		END;
	END;
	$wrappedinner$ $wrappedouter$;
	EXECUTE sql_text;
END;
$BODY$;

/**
 * Function: perform_example_task
 *
 * Purpose:
 *   Example task function demonstrating how to execute a custom operation,
 *   report progress to an AWS Lambda function, and handle errors via a callback.
 *
 * Arguments:
 *   - task_id (INT): Identifier for the task.
 *   - some_var (TEXT): Example variable for custom logic.
 *   - step_payload (JSON): Step context payload.
 *   - lambda_function_arn (TEXT): ARN of the Lambda function for progress reporting.
 *   - lambda_region (TEXT): AWS region of the Lambda function.
 *   - failure_callback (TEXT): Callback to execute on failure.
 *
 * Behavior:
 *   - Executes a custom operation (replace `some_operation()` as needed).
 *   - Reports task progress and output to Lambda via `report_task_progress`.
 *   - On error, executes the failure callback.
 *
 * Returns:
 *   - VOID
 */
CREATE OR REPLACE FUNCTION perform_example_task(
        task_id INT,
        some_var TEXT,
        step_payload JSON,
        lambda_function_arn TEXT,
        lambda_region TEXT,
        failure_callback TEXT
	)
    RETURNS void
    LANGUAGE 'plpgsql'
    VOLATILE
AS $BODY$
DECLARE
	sql_text TEXT;
BEGIN
	sql_text = $wrappedouter$ DO
	$wrappedinner$
	DECLARE
		task_result RECORD;
        task_id INT := $wrappedouter$||task_id||$wrappedouter$::INT;
        some_var TEXT := '$wrappedouter$||some_var||$wrappedouter$'::TEXT;
		step_payload JSON := '$wrappedouter$||(step_payload::TEXT)||$wrappedouter$'::JSON;
		lambda_function_arn TEXT := '$wrappedouter$||lambda_function_arn||$wrappedouter$'::TEXT;
		lambda_region TEXT := '$wrappedouter$||lambda_region||$wrappedouter$'::TEXT;
	BEGIN
	    -- Replace the following with actual task logic
	    -- If needed function should implement retry logic similar to tasked import function
    	PERFORM some_operation() INTO result;

		PERFORM report_task_progress(
			 lambda_function_arn,
			 lambda_region,
			 step_payload,
			 task_id,
		     -- Build jsonb object for task output. Adjust as needed.
		     jsonb_build_object(
                'field1', task_result.field1,
		        -- Use the type of the task output of your step implementation
			    'type', 'DefinedTaskOutput'
            )
		);

		EXCEPTION
		 	WHEN OTHERS THEN
		 		-- Task has failed -> execute failure callback
		 		BEGIN
		 			$wrappedouter$ || failure_callback || $wrappedouter$
		 		END;
	END;
	$wrappedinner$ $wrappedouter$;
	EXECUTE sql_text;
END;
$BODY$;
