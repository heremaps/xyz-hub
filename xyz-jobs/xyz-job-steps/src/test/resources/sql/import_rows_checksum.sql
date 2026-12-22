/*
 * Checksum over the rows of a space head, for the comparison of the rows of the row flow with the rows of today's import trigger.
 * The rows are grouped into 256 buckets by left(md5(id), 2), so that no aggregated text exceeds PostgreSQL's 1 GB limit, and are
 * ordered by id COLLATE "C", so that a head with the database collation and a head with COLLATE "C" give the same result.
 * With strip_clock_timestamps, createdAt and updatedAt of the xyz namespace are left out of jsondata.
 * Test-scoped: installed by the tests that use it, the script installer does not know this file.
 */
CREATE OR REPLACE FUNCTION import_rows_checksum(rel REGCLASS, strip_clock_timestamps BOOLEAN DEFAULT false)
  RETURNS TABLE(row_count BIGINT, checksum TEXT)
  LANGUAGE plpgsql STABLE
AS $BODY$
BEGIN
  RETURN QUERY EXECUTE format($q$
    SELECT sum(n)::BIGINT, md5(string_agg(c, '|' ORDER BY b))
    FROM (
      SELECT b, count(*) AS n, md5(string_agg(m, '|' ORDER BY id COLLATE "C")) AS c
      FROM (
        SELECT left(md5(id), 2) AS b, id,
          md5(concat_ws(E'\t', id, version, next_version, operation, coalesce(author, ''),
            coalesce((CASE WHEN $1
                THEN jsondata #- '{properties,@ns:com:here:xyz,createdAt}' #- '{properties,@ns:com:here:xyz,updatedAt}'
                ELSE jsondata END)::TEXT, ''),
            coalesce(encode(ST_AsEWKB(geo), 'hex'), ''))) AS m
        FROM %1$s OFFSET 0) r
      GROUP BY b) g
    $q$, rel) USING strip_clock_timestamps;
END;
$BODY$;
