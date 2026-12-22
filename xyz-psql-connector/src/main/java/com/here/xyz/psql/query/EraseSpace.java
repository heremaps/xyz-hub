package com.here.xyz.psql.query;

import java.sql.ResultSet;
import java.sql.SQLException;

import com.here.xyz.connectors.ErrorResponseException;
import com.here.xyz.events.ModifyFeaturesEvent;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.psql.query.helpers.versioning.GetNextVersion;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.SCHEMA;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.TABLE;
import static com.here.xyz.responses.XyzError.EXCEPTION;
import static com.here.xyz.responses.XyzError.NOT_IMPLEMENTED;

public class EraseSpace extends XyzQueryRunner<ModifyFeaturesEvent, FeatureCollection> {

    ModifyFeaturesEvent mfe;

    public EraseSpace(ModifyFeaturesEvent event) throws SQLException, ErrorResponseException {
        super(event);
    }

    @Override
    protected SQLQuery buildQuery(ModifyFeaturesEvent input) throws SQLException, ErrorResponseException {
     return buildTruncateSpaceQuery(input, getSchema(), getDefaultTable(input));
    }

  @Override
  protected FeatureCollection run(DataSourceProvider dataSourceProvider) throws ErrorResponseException {
    try {

      FeatureCollection fc = super.run(dataSourceProvider);

      if( fc != null ) // s. handle(...)  -- with current used sql statements, fc will be always null
       return fc; // just in case

      return new FeatureCollection();

    }
    catch (SQLException e) {
     throw new ErrorResponseException(EXCEPTION, e.getMessage(), e);
    }
  }


    @Override
    public FeatureCollection handle(ResultSet rs) throws SQLException {

      //handle function is not called when used with belows sql statements (non select)
      //TODO: throw new ErrorResponseException(NOT_IMPLEMENTED, "Unexpected call of method 'handle'");

      throw new UnsupportedOperationException("Unexpected call of method 'handle'");
    }

    private static SQLQuery buildTruncateSpaceQueryKeepVersionSeq(ModifyFeaturesEvent event, String schema, String table) {
        String dropOtherPartitions = buildDropOtherHistoryPartitionsQuery(schema, table, true);

//MMSUP-1092  tmp workaroung reduce timeouts on db9 - skip reading pg_class, drop old partitions on db9
//TODO: reinclude dropOtherPartitions, when timeouts on pg_class (db9) is fixed

         dropOtherPartitions = "";

//MMSUP-1092


        SQLQuery q = new SQLQuery("${{truncateTable}}; ${{resetISequence}}; ${{dropOtherPartitions}}; ${{analyseTruncatedTable}}")
            .withQueryFragment("truncateTable", "TRUNCATE TABLE ${schema}.${table}")
            .withQueryFragment("resetISequence", "ALTER SEQUENCE ${schema}.${iSequence} RESTART WITH 1")
            .withQueryFragment("dropOtherPartitions", dropOtherPartitions )
            .withQueryFragment("analyseTruncatedTable", "ANALYSE ${schema}.${table}" );

        return q
            .withVariable(SCHEMA, schema)
            .withVariable(TABLE, table)
            .withVariable("iSequence", table + ModifySpace.I_SEQUENCE_SUFFIX)
            ;
    }

    private static SQLQuery buildTruncateSpaceQueryResetVersionSeq(ModifyFeaturesEvent event, String schema, String table) {
        String dropOtherPartitions = buildDropOtherHistoryPartitionsQuery(schema, table, false);

        SQLQuery q = new SQLQuery("${{truncateTable}}; ${{resetVersionSequence}}; ${{resetISequence}}; DO $b1$ BEGIN ${{recreateTableP0}}; END $b1$; ${{dropOtherPartitions}}; ${{analyseTruncatedTable}}")
            .withQueryFragment("truncateTable", "TRUNCATE TABLE ${schema}.${table} RESTART IDENTITY")
            .withQueryFragment("resetVersionSequence", "ALTER SEQUENCE ${schema}.${versionSequence} RESTART WITH 1")
            .withQueryFragment("resetISequence", "ALTER SEQUENCE ${schema}.${iSequence} RESTART WITH 1")
            .withQueryFragment("recreateTableP0", XyzSpaceTableHelper.buildCreateHistoryPartitionQuery(schema, table, 0L,false))
            .withQueryFragment("dropOtherPartitions", dropOtherPartitions )
            .withQueryFragment("analyseTruncatedTable", "ANALYSE ${schema}.${table}" );

        return q
            .withVariable(SCHEMA, schema)
            .withVariable(TABLE, table)
            .withVariable("versionSequence", table + GetNextVersion.VERSION_SEQUENCE_SUFFIX)
            .withVariable("iSequence", table + ModifySpace.I_SEQUENCE_SUFFIX)
            ;
    }

    /**
     * Builds a block which drops all history partitions of the table but one. The history partitions are taken from the
     * partition tree, so neither the head nor a partition of a partitioned head is ever dropped.
     * @param keepNewest Whether to keep the newest history partition, otherwise the first one (the one starting at version 0)
     */
    public static String buildDropOtherHistoryPartitionsQuery(String schema, String table, boolean keepNewest) {
        return """
            DO $b2$
            DECLARE
                partition_list text;
            BEGIN
                WITH history AS ( SELECT * FROM xyz_history_partitions( to_regclass( format('%%I.%%I', '%1$s', '%2$s') ) ) )
                SELECT string_agg( partition::text, ',' ) INTO partition_list FROM history
                WHERE %3$s;

                IF partition_list IS NOT NULL THEN
                    EXECUTE 'DROP TABLE IF EXISTS ' || partition_list;
                END IF;
            END $b2$
            """.formatted(schema.replace("'", "''"), table.replace("'", "''"),
            keepNewest ? "range_min < ( SELECT max(range_min) FROM history )" : "range_min != 0");
    }

    private static SQLQuery buildTruncateSpaceQuery(ModifyFeaturesEvent event, String schema, String table) {

      //return new SQLQuery("select count(1) from tmp.atest;");

      boolean resetVersionSequence = false;  // always keep current version, but might be subject of change.

      return resetVersionSequence ? buildTruncateSpaceQueryResetVersionSeq( event, schema, table )
                                  : buildTruncateSpaceQueryKeepVersionSeq( event, schema, table );

    }



}
