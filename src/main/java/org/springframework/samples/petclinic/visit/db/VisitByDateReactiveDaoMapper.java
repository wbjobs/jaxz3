package org.springframework.samples.petclinic.visit.db;

import static com.datastax.oss.driver.api.querybuilder.SchemaBuilder.createTable;
import static org.springframework.samples.petclinic.visit.db.VisitByDateEntity.VISIT_ATT_DESCRIPTION;
import static org.springframework.samples.petclinic.visit.db.VisitByDateEntity.VISIT_ATT_PET_ID;
import static org.springframework.samples.petclinic.visit.db.VisitByDateEntity.VISIT_ATT_VISIT_DATE;
import static org.springframework.samples.petclinic.visit.db.VisitByDateEntity.VISIT_ATT_VISIT_ID;
import static org.springframework.samples.petclinic.visit.db.VisitByDateEntity.VISIT_BY_DATE_TABLE;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.mapper.annotations.DaoFactory;
import com.datastax.oss.driver.api.mapper.annotations.DaoKeyspace;
import com.datastax.oss.driver.api.mapper.annotations.Mapper;

/**
 * DataStax Java driver mapper for the 'visit by date' access pattern. The mapper
 * generates the boilerplate to execute queries and convert results into
 * application-level objects.
 *
 * Documentation of the mapper:
 * - {@link https://docs.datastax.com/en/developer/java-driver/4.9/manual/mapper/}
 */
@Mapper
public interface VisitByDateReactiveDaoMapper {

    @DaoFactory
    VisitByDateReactiveDao visitByDateDao(@DaoKeyspace CqlIdentifier keyspace);

    /**
     * Creating the table used to query visits by date.
     */
    default void createSchema(CqlSession cqlSession) {

        /**
         * CREATE TABLE IF NOT EXISTS petclinic_visit_by_date (
         *  visit_date  date,
         *  visit_id    uuid,
         *  pet_id      uuid,
         *  description text,
         *  PRIMARY KEY ((visit_date), visit_id));
         **/
        cqlSession.execute(
                createTable(VISIT_BY_DATE_TABLE).ifNotExists()
                .withPartitionKey(VISIT_ATT_VISIT_DATE, DataTypes.DATE)
                .withClusteringColumn(VISIT_ATT_VISIT_ID, DataTypes.UUID)
                .withColumn(VISIT_ATT_PET_ID, DataTypes.UUID)
                .withColumn(VISIT_ATT_DESCRIPTION, DataTypes.TEXT)
                .build());
    }
}
