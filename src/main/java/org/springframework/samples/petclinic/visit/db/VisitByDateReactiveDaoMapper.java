package org.springframework.samples.petclinic.visit.db;

import static com.datastax.oss.driver.api.querybuilder.SchemaBuilder.createTable;
import static org.springframework.samples.petclinic.visit.db.VisitByDateEntity.VISIT_BY_DATE_ATT_DESCRIPTION;
import static org.springframework.samples.petclinic.visit.db.VisitByDateEntity.VISIT_BY_DATE_ATT_PET_ID;
import static org.springframework.samples.petclinic.visit.db.VisitByDateEntity.VISIT_BY_DATE_ATT_VISIT_DATE;
import static org.springframework.samples.petclinic.visit.db.VisitByDateEntity.VISIT_BY_DATE_ATT_VISIT_ID;
import static org.springframework.samples.petclinic.visit.db.VisitByDateEntity.VISIT_BY_DATE_TABLE;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.mapper.annotations.DaoFactory;
import com.datastax.oss.driver.api.mapper.annotations.DaoKeyspace;
import com.datastax.oss.driver.api.mapper.annotations.Mapper;

/**
 * DataStax Java driver mapper for VisitByDate.
 * Creates the 'petclinic_visit_by_date' table and provides the DAO factory.
 */
@Mapper
public interface VisitByDateReactiveDaoMapper {

    @DaoFactory
    VisitByDateReactiveDao visitByDateDao(@DaoKeyspace CqlIdentifier keyspace);

    /**
     * Create the petclinic_visit_by_date table if it does not exist.
     *
     * CREATE TABLE IF NOT EXISTS petclinic_visit_by_date (
     *   visit_date  date,
     *   visit_id    uuid,
     *   pet_id      uuid,
     *   description text,
     *   PRIMARY KEY ((visit_date), visit_id));
     */
    default void createSchema(CqlSession cqlSession) {
        cqlSession.execute(
                createTable(VISIT_BY_DATE_TABLE).ifNotExists()
                .withPartitionKey(VISIT_BY_DATE_ATT_VISIT_DATE, DataTypes.DATE)
                .withClusteringColumn(VISIT_BY_DATE_ATT_VISIT_ID, DataTypes.UUID)
                .withColumn(VISIT_BY_DATE_ATT_PET_ID, DataTypes.UUID)
                .withColumn(VISIT_BY_DATE_ATT_DESCRIPTION, DataTypes.TEXT)
                .build());
    }
}
