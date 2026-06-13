package org.springframework.samples.petclinic.visit.db;

import static org.springframework.samples.petclinic.visit.db.VisitByDateEntity.VISIT_ATT_VISIT_DATE;

import java.time.LocalDate;

import com.datastax.dse.driver.api.core.cql.reactive.ReactiveResultSet;
import com.datastax.dse.driver.api.mapper.reactive.MappedReactiveResultSet;
import com.datastax.oss.driver.api.mapper.annotations.Dao;
import com.datastax.oss.driver.api.mapper.annotations.Delete;
import com.datastax.oss.driver.api.mapper.annotations.Select;
import com.datastax.oss.driver.api.mapper.annotations.Update;

/**
 * Definition of operations relative to table 'petclinic_visit_by_date'.
 *
 * The DataStax Cassandra driver will generate the implementation at compile time.
 *
 * As 'visit_date' is the partition key, queries can only target a single day
 * with an equality predicate. A date-range search is therefore implemented as
 * one single-partition query per day, merged reactively at the service layer.
 */
@Dao
public interface VisitByDateReactiveDao {

    /**
     * Find all the visits that occurred on a given day (single partition).
     */
    @Select(customWhereClause = VISIT_ATT_VISIT_DATE + "= :visitDate")
    MappedReactiveResultSet<VisitByDateEntity> findByVisitDate(LocalDate visitDate);

    /**
     * Update are upsert in Cassandra with no read-before-write.
     */
    @Update
    ReactiveResultSet upsert(VisitByDateEntity visit);

    /**
     * Delete a visit. The full primary key (visit_date and visit_id) is required.
     */
    @Delete
    ReactiveResultSet delete(VisitByDateEntity visit);

}
