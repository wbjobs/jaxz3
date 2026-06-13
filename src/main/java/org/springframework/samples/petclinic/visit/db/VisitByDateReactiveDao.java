package org.springframework.samples.petclinic.visit.db;

import java.time.LocalDate;

import com.datastax.dse.driver.api.mapper.reactive.MappedReactiveResultSet;
import com.datastax.oss.driver.api.mapper.annotations.Dao;
import com.datastax.oss.driver.api.mapper.annotations.Select;

/**
 * DAO for read-only queries against table 'petclinic_visit_by_date'.
 *
 * This DAO supports date-range lookups using visit_date as the partition key.
 * Write operations (upsert/delete) remain on the existing {@link VisitReactiveDao}.
 */
@Dao
public interface VisitByDateReactiveDao {

    /**
     * Find all visits within a date range (inclusive on both bounds).
     *
     * allowFiltering is required because the query spans multiple partition keys.
     */
    @Select(customWhereClause = "visit_date >= :start AND visit_date <= :end", allowFiltering = true)
    MappedReactiveResultSet<VisitByDateEntity> findVisitsByDateRange(LocalDate start, LocalDate end);
}
