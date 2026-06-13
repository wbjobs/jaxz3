package org.springframework.samples.petclinic.visit.db;

import java.io.Serializable;
import java.time.LocalDate;
import java.util.UUID;

import com.datastax.oss.driver.api.mapper.annotations.ClusteringColumn;
import com.datastax.oss.driver.api.mapper.annotations.CqlName;
import com.datastax.oss.driver.api.mapper.annotations.Entity;
import com.datastax.oss.driver.api.mapper.annotations.PartitionKey;

import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Entity for table 'petclinic_visit_by_date'.
 *
 * Same columns as {@link VisitEntity} but with a different primary key:
 * visit_date is the partition key to enable date-range queries.
 */
@Data
@NoArgsConstructor
@Entity
@CqlName(VisitByDateEntity.VISIT_BY_DATE_TABLE)
public class VisitByDateEntity implements Serializable {

    private static final long serialVersionUID = -5839216084975321890L;

    /** Table and column constants. */
    public static final String VISIT_BY_DATE_TABLE           = "petclinic_visit_by_date";
    public static final String VISIT_BY_DATE_ATT_PET_ID      = "pet_id";
    public static final String VISIT_BY_DATE_ATT_VISIT_ID    = "visit_id";
    public static final String VISIT_BY_DATE_ATT_VISIT_DATE  = "visit_date";
    public static final String VISIT_BY_DATE_ATT_DESCRIPTION = "description";

    @PartitionKey
    @CqlName(VISIT_BY_DATE_ATT_VISIT_DATE)
    private LocalDate visitDate;

    @ClusteringColumn
    @CqlName(VISIT_BY_DATE_ATT_VISIT_ID)
    private UUID visitId;

    @CqlName(VISIT_BY_DATE_ATT_PET_ID)
    private UUID petId;

    @CqlName(VISIT_BY_DATE_ATT_DESCRIPTION)
    private String description;

    public VisitByDateEntity(LocalDate visitDate, UUID visitId) {
        this.visitDate = visitDate;
        this.visitId = visitId;
    }
}
