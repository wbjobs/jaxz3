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
 * Domain object representing a visit, denormalized to be queried by date.
 *
 * This is a second copy of a visit (see {@link VisitEntity}) stored in table
 * 'petclinic_visit_by_date'. It uses 'visit_date' as the partition key so that
 * all the visits of a single day are colocated and can be retrieved with a
 * single-partition query. As a partition key only supports equality, a date
 * RANGE search is performed by querying each day's partition and merging the
 * results reactively (see VisitReactiveServices#findVisitsByDate).
 */
@Data
@NoArgsConstructor
@Entity
@CqlName(VisitByDateEntity.VISIT_BY_DATE_TABLE)
public class VisitByDateEntity implements Serializable {

    /** Serial. */
    private static final long serialVersionUID = -3322832231138198149L;

    /** Group constants. */
    public static final String VISIT_BY_DATE_TABLE   = "petclinic_visit_by_date";
    public static final String VISIT_ATT_VISIT_DATE  = "visit_date";
    public static final String VISIT_ATT_VISIT_ID    = "visit_id";
    public static final String VISIT_ATT_PET_ID      = "pet_id";
    public static final String VISIT_ATT_DESCRIPTION = "description";

    /**
     * Partition key: all visits of the same day share a partition.
     *
     * A CQL Date is mapped as java LocalDate.
     * @see https://docs.datastax.com/en/developer/java-driver/4.8/manual/core/#cql-to-java-type-mapping
     */
    @PartitionKey
    @CqlName(VISIT_ATT_VISIT_DATE)
    private LocalDate visitDate;

    /** Clustering column to keep each visit unique inside a day partition. */
    @ClusteringColumn
    @CqlName(VISIT_ATT_VISIT_ID)
    private UUID visitId;

    @CqlName(VISIT_ATT_PET_ID)
    private UUID petId;

    @CqlName(VISIT_ATT_DESCRIPTION)
    private String description;

    /**
     * Constructor with the full primary key (visit date and visit id).
     */
    public VisitByDateEntity(LocalDate visitDate, UUID visitId) {
        this.visitDate = visitDate;
        this.visitId = visitId;
    }

}
