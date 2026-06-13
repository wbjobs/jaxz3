package org.springframework.samples.petclinic.visit;

import java.time.LocalDate;
import java.util.UUID;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;

import org.springframework.samples.petclinic.pet.db.PetReactiveDao;
import org.springframework.samples.petclinic.utils.MappingUtils;
import org.springframework.samples.petclinic.visit.db.VisitByDateEntity;
import org.springframework.samples.petclinic.visit.db.VisitByDateReactiveDao;
import org.springframework.samples.petclinic.visit.db.VisitEntity;
import org.springframework.samples.petclinic.visit.db.VisitReactiveDao;
import org.springframework.stereotype.Component;
import org.springframework.validation.annotation.Validated;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Implementation of services for Visit
 * 
 * This class leverages on multiple Dao (visit, pet, reference lists) 
 * to compose data needed at UI level.
 */
@Component
@Validated
public class VisitReactiveServices {
    
    /** Implementation of Crud operations for pets. */
    private PetReactiveDao petDao;
    
    /** Implementation of Crud operations for visits. */
    private VisitReactiveDao visitDao;

    /** Implementation of Crud operations for visits indexed by date. */
    private VisitByDateReactiveDao visitByDateDao;

    /**
     * Visit services.
     */
    public VisitReactiveServices(PetReactiveDao petDao, VisitReactiveDao visitDao,
            VisitByDateReactiveDao visitByDateDao) {
        this.petDao = petDao;
        this.visitDao = visitDao;
        this.visitByDateDao = visitByDateDao;
    }
    
    /**
     * Retrieve all visits from the database.
     * 
     * @return
     *      a Flux (reactor) with the stream of Owners.
     */
    public Flux<Visit> findAllVisits() {
        return Flux.from(visitDao.findAll())
                   .map(MappingUtils::mapEntityAsVisit)
                   .flatMap(petDao::populatePetForVisit);
    }
    
    /**
     * Retrieve a visit from its identifier in DB.
     * 
     * @return
     *      a Mono of Visit or empty
     */
    public Mono<Visit> findVisitById(@NotBlank String visitId) {
        return Mono.from(visitDao.findVisitById((UUID.fromString(visitId))))
                   .map(MappingUtils::mapEntityAsVisit)
                   .flatMap(petDao::populatePetForVisit);
    }

    /**
     * Retrieve all visits occurring within a date range (inclusive) from DB.
     *
     * As 'visit_date' is the partition key of petclinic_visit_by_date, each day
     * is a single partition: we query one partition per day in the range and
     * merge the results, then populate the related pet (N+1 reactive pattern,
     * see {@link PetReactiveDao#populatePetForVisit}).
     *
     * @param start
     *      start date (inclusive), expected format yyyy/MM/dd
     * @param end
     *      end date (inclusive), expected format yyyy/MM/dd
     * @return
     *      a Flux (reactor) with the stream of matching Visits
     */
    public Flux<Visit> findVisitsByDate(@NotBlank String start, @NotBlank String end) {
        LocalDate startDate = MappingUtils.string2LocalDate(start);
        LocalDate endDate   = MappingUtils.string2LocalDate(end);
        return Flux.fromStream(() -> startDate.datesUntil(endDate.plusDays(1)))
                   .flatMap(day -> Flux.from(visitByDateDao.findByVisitDate(day)))
                   .map(MappingUtils::mapEntityAsVisit)
                   .flatMap(petDao::populatePetForVisit);
    }
    
    /**
     * Create a visit in table petclinic_visit_by_pet
     * 
     * @param v
     *      curren Visit Bean
     * @return
     *      empty mono
     */
    public Mono<Visit> createVisit(@NotNull Visit v) {
        VisitEntity ve = MappingUtils.mapVisitAsEntity(v);
        VisitByDateEntity vbde = MappingUtils.mapVisitAsVisitByDateEntity(v);
        return Mono.from(visitDao.upsert(ve))
                   .then(Mono.from(visitByDateDao.upsert(vbde)))
                   .thenReturn(ve)
                   .map(MappingUtils::mapEntityAsVisit);
    }
    
    /**
     * Delete a visit from its id if it exits.
     *
     * @param visitId
     *      unique visit identifier
     * @return
     *      emmpty mono
     */
    public Mono<Void> deleteVisitById(UUID visitId) {
        return Mono.from(visitDao.findVisitById(visitId))
                   .flatMap(entity -> {
                       VisitByDateEntity vbde = MappingUtils.mapVisitAsVisitByDateEntity(
                               MappingUtils.mapEntityAsVisit(entity));
                       return Mono.from(visitDao.delete(entity))
                                  .then(Mono.from(visitByDateDao.delete(vbde)));
                   })
                   .then();
    }
}
