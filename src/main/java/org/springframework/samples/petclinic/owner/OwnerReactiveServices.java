package org.springframework.samples.petclinic.owner;

import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;

import org.springframework.samples.petclinic.owner.db.OwnerEntity;
import org.springframework.samples.petclinic.owner.db.OwnerReactiveDao;
import org.springframework.samples.petclinic.pet.Pet;
import org.springframework.samples.petclinic.pet.db.PetReactiveDao;
import org.springframework.samples.petclinic.utils.MappingUtils;
import org.springframework.samples.petclinic.visit.db.VisitReactiveDao;
import org.springframework.stereotype.Component;
import org.springframework.validation.annotation.Validated;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Implementation of services for Owner. This class leverages
 * on multiple Dao (owner, pet, visit) to compose data needed at UI level.
 */
@Component
@Validated
public class OwnerReactiveServices {

    /** Max pets per batch when streaming export to control backpressure on visit queries. */
    private static final int EXPORT_PET_BATCH_SIZE = 10;

    /** Implementation of Crud operations for owners. */
    private OwnerReactiveDao ownerDao;
    
    /** Implementation of Crud operations for pets. */
    private PetReactiveDao petDao;
    
    /** Implementation of Crud operations for visits. */
    private VisitReactiveDao visitDao;
    
    /**
     * Injection the different Dao through a constructor
     */
    public OwnerReactiveServices(OwnerReactiveDao oDao, PetReactiveDao pDao, VisitReactiveDao vDao) {
        this.ownerDao = oDao;
        this.petDao   = pDao;
        this.visitDao = vDao;
    }

    /**
     * Original user interface of PetClinic (not angular UI) expect to be able to 
     * retrieve owners based on they last_name. 
     * 
     * As Last_name is not the partition key
     * we used a secondary index for the implementation.
     * 
     * @param searchString
     *      last name search expression
     * 
     * @return
     *      a Flux (reactor) with the stream of Owners.
     */
    public Flux<Owner> findOwnersByName(@NotBlank String searchString) {
        return Flux.from(ownerDao.searchByOwnerName(searchString)) // look for entities
                   .map(MappingUtils::mapEntityAsOwner);           // and map for exposition layer
    }
    
    /**
     * Retrieve all owners from the database.
     * 
     * @return
     *      a Flux (reactor) with the stream of Owners.
     */
    public Flux<Owner> findAllOwners() {
        return Flux.from(ownerDao.findAll())
                   .map(MappingUtils::mapEntityAsOwner)
                   .flatMap(petDao::populatePetsForOwner);  
    }

    /**
     * Find an owner from its unique identifier and populate
     * returned bean with Pets and visits.
     * 
     * @param ownerId
     *      unique owner identifier
     * @return
     *      Mono (reactor) containing the Owner or empty
     */
    public Mono<Owner> findOwnerById(@NotBlank String ownerId) {
        return Mono.from(ownerDao.findById(UUID.fromString(ownerId)))
                   .map(MappingUtils::mapEntityAsOwner)
                   .flatMap(this::populateOwner);
    }

    /**
     * Insert a new Owner in the database.
     * 
     * @return
     *      Mono (reactor) containing the initial input 
     */
    public Mono<Owner> createOwner(@NotNull Owner owner) {
        return Mono.from(ownerDao.upsert(MappingUtils.mapOwnerAsEntity(owner)))
                   .map(rr -> owner);
    }
    
    /**
     * Update the owner general informations. 
     * The underlying Pets and Visit are NOT updated.
     *
     * @param owner
     *      current owner
     * @return
     *      the owner updated and populated with visits and pets.
     */
    public Mono<Owner> updateOwner(@NotNull Owner owner) {
        return Mono.from(ownerDao.upsert(MappingUtils.mapOwnerAsEntity(owner)))
                   .map(rr -> owner)
                   .flatMap(petDao::populatePetsForOwner);
    }

    /**
     * Delete an owner based on his unique identifier. Pets and visits are NOT deleted in cascade. 
     *
     * @param ownerId
     *      unique owner identifier
     * @return
     *      a Mono (Reactor) with {@link Owner} containing only the identifier.
     */
    public Mono<Boolean> deleteOwner(@NotBlank String ownerId) {
        return Mono.from(ownerDao.delete(new OwnerEntity(UUID.fromString(ownerId))))
                   .map(rr -> rr.wasApplied());
    }

    /**
     * Populate the owner objects with Pets and then Visits user other tables.
     */
    private Mono<Owner> populateOwner(@NotNull Owner wbo) {
        return Flux.from(petDao.findByOwnerId(wbo.getId()))
                .map(MappingUtils::mapEntityAsPet)
                .flatMap(visitDao::populateVisitsForPet)
                .collect((Supplier<Set<Pet>>) HashSet::new, Set::add)
                .doOnNext(wbo::setPets)
                .map(set -> wbo);
    }

    /**
     * Stream complete owner information including all pets and their visits.
     * Uses batched visit queries with backpressure to avoid loading all visits at once.
     * <p>
     * The returned Flux emits progressive snapshots of the Owner: each emission adds
     * another batch of pets (with visits populated) to the Owner's pet set.
     * The final emission contains the fully populated Owner.
     * If the owner has no pets, a single emission with an empty pet set is produced.
     *
     * @param ownerId unique owner identifier
     * @return a Flux streaming the Owner with progressively populated pets/visits,
     *         or empty if the owner does not exist
     */
    public Flux<Owner> exportOwnerById(@NotBlank String ownerId) {
        return Mono.from(ownerDao.findById(UUID.fromString(ownerId)))
                .map(MappingUtils::mapEntityAsOwner)
                .flatMapMany(this::populateOwnerStream);
    }

    /**
     * Lightweight check for owner existence without loading pets or visits.
     *
     * @param ownerId unique owner identifier
     * @return true if the owner exists, false otherwise
     */
    public Mono<Boolean> ownerExists(@NotBlank String ownerId) {
        return Mono.from(ownerDao.findById(UUID.fromString(ownerId)))
                .hasElement();
    }

    /**
     * Populate owner with pets and visits using batched queries for backpressure control.
     * Pets are loaded in a single query (partitioned by owner_id), then buffered into
     * batches of {@link #EXPORT_PET_BATCH_SIZE}. Each batch's visits are queried
     * concurrently via flatMap (bounded concurrency), then the owner is emitted with
     * the accumulated pet set.
     * <p>
     * If the owner has no pets, a single emission with an empty pet set is produced
     * so that the caller can distinguish "owner with no pets" from "owner not found".
     */
    private Flux<Owner> populateOwnerStream(@NotNull Owner wbo) {
        return Flux.from(petDao.findByOwnerId(wbo.getId()))
                .map(MappingUtils::mapEntityAsPet)
                .collectList()
                .flatMapMany(petList -> Flux.fromIterable(petList)
                        .buffer(EXPORT_PET_BATCH_SIZE)
                        .concatMap(batch -> Flux.fromIterable(batch)
                                .flatMap(pet -> visitDao.populateVisitsForPet(pet)
                                        .doOnNext(p -> wbo.getPets().add(p)),
                                        EXPORT_PET_BATCH_SIZE)
                                .then(Mono.just(wbo)))
                        .defaultIfEmpty(wbo)
                );
    }

}
