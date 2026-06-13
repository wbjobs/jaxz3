package org.springframework.samples.petclinic.pet;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.time.LocalDate;
import java.util.UUID;

import com.datastax.dse.driver.api.mapper.reactive.MappedReactiveResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.samples.petclinic.MockReactiveResultSet;
import org.springframework.samples.petclinic.pet.db.PetEntity;
import org.springframework.samples.petclinic.pet.db.PetReactiveDao;
import org.springframework.samples.petclinic.reflist.ReferenceListReactiveDao;
import org.springframework.samples.petclinic.visit.db.VisitEntity;
import org.springframework.samples.petclinic.visit.db.VisitReactiveDao;

import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

/**
 * Unit tests for {@link PetReactiveServices}.
 *
 * Covers cascade deletion of visits when a pet is deleted,
 * ensuring no orphan visit rows remain in Cassandra.
 */
@ExtendWith(MockitoExtension.class)
class PetReactiveServicesTest {

    @Mock private PetReactiveDao petDao;
    @Mock private VisitReactiveDao visitDao;
    @Mock private ReferenceListReactiveDao refDao;

    @Mock private MappedReactiveResultSet<PetEntity> petResultSet;
    @Mock private MappedReactiveResultSet<VisitEntity> visitResultSet;

    private PetReactiveServices petServices;

    private static final UUID OWNER_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
    private static final UUID PET_ID   = UUID.fromString("22222222-2222-2222-2222-222222222222");
    private static final UUID VISIT_1  = UUID.fromString("33333333-3333-3333-3333-333333333333");
    private static final UUID VISIT_2  = UUID.fromString("44444444-4444-4444-4444-444444444444");

    private PetEntity petEntity;
    private VisitEntity visitEntity1;
    private VisitEntity visitEntity2;

    @BeforeEach
    void setUp() {
        petServices = new PetReactiveServices(petDao, visitDao, refDao);
        petEntity = new PetEntity();
        petEntity.setOwnerId(OWNER_ID);
        petEntity.setPetId(PET_ID);
        petEntity.setName("Leo");
        petEntity.setPetType("cat");
        petEntity.setBirthDate(LocalDate.of(2020, 1, 1));
        visitEntity1 = new VisitEntity(PET_ID, VISIT_1);
        visitEntity2 = new VisitEntity(PET_ID, VISIT_2);
    }

    @Test
    void should_delete_all_visits_then_pet_when_deleting_existing_pet_with_visits() {
        // Given: pet exists
        emitFrom(petResultSet, petEntity);

        // Given: pet has two visits
        emitFrom(visitResultSet, visitEntity1, visitEntity2);

        // Given: all delete operations succeed
        given(visitDao.delete(any(VisitEntity.class))).willReturn(new MockReactiveResultSet());
        given(petDao.delete(any(PetEntity.class))).willReturn(new MockReactiveResultSet());

        // When & Then: deletePetById returns true
        StepVerifier.create(petServices.deletePetById(PET_ID))
                .expectNext(true)
                .verifyComplete();

        // Verify: both visits were deleted, then the pet
        verify(visitDao).delete(visitEntity1);
        verify(visitDao).delete(visitEntity2);
        verify(petDao).delete(petEntity);
    }

    @Test
    void should_delete_pet_with_no_visits_when_deleting_pet_without_visits() {
        // Given: pet exists
        emitFrom(petResultSet, petEntity);

        // Given: pet has no visits
        emitFrom(visitResultSet);

        // Given: pet delete succeeds
        given(petDao.delete(any(PetEntity.class))).willReturn(new MockReactiveResultSet());

        // When & Then
        StepVerifier.create(petServices.deletePetById(PET_ID))
                .expectNext(true)
                .verifyComplete();

        // Verify: pet was deleted, no visit delete was attempted
        verify(petDao).delete(petEntity);
        verify(visitDao, never()).delete(any(VisitEntity.class));
    }

    @Test
    void should_return_empty_when_pet_not_found() {
        // Given: no pet found (empty result set)
        emitFrom(petResultSet);

        // When & Then: Mono completes without emitting
        StepVerifier.create(petServices.deletePetById(PET_ID))
                .verifyComplete();

        // Verify: no delete was attempted on either table
        verify(petDao, never()).delete(any(PetEntity.class));
        verify(visitDao, never()).delete(any(VisitEntity.class));
    }

    // -----------------------------------------------------------------------
    // Helper: makes a mocked MappedReactiveResultSet emit the given entities
    // when Flux.from() / Mono.from() subscribes to it.
    // -----------------------------------------------------------------------

    @SafeVarargs
    private final <T> void emitFrom(MappedReactiveResultSet<T> resultSet, T... entities) {
        given(resultSet)
                .willAnswer(invocation -> {
                    Flux.just(entities).subscribe(invocation.getArgument(0));
                    return null;
                })
                .subscribe(any());
    }
}
