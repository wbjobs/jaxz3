package org.springframework.samples.petclinic.pet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.time.LocalDate;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.reactivestreams.Subscriber;
import org.springframework.samples.petclinic.MockReactiveResultSet;
import org.springframework.samples.petclinic.pet.db.PetEntity;
import org.springframework.samples.petclinic.pet.db.PetReactiveDao;
import org.springframework.samples.petclinic.reflist.ReferenceListReactiveDao;
import org.springframework.samples.petclinic.visit.db.VisitEntity;
import org.springframework.samples.petclinic.visit.db.VisitReactiveDao;

import com.datastax.dse.driver.api.mapper.reactive.MappedReactiveResultSet;

import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

/**
 * Testing the {@link PetReactiveServices} layer, focusing on the cascade delete
 * of a pet and its visits (visits must be removed so they do not become orphaned
 * dirty data once the pet is gone).
 */
@ExtendWith(MockitoExtension.class)
public class PetReactiveServicesTest {

    @Mock
    private PetReactiveDao petDao;

    @Mock
    private VisitReactiveDao visitDao;

    @Mock
    private ReferenceListReactiveDao refDao;

    @InjectMocks
    private PetReactiveServices petServices;

    private final UUID ownerId = UUID.fromString("11111111-1111-1111-1111-111111111111");
    private final UUID petId   = UUID.fromString("22222222-2222-2222-2222-222222222222");
    private final UUID visit1  = UUID.fromString("33333333-3333-3333-3333-333333333333");
    private final UUID visit2  = UUID.fromString("44444444-4444-4444-4444-444444444444");

    @Test
    void should_delete_pet_and_all_its_visits() {
        // Given a pet owning two visits
        PetEntity pet = new PetEntity();
        pet.setOwnerId(ownerId);
        pet.setPetId(petId);
        VisitEntity v1 = new VisitEntity(petId, visit1);
        VisitEntity v2 = new VisitEntity(petId, visit2);

        given(visitDao.findAllVisitsForAPet(petId)).willReturn(mappedResultSet(v1, v2));
        given(visitDao.delete(v1)).willReturn(new MockReactiveResultSet());
        given(visitDao.delete(v2)).willReturn(new MockReactiveResultSet());
        given(petDao.findByPetId(petId)).willReturn(mappedResultSet(pet));
        given(petDao.delete(pet)).willReturn(new MockReactiveResultSet());

        // When deleting the pet
        StepVerifier.create(petServices.deletePetById(petId))
                    .expectNext(Boolean.TRUE)
                    .verifyComplete();

        // Then both visits are deleted, and always before the pet itself
        verify(visitDao).delete(v1);
        verify(visitDao).delete(v2);
        InOrder inOrder = inOrder(visitDao, petDao);
        inOrder.verify(visitDao, times(2)).delete(any(VisitEntity.class));
        inOrder.verify(petDao).delete(pet);
    }

    @Test
    void should_return_false_when_pet_does_not_exist() {
        // Given there is neither a visit nor a pet for this id
        given(visitDao.findAllVisitsForAPet(petId)).willReturn(mappedResultSet());
        given(petDao.findByPetId(petId)).willReturn(mappedResultSet());

        // When / Then : nothing to delete -> false
        StepVerifier.create(petServices.deletePetById(petId))
                    .expectNext(Boolean.FALSE)
                    .verifyComplete();
    }

    @Test
    void should_not_find_pet_after_deletion() {
        // Given the pet has been deleted: the lookup returns nothing
        given(petDao.findByPetId(petId)).willReturn(mappedResultSet());

        // When / Then : no pet is emitted
        StepVerifier.create(petServices.findPetByPetId(petId))
                    .verifyComplete();
    }

    @Test
    void should_not_find_visits_after_deletion() {
        // Given the pet exists but all of its visits have been deleted
        PetEntity pet = new PetEntity();
        pet.setOwnerId(ownerId);
        pet.setPetId(petId);
        pet.setName("Leo");
        pet.setPetType("cat");
        pet.setBirthDate(LocalDate.of(2020, 1, 1));

        given(petDao.findByPetId(petId)).willReturn(mappedResultSet(pet));
        given(visitDao.findAllVisitsForAPet(petId)).willReturn(mappedResultSet());
        given(visitDao.populateVisitsForPet(any())).willCallRealMethod();

        // When / Then : the pet is returned with an empty set of visits
        StepVerifier.create(petServices.findPetByPetId(petId))
                    .assertNext(p -> assertThat(p.getVisits()).isEmpty())
                    .verifyComplete();
    }

    /**
     * Build a {@link MappedReactiveResultSet} backed by a simple {@link Flux} so
     * the reactive pipelines under test can consume the provided entities.
     */
    @SafeVarargs
    @SuppressWarnings("unchecked")
    private static <T> MappedReactiveResultSet<T> mappedResultSet(T... entities) {
        MappedReactiveResultSet<T> rs = mock(MappedReactiveResultSet.class);
        Flux<T> source = Flux.fromArray(entities);
        lenient().doAnswer(invocation -> {
            source.subscribe((Subscriber<? super T>) invocation.getArgument(0));
            return null;
        }).when(rs).subscribe(any());
        return rs;
    }
}
