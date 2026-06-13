package org.springframework.samples.petclinic.vet;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import static org.mockito.ArgumentCaptor.forClass;

import java.util.Arrays;
import java.util.HashSet;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.samples.petclinic.reflist.ReferenceListReactiveDao;
import org.springframework.samples.petclinic.vet.db.VetEntity;
import org.springframework.samples.petclinic.vet.db.VetReactiveDao;

import com.datastax.dse.driver.api.core.cql.reactive.ReactiveResultSet;
import com.datastax.dse.driver.api.mapper.reactive.MappedReactiveResultSet;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Testing the {@link VetReactiveServices} layer,
 * focused on assignSpecialty and removeSpecialty.
 */
@ExtendWith(MockitoExtension.class)
public class VetReactiveServicesTest {

    @Mock
    private VetReactiveDao vetDao;

    @Mock
    private ReferenceListReactiveDao refDao;

    private static final UUID VET_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");

    /**
     * VetEntity with radiology specialty.
     */
    private VetEntity buildVetEntity() {
        return new VetEntity(VET_ID, "Helen", "Leary",
                new HashSet<>(Arrays.asList("radiology")));
    }

    @SuppressWarnings("unchecked")
    private void mockFindById(VetEntity entity) {
        MappedReactiveResultSet<VetEntity> rs = mock(MappedReactiveResultSet.class);
        when(rs.subscribe(any())).thenAnswer(invocation -> {
            Flux.just(entity).subscribe(invocation.getArgument(0));
            return null;
        });
        when(vetDao.findById(VET_ID)).thenReturn(rs);
    }

    private void mockUpsert() {
        ReactiveResultSet upsertRs = new org.springframework.samples.petclinic.MockReactiveResultSet();
        when(vetDao.upsert(any(VetEntity.class))).thenReturn(upsertRs);
    }

    @Test
    void assignSpecialty_should_add_to_vet_specialties_set() {
        // Given
        VetEntity existingEntity = buildVetEntity();
        mockFindById(existingEntity);
        mockUpsert();

        VetReactiveServices services = new VetReactiveServices(vetDao, refDao);

        // When
        Mono<Vet> result = services.assignSpecialty(VET_ID.toString(), "surgery");

        // Then
        ArgumentCaptor<VetEntity> captor = ArgumentCaptor.forClass(VetEntity.class);

        StepVerifier.create(result)
            .assertNext(vet -> {
                assertThat(vet.getSpecialties()).extracting(VetSpecialty::getName)
                    .containsExactlyInAnyOrder("radiology", "surgery");
                assertThat(vet.getFirstName()).isEqualTo("Helen");
                assertThat(vet.getLastName()).isEqualTo("Leary");
            })
            .expectComplete()
            .verify();

        // Verify the full entity was upserted with both specialties
        verify(vetDao).upsert(captor.capture());
        VetEntity upserted = captor.getValue();
        assertThat(upserted.getFirstName()).isEqualTo("Helen");
        assertThat(upserted.getLastName()).isEqualTo("Leary");
        assertThat(upserted.getSpecialties()).containsExactlyInAnyOrder("radiology", "surgery");
    }

    @Test
    void removeSpecialty_should_remove_from_vet_specialties_set() {
        // Given
        VetEntity existingEntity = buildVetEntity();
        mockFindById(existingEntity);
        mockUpsert();

        VetReactiveServices services = new VetReactiveServices(vetDao, refDao);

        // When
        Mono<Vet> result = services.removeSpecialty(VET_ID.toString(), "radiology");

        // Then
        ArgumentCaptor<VetEntity> captor = ArgumentCaptor.forClass(VetEntity.class);

        StepVerifier.create(result)
            .assertNext(vet -> {
                assertThat(vet.getSpecialties()).isEmpty();
                assertThat(vet.getFirstName()).isEqualTo("Helen");
                assertThat(vet.getLastName()).isEqualTo("Leary");
            })
            .expectComplete()
            .verify();

        // Verify the full entity was upserted with no specialties
        verify(vetDao).upsert(captor.capture());
        VetEntity upserted = captor.getValue();
        assertThat(upserted.getFirstName()).isEqualTo("Helen");
        assertThat(upserted.getLastName()).isEqualTo("Leary");
        assertThat(upserted.getSpecialties()).isEmpty();
    }

    @Test
    void assignSpecialty_should_preserve_existing_specialties() {
        // Given - vet with two existing specialties
        VetEntity entity = new VetEntity(VET_ID, "Linda", "Douglas",
                new HashSet<>(Arrays.asList("dentistry", "surgery")));
        mockFindById(entity);
        mockUpsert();

        VetReactiveServices services = new VetReactiveServices(vetDao, refDao);

        // When - assign a third specialty
        Mono<Vet> result = services.assignSpecialty(VET_ID.toString(), "radiology");

        // Then - all three specialties should be present
        ArgumentCaptor<VetEntity> captor = ArgumentCaptor.forClass(VetEntity.class);

        StepVerifier.create(result)
            .assertNext(vet -> {
                assertThat(vet.getSpecialties()).extracting(VetSpecialty::getName)
                    .containsExactlyInAnyOrder("dentistry", "surgery", "radiology");
            })
            .expectComplete()
            .verify();

        verify(vetDao).upsert(captor.capture());
        VetEntity upserted = captor.getValue();
        assertThat(upserted.getFirstName()).isEqualTo("Linda");
        assertThat(upserted.getLastName()).isEqualTo("Douglas");
        assertThat(upserted.getSpecialties())
            .containsExactlyInAnyOrder("dentistry", "surgery", "radiology");
    }

    @Test
    void assignSpecialty_should_not_duplicate_existing_specialty() {
        // Given - vet already has surgery
        VetEntity entity = new VetEntity(VET_ID, "Rafael", "Ortega",
                new HashSet<>(Arrays.asList("surgery")));
        mockFindById(entity);
        mockUpsert();

        VetReactiveServices services = new VetReactiveServices(vetDao, refDao);

        // When - assign the same specialty again
        Mono<Vet> result = services.assignSpecialty(VET_ID.toString(), "surgery");

        // Then - still only one surgery (Set prevents duplicates)
        ArgumentCaptor<VetEntity> captor = ArgumentCaptor.forClass(VetEntity.class);

        StepVerifier.create(result)
            .assertNext(vet -> {
                assertThat(vet.getSpecialties()).extracting(VetSpecialty::getName)
                    .containsExactly("surgery");
            })
            .expectComplete()
            .verify();

        verify(vetDao).upsert(captor.capture());
        assertThat(captor.getValue().getSpecialties()).hasSize(1);
    }
}
