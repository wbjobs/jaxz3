package org.springframework.samples.petclinic.vet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.util.Arrays;
import java.util.HashSet;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.samples.petclinic.MockMappedReactiveResultSet;
import org.springframework.samples.petclinic.MockReactiveResultSet;
import org.springframework.samples.petclinic.reflist.ReferenceListReactiveDao;
import org.springframework.samples.petclinic.vet.db.VetEntity;
import org.springframework.samples.petclinic.vet.db.VetReactiveDao;

import reactor.test.StepVerifier;

/**
 * Testing the {@link VetReactiveServices} layer, focusing on assigning and removing
 * a specialty to a vet. We assert both the returned vet and the entity actually
 * persisted (via an {@link ArgumentCaptor}) to make sure the whole entity is written
 * back and the other fields are not overwritten.
 */
@ExtendWith(MockitoExtension.class)
public class VetReactiveServicesTest {

  @Mock
  private VetReactiveDao vetDao;

  @Mock
  private ReferenceListReactiveDao refDao;

  @InjectMocks
  private VetReactiveServices vetServices;

  private static final UUID VET_ID =
      UUID.fromString("11111111-1111-1111-1111-111111111111");

  @Test
  void should_add_specialty_when_assignSpecialty() {
    // Given a vet with no specialty
    VetEntity entity = new VetEntity(VET_ID, "James", "Carter", new HashSet<>());
    given(vetDao.findById(VET_ID)).willReturn(new MockMappedReactiveResultSet<>(entity));
    given(vetDao.upsert(any(VetEntity.class))).willReturn(new MockReactiveResultSet());

    // When assigning a specialty
    StepVerifier.create(vetServices.assignSpecialty(VET_ID.toString(), "surgery"))
        .assertNext(vet -> {
          assertEquals(1, vet.getSpecialties().size());
          assertTrue(vet.getSpecialties().stream()
              .anyMatch(s -> "surgery".equals(s.getName())));
          // other fields preserved
          assertEquals("James", vet.getFirstName());
          assertEquals("Carter", vet.getLastName());
        })
        .verifyComplete();

    // Then the whole entity is upserted with the specialty added and other fields intact
    ArgumentCaptor<VetEntity> captor = ArgumentCaptor.forClass(VetEntity.class);
    verify(vetDao).upsert(captor.capture());
    VetEntity saved = captor.getValue();
    assertTrue(saved.getSpecialties().contains("surgery"));
    assertEquals("James", saved.getFirstName());
    assertEquals("Carter", saved.getLastName());
  }

  @Test
  void should_remove_specialty_when_removeSpecialty() {
    // Given a vet with two specialties
    VetEntity entity = new VetEntity(VET_ID, "Linda", "Douglas",
        new HashSet<>(Arrays.asList("dentistry", "surgery")));
    given(vetDao.findById(VET_ID)).willReturn(new MockMappedReactiveResultSet<>(entity));
    given(vetDao.upsert(any(VetEntity.class))).willReturn(new MockReactiveResultSet());

    // When removing one specialty
    StepVerifier.create(vetServices.removeSpecialty(VET_ID.toString(), "surgery"))
        .assertNext(vet -> {
          assertEquals(1, vet.getSpecialties().size());
          assertTrue(vet.getSpecialties().stream()
              .anyMatch(s -> "dentistry".equals(s.getName())));
          assertFalse(vet.getSpecialties().stream()
              .anyMatch(s -> "surgery".equals(s.getName())));
        })
        .verifyComplete();

    // Then the persisted entity no longer contains the removed specialty but keeps the rest
    ArgumentCaptor<VetEntity> captor = ArgumentCaptor.forClass(VetEntity.class);
    verify(vetDao).upsert(captor.capture());
    VetEntity saved = captor.getValue();
    assertFalse(saved.getSpecialties().contains("surgery"));
    assertTrue(saved.getSpecialties().contains("dentistry"));
    assertEquals("Linda", saved.getFirstName());
    assertEquals("Douglas", saved.getLastName());
  }

  @Test
  void should_return_empty_and_not_upsert_when_vet_not_found() {
    // Given no vet for the id
    given(vetDao.findById(VET_ID)).willReturn(new MockMappedReactiveResultSet<VetEntity>());

    // When assigning a specialty to a missing vet
    StepVerifier.create(vetServices.assignSpecialty(VET_ID.toString(), "surgery"))
        .verifyComplete();

    // Then no write happens
    verify(vetDao, never()).upsert(any());
  }
}
