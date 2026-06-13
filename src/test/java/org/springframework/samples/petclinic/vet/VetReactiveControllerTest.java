package org.springframework.samples.petclinic.vet;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

import java.io.UnsupportedEncodingException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.samples.petclinic.conf.SecurityDisabledConfig;
import org.springframework.samples.petclinic.reflist.ReferenceListReactiveDao;
import org.springframework.samples.petclinic.vet.db.VetReactiveDao;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.SpringExtension;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.util.Base64Utils;

import reactor.core.publisher.Mono;

/**
 * Testing the {@link VetReactiveController} layer,
 * focused on specialty assign/remove endpoints.
 */
@ExtendWith(SpringExtension.class)
@WebFluxTest(controllers = VetReactiveController.class)
@Import({VetReactiveServices.class, SecurityDisabledConfig.class})
@TestPropertySource(locations = "/application-test.properties")
public class VetReactiveControllerTest {

    @MockBean
    VetReactiveDao vetDao;

    @MockBean
    ReferenceListReactiveDao refDao;

    @MockBean
    VetReactiveServices vetServices;

    @Autowired
    private WebTestClient webClient;

    private static final String VET_ID = "22222222-2222-2222-2222-222222222222";

    private Vet buildVet(String... specialties) {
        Vet v = new Vet();
        v.setId(UUID.fromString(VET_ID));
        v.setFirstName("Helen");
        v.setLastName("Leary");
        HashSet<VetSpecialty> specs = new HashSet<>();
        for (String s : specialties) {
            specs.add(new VetSpecialty(s));
        }
        v.setSpecialties(specs);
        return v;
    }

    @Test
    void testAssignSpecialty() throws UnsupportedEncodingException {
        Vet updatedVet = buildVet("radiology", "surgery");

        Mockito.when(vetServices.assignSpecialty(anyString(), anyString()))
               .thenReturn(Mono.just(updatedVet));

        webClient.put()
                 .uri("/petclinic/api/vets/{vetId}/specialties/{specialty}", VET_ID, "surgery")
                 .header("Authorization", "Basic " + Base64Utils
                         .encodeToString(("user:user").getBytes("UTF-8")))
                 .exchange()
                 .expectStatus().isOk()
                 .expectBody(Vet.class);
    }

    @Test
    void testRemoveSpecialty() throws UnsupportedEncodingException {
        Vet updatedVet = buildVet();

        Mockito.when(vetServices.removeSpecialty(anyString(), anyString()))
               .thenReturn(Mono.just(updatedVet));

        webClient.delete()
                 .uri("/petclinic/api/vets/{vetId}/specialties/{specialty}", VET_ID, "radiology")
                 .header("Authorization", "Basic " + Base64Utils
                         .encodeToString(("user:user").getBytes("UTF-8")))
                 .exchange()
                 .expectStatus().isOk()
                 .expectBody(Vet.class);
    }
}
