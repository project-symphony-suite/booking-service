package com.projectsymphony.booking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sun.net.httpserver.Headers;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;

final class AccessTest {
  private final Access policy = new Access(AccessFixture.env(Map.of()));

  private static Headers headers(String value) {
    var headers = new Headers();
    headers.add("Authorization", value);
    return headers;
  }

  @Test
  void checksClaimsAndRole() {
    long now = Instant.now().getEpochSecond();
    assertEquals(AccessFixture.USER, policy.guest(headers(AccessFixture.guest())).subject());
    for (var change :
        java.util.List.<Map<String, Object>>of(
            Map.of("iss", "invalid"),
            Map.of("aud", "invalid"),
            Map.of("sub", 42),
            Map.of("sub", "invalid"),
            Map.of("sub", AccessFixture.USER.toString().toUpperCase(java.util.Locale.ROOT)),
            Map.of("iat", 1.5),
            Map.of("exp", 1.5),
            Map.of("iat", -1),
            Map.of("iat", now + 60),
            Map.of("exp", now - 1),
            Map.of("exp", now + 901, "iat", now),
            Map.of("nbf", now + 100),
            Map.of("nbf", 1.5))) {
      assertEquals(
          401, policy.guest(headers(AccessFixture.token(change))).status(), change.toString());
    }
    assertEquals(200, policy.guest(headers(AccessFixture.token(Map.of("nbf", now - 1)))).status());
    assertEquals(
        403, policy.guest(headers(AccessFixture.token(Map.of("role", "driver")))).status());
  }

  @Test
  void rejectsMissingOrAmbiguousCredentials() {
    assertEquals(503, new Access(Map.of()).guest(new Headers()).status());
    assertEquals(401, policy.guest(new Headers()).status());
    assertEquals(401, policy.guest(headers("Basic invalid")).status());
    var repeated = headers(AccessFixture.guest());
    repeated.add("Authorization", AccessFixture.guest());
    assertEquals(401, policy.guest(repeated).status());
    assertThrows(IllegalArgumentException.class, () -> new Access(Map.of("JWT_JWKS", "bad")));
    String key = AccessFixture.KEY.toPublicJWK().toJSONString();
    for (String invalid :
        java.util.List.of(
            key + "," + key,
            AccessFixture.KEY.toJSONString(),
            key.replace("lab", "invalid id"),
            key.replace("lab", ""),
            key.replace("{", "{\"alg\":\"ES384\","),
            key.replace("{", "{\"use\":\"enc\","))) {
      assertThrows(
          IllegalArgumentException.class,
          () -> new Access(Map.of("JWT_JWKS", "{\"keys\":[" + invalid + "]}")));
    }
  }
}
