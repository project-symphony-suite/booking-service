package com.projectsymphony.booking;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.JWSObject;
import com.nimbusds.jose.Payload;
import com.nimbusds.jose.crypto.ECDSASigner;
import com.nimbusds.jose.jwk.Curve;
import com.nimbusds.jose.jwk.ECKey;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.gen.ECKeyGenerator;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

final class AccessFixture {
  static final UUID USER = UUID.fromString("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
  static final String WORKLOAD = "W".repeat(43);
  static final ECKey KEY = generate();

  private AccessFixture() {}

  private static ECKey generate() {
    try {
      return new ECKeyGenerator(Curve.P_256).keyID("lab").generate();
    } catch (JOSEException failure) {
      throw new AssertionError(failure);
    }
  }

  static Map<String, String> env(Map<String, String> settings) {
    var result = new HashMap<>(settings);
    result.put("JWT_JWKS", new JWKSet(KEY.toPublicJWK()).toString());
    result.put("PAYMENT_INTENT_TOKEN", WORKLOAD);
    return result;
  }

  static String guest() {
    return token(Map.of());
  }

  static String token(Map<String, Object> changes) {
    long now = Instant.now().getEpochSecond();
    var claims =
        new HashMap<String, Object>(
            Map.of(
                "iss",
                "identity-service",
                "aud",
                "symphony-api",
                "iat",
                now,
                "exp",
                now + 900,
                "role",
                "guest",
                "sub",
                USER.toString()));
    claims.putAll(changes);
    try {
      var signed =
          new JWSObject(
              new JWSHeader.Builder(JWSAlgorithm.ES256).keyID("lab").build(), new Payload(claims));
      signed.sign(new ECDSASigner(KEY));
      return "Bearer " + signed.serialize();
    } catch (JOSEException failure) {
      throw new AssertionError(failure);
    }
  }
}
