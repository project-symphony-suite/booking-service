package com.projectsymphony.booking;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSObject;
import com.nimbusds.jose.crypto.ECDSAVerifier;
import com.nimbusds.jose.jwk.Curve;
import com.nimbusds.jose.jwk.ECKey;
import com.nimbusds.jose.jwk.JWKSet;
import com.sun.net.httpserver.Headers;
import java.text.ParseException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

final class Access {
  private static final long MAX_LIFETIME_SECONDS = 900L;
  private final Map<String, ECKey> keys = new HashMap<>();

  Access(Map<String, String> environment) {
    String raw = environment.getOrDefault("JWT_JWKS", "{\"keys\":[]}");
    try {
      for (var key : JWKSet.parse(raw).getKeys()) {
        if (!(key instanceof ECKey signingKey)
            || key.isPrivate()
            || !Curve.P_256.equals(signingKey.getCurve())) {
          throw new IllegalArgumentException("Expected a public P-256 key");
        }
        String id = key.getKeyID();
        if (id == null
            || !id.matches("[a-zA-Z0-9_-]{1,64}")
            || keys.putIfAbsent(id, signingKey) != null) {
          throw new IllegalArgumentException("Missing or duplicate key ID");
        }
        if (key.getAlgorithm() != null && !JWSAlgorithm.ES256.equals(key.getAlgorithm())) {
          throw new IllegalArgumentException("Expected ES256");
        }
        if (key.getKeyUse() != null
            && !com.nimbusds.jose.jwk.KeyUse.SIGNATURE.equals(key.getKeyUse())) {
          throw new IllegalArgumentException("Expected signature use");
        }
      }
    } catch (ParseException invalid) {
      throw new IllegalArgumentException("Invalid JWT_JWKS");
    }
  }

  record Decision(int status, @Nullable UUID subject) {}

  private static final Decision UNAUTHORIZED = new Decision(401, null);

  static String credential(Headers headers) {
    var values = headers.getOrDefault("Authorization", java.util.List.of());
    if (values.size() != 1 || !values.getFirst().startsWith("Bearer ")) {
      return "";
    }
    return values.getFirst().substring("Bearer ".length());
  }

  Decision guest(Headers headers) {
    if (keys.isEmpty()) {
      return new Decision(503, null);
    }
    try {
      var token = JWSObject.parse(credential(headers));
      var key = keys.get(token.getHeader().getKeyID());
      if (key == null
          || !JWSAlgorithm.ES256.equals(token.getHeader().getAlgorithm())
          || !token.verify(new ECDSAVerifier(key))) {
        return UNAUTHORIZED;
      }
      var claims = token.getPayload().toJSONObject();
      if (claims == null
          || !"identity-service".equals(claims.get("iss"))
          || !"symphony-api".equals(claims.get("aud"))
          || !validLifetime(claims)) {
        return UNAUTHORIZED;
      }
      if (!(claims.get("sub") instanceof String subject)) {
        return UNAUTHORIZED;
      }
      UUID owner = CanonicalUuid.parse(subject);
      if (!owner.toString().equals(subject)) {
        return UNAUTHORIZED;
      }
      if (!"guest".equals(claims.get("role"))) {
        return new Decision(403, null);
      }
      return new Decision(200, owner);
    } catch (ParseException | JOSEException | IllegalArgumentException invalid) {
      return UNAUTHORIZED;
    }
  }

  private static boolean validLifetime(Map<String, Object> claims) {
    long now = Instant.now().getEpochSecond();
    if (!(claims.get("iat") instanceof Long issued)
        || !(claims.get("exp") instanceof Long expires)) {
      return false;
    }
    if (issued < 0 || issued > now || expires <= now || expires > issued + MAX_LIFETIME_SECONDS) {
      return false;
    }
    return !claims.containsKey("nbf") || (claims.get("nbf") instanceof Long start && start <= now);
  }
}
