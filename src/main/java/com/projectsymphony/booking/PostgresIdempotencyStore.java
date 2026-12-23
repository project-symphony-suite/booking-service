package com.projectsymphony.booking;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Base64;
import java.util.HexFormat;
import org.jspecify.annotations.Nullable;
import redis.clients.jedis.RedisClient;
import redis.clients.jedis.exceptions.JedisException;

/**
 * Service-owned idempotency records. PostgreSQL is authoritative; Redis only caches completed
 * results. Work receives the same transaction used to record the result.
 */
final class PostgresIdempotencyStore implements AutoCloseable {
  private static final int CACHE_TTL_SECONDS = 300;
  private final HikariDataSource pool;
  private final @Nullable RedisClient cache;

  record Result(int status, String body) {}

  @FunctionalInterface
  interface Work {
    Result execute(Connection connection) throws SQLException;
  }

  static final class Conflict extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  PostgresIdempotencyStore(String databaseUrl, @Nullable String redisUrl) {
    this(databaseUrl, redisUrl, CACHE_TTL_SECONDS);
  }

  PostgresIdempotencyStore(String databaseUrl, @Nullable String redisUrl, int cacheTtlSeconds) {
    if (cacheTtlSeconds < 1) {
      throw new IllegalArgumentException("cache TTL must be positive");
    }
    this.cacheTtlSeconds = cacheTtlSeconds;
    HikariConfig config = databaseConfig(databaseUrl);
    pool = new HikariDataSource(config);
    try {
      cache =
          redisUrl == null || redisUrl.isBlank() ? null : RedisClient.create(URI.create(redisUrl));
    } catch (RuntimeException failure) {
      pool.close();
      throw failure;
    }
  }

  static HikariConfig databaseConfig(String databaseUrl) {
    URI uri = URI.create(databaseUrl);
    if (!"postgres".equals(uri.getScheme()) && !"postgresql".equals(uri.getScheme())) {
      throw new IllegalArgumentException("database URL must use postgres or postgresql");
    }
    if (uri.getHost() == null || uri.getPath().length() < 2 || uri.getUserInfo() == null) {
      throw new IllegalArgumentException(
          "database URL must include host, database, and credentials");
    }
    String[] credentials = uri.getUserInfo().split(":", 2);
    HikariConfig config = new HikariConfig();
    String query = uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery();
    config.setJdbcUrl(
        "jdbc:postgresql://"
            + uri.getHost()
            + ":"
            + (uri.getPort() < 0 ? 5432 : uri.getPort())
            + uri.getRawPath()
            + query);
    config.setUsername(credentials[0]);
    config.setPassword(credentials.length == 2 ? credentials[1] : "");
    config.setMaximumPoolSize(5);
    config.setConnectionTimeout(2000);
    config.setPoolName("booking-idempotency");
    return config;
  }

  private final int cacheTtlSeconds;

  Result execute(@Nullable String key, String request, Work work) throws SQLException {
    if (key == null || key.isBlank() || key.length() > 200) {
      throw new IllegalArgumentException("idempotency key must contain 1 to 200 characters");
    }
    String fingerprint = digest(request);
    String cacheKey = cacheKey(key);
    Result cached = readCache(cacheKey, fingerprint);
    if (cached != null) {
      return cached;
    }

    @Nullable Result result = null;
    try (Connection connection = pool.getConnection()) {
      connection.setAutoCommit(false);
      try {
        // Serialize requests for this key, including requests from other service instances.
        try (PreparedStatement lock =
            connection.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
          lock.setString(1, key);
          lock.execute();
        }
        try (PreparedStatement lookup =
            connection.prepareStatement(
                "SELECT request_hash, response_status, response_body FROM idempotency_records WHERE idempotency_key = ?")) {
          lookup.setString(1, key);
          try (ResultSet rows = lookup.executeQuery()) {
            if (rows.next()) {
              if (!fingerprint.equals(rows.getString(1))) {
                throw new Conflict();
              }
              result = new Result(rows.getInt(2), rows.getString(3));
            }
          }
        }
        if (result == null) {
          result = work.execute(connection);
          try (PreparedStatement insert =
              connection.prepareStatement(
                  "INSERT INTO idempotency_records (idempotency_key, request_hash, response_status, response_body) VALUES (?, ?, ?, ?)")) {
            insert.setString(1, key);
            insert.setString(2, fingerprint);
            insert.setInt(3, result.status());
            insert.setString(4, result.body());
            insert.executeUpdate();
          }
        }
        connection.commit();
      } catch (SQLException | RuntimeException exception) {
        connection.rollback();
        throw exception;
      }
    }
    writeCache(cacheKey, fingerprint, result);
    return result;
  }

  private @Nullable Result readCache(String key, String fingerprint) {
    if (cache == null) {
      return null;
    }
    try {
      String value = cache.get(key);
      if (value == null) {
        return null;
      }
      String[] parts = value.split("\\|", 3);
      if (parts.length != 3) {
        return null;
      }
      if (!fingerprint.equals(parts[0])) {
        throw new Conflict();
      }
      return new Result(
          Integer.parseInt(parts[1]),
          new String(Base64.getDecoder().decode(parts[2]), StandardCharsets.UTF_8));
    } catch (JedisException | IllegalArgumentException exception) {
      return null;
    }
  }

  private void writeCache(String key, String fingerprint, Result result) {
    if (cache == null) {
      return;
    }
    String body =
        Base64.getEncoder().encodeToString(result.body().getBytes(StandardCharsets.UTF_8));
    try {
      cache.setex(key, cacheTtlSeconds, fingerprint + "|" + result.status() + "|" + body);
    } catch (JedisException exception) {
      java.util.logging.Logger.getLogger(PostgresIdempotencyStore.class.getName())
          .warning("Cache write failed after database commit");
    }
  }

  static String cacheKey(String key) {
    return "ps:booking:idempotency:v1:" + digest(key);
  }

  private static String digest(String value) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException exception) {
      throw new IllegalStateException(exception);
    }
  }

  HikariDataSource dataSource() {
    return pool;
  }

  @Override
  public void close() {
    if (cache != null) {
      cache.close();
    }
    pool.close();
  }
}
