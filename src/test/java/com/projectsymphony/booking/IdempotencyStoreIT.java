package com.projectsymphony.booking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.RedisClient;

final class IdempotencyStoreIT {
  @Test
  void replaysConflictsAndSurvivesCacheExpiryAndOutage() throws Exception {
    String databaseUrl = System.getenv("BOOKING_DATABASE_URL");
    String redisUrl = System.getenv("REDIS_URL");
    if (databaseUrl == null || redisUrl == null) {
      throw new IllegalStateException(
          "Integration test requires BOOKING_DATABASE_URL and REDIS_URL");
    }
    String key = "phase4-" + UUID.randomUUID();
    AtomicInteger executions = new AtomicInteger();
    try (var first = new PostgresIdempotencyStore(databaseUrl, redisUrl, 2);
        var second = new PostgresIdempotencyStore(databaseUrl, redisUrl, 2);
        var redis = RedisClient.create(URI.create(redisUrl))) {
      try {
        var start = new CountDownLatch(1);
        try (var workers = Executors.newFixedThreadPool(2)) {
          Future<PostgresIdempotencyStore.Result> a =
              workers.submit(
                  () -> {
                    start.await();
                    return first.execute(
                        key,
                        "same-request",
                        connection -> {
                          executions.incrementAndGet();
                          return new PostgresIdempotencyStore.Result(201, "created");
                        });
                  });
          Future<PostgresIdempotencyStore.Result> b =
              workers.submit(
                  () -> {
                    start.await();
                    return second.execute(
                        key,
                        "same-request",
                        connection -> {
                          executions.incrementAndGet();
                          return new PostgresIdempotencyStore.Result(201, "created");
                        });
                  });
          start.countDown();
          assertEquals(a.get(), b.get());
        }
        assertEquals(1, executions.get());
        assertThrows(
            PostgresIdempotencyStore.Conflict.class,
            () ->
                first.execute(
                    key,
                    "different-request",
                    connection -> new PostgresIdempotencyStore.Result(201, "unexpected")));

        String cacheKey = PostgresIdempotencyStore.cacheKey(key);
        assertNotNull(redis.get(cacheKey));
        redis.set(cacheKey, "corrupt");
        assertEquals(
            "created",
            first
                .execute(
                    key,
                    "same-request",
                    connection -> {
                      throw new SQLException("cache corruption must fall back to database");
                    })
                .body());
        Thread.sleep(2200);
        assertNull(redis.get(cacheKey));
        assertEquals(
            new PostgresIdempotencyStore.Result(201, "created"),
            first.execute(
                key,
                "same-request",
                connection -> {
                  executions.incrementAndGet();
                  return new PostgresIdempotencyStore.Result(201, "unexpected");
                }));
        assertEquals(1, executions.get());

        try (var offlineCache =
            new PostgresIdempotencyStore(databaseUrl, "redis://127.0.0.1:1", 1)) {
          assertEquals(
              new PostgresIdempotencyStore.Result(201, "created"),
              offlineCache.execute(
                  key,
                  "same-request",
                  connection -> {
                    throw new SQLException("work must not run on replay");
                  }));
        }
      } finally {
        try (Connection connection = first.dataSource().getConnection();
            PreparedStatement delete =
                connection.prepareStatement(
                    "DELETE FROM idempotency_records WHERE idempotency_key = ?")) {
          delete.setString(1, key);
          delete.executeUpdate();
        }
      }
    }
  }

  @Test
  void rollsBackFailedWork() throws Exception {
    String databaseUrl = System.getenv("BOOKING_DATABASE_URL");
    if (databaseUrl == null) {
      throw new IllegalStateException("Integration test requires BOOKING_DATABASE_URL");
    }
    String operationId = "phase4-failure-" + UUID.randomUUID();
    try (var store = new PostgresIdempotencyStore(databaseUrl, null)) {
      try {
        assertThrows(
            SQLException.class,
            () ->
                store.execute(
                    operationId,
                    "request",
                    connection -> {
                      throw new SQLException("synthetic failure");
                    }));
        var result =
            store.execute(
                operationId,
                "request",
                connection -> new PostgresIdempotencyStore.Result(201, "retry"));
        assertTrue(result.body().equals("retry"));
      } finally {
        try (Connection connection = store.dataSource().getConnection();
            PreparedStatement delete =
                connection.prepareStatement(
                    "DELETE FROM idempotency_records WHERE idempotency_key = ?")) {
          delete.setString(1, operationId);
          delete.executeUpdate();
        }
      }
    }
  }
}
