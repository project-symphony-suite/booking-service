package com.projectsymphony.booking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

final class RuntimeSafetyTest {

  @Test
  void invalidInfrastructureFailsFast() {
    Config.fromEnvironment();
    assertNull(OutboxRelay.start(null, null, ""));
    assertNull(OutboxRelay.start(null, " ", ""));
    assertThrows(
        IllegalArgumentException.class, () -> OutboxRelay.start(null, "localhost:9092", ""));
    assertThrows(IllegalArgumentException.class, () -> new PostgresIdempotencyStore("", null, 0));
    for (String url :
        new String[] {
          "mysql://host/db", "postgres://host/db", "postgres://user@host/", "postgres:///db"
        }) {
      assertThrows(IllegalArgumentException.class, () -> new PostgresIdempotencyStore(url, null));
    }

    for (int port : new int[] {0, 65536}) {
      assertThrows(IllegalArgumentException.class, () -> new Config(port));
    }
    for (int hold : new int[] {0, 86401}) {
      assertThrows(
          IllegalArgumentException.class, () -> new PostgresBookingRepository("", null, hold));
    }
  }

  @Test
  void expiryIsBoundedAndCancellable() {
    var count = new java.util.concurrent.atomic.AtomicInteger();
    Main.expireBatch(() -> count.incrementAndGet() > 0);
    assertEquals(100, count.get());
    Main.expireBatch(
        () -> {
          throw new java.sql.SQLException("temporarily unavailable");
        });
    Thread.currentThread().interrupt();
    try {
      Main.expireBatch(
          () -> {
            throw new AssertionError("interrupted");
          });
    } finally {
      assertTrue(Thread.interrupted());
    }
  }

  @Test
  void databaseDefaultsToStandardPort() {
    var config = PostgresIdempotencyStore.databaseConfig("postgres://booking@localhost/booking");
    assertEquals("jdbc:postgresql://localhost:5432/booking", config.getJdbcUrl());
    assertEquals("", config.getPassword());
  }
}
