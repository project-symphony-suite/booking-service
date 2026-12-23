package com.projectsymphony.booking;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
}
