package com.projectsymphony.booking;

import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

final class ConfigTest {
  @Test
  void rejectsInvalidPort() {
    assertThrows(IllegalArgumentException.class, () -> new Config(70000));
  }
}
