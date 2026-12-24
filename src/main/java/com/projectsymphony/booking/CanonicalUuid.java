package com.projectsymphony.booking;

import java.util.UUID;

final class CanonicalUuid {
  private CanonicalUuid() {}

  static UUID parse(String text) {
    UUID value = UUID.fromString(text);
    if (!value.toString().equalsIgnoreCase(text)) {
      throw new IllegalArgumentException("Expected a full UUID");
    }
    return value;
  }
}
