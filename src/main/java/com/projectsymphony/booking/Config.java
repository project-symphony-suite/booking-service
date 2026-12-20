package com.projectsymphony.booking;

public record Config(int port) {
  public Config {
    if (port < 1 || port > 65535) {
      throw new IllegalArgumentException("HTTP_PORT must be from 1 through 65535");
    }
  }

  public static Config fromEnvironment() {
    return new Config(Integer.parseInt(System.getenv().getOrDefault("HTTP_PORT", "8080")));
  }
}
