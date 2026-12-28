package com.projectsymphony.booking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.UUID;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

final class BookingPersistenceIT {
  @Test
  void persistsAndReplaysBookingAcrossRequests() throws Exception {
    String database = System.getenv("BOOKING_DATABASE_URL");
    String redis = System.getenv("REDIS_URL");
    if (database == null || redis == null) {
      throw new IllegalStateException(
          "Integration test requires BOOKING_DATABASE_URL and REDIS_URL");
    }
    UUID property = UUID.randomUUID();
    UUID unit = UUID.randomUUID();
    UUID user = AccessFixture.USER;
    String key = "phase4-booking-" + UUID.randomUUID();
    try (var repository = new PostgresBookingRepository(database, redis)) {
      try {
        try (Connection connection = repository.dataSource().getConnection()) {
          execute(
              connection,
              "INSERT INTO properties (id, owner_user_id, name) VALUES (?, ?, 'Synthetic')",
              property,
              user);
          execute(
              connection,
              "INSERT INTO property_units (id, property_id, unit_code, capacity) VALUES (?, ?, 'test', 1)",
              unit,
              property);
          execute(
              connection,
              "INSERT INTO availability_slots (property_unit_id, available_on, remaining_units, price_minor, currency) VALUES (?, '2030-01-01', 1, 1250, 'USD')",
              unit);
        }
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
          port = socket.getLocalPort();
        }
        var server =
            Main.start(new Config(port), repository, AccessFixture.env(java.util.Map.of()));
        try (HttpClient client = HttpClient.newHttpClient()) {
          String body =
              "{\"listingId\":\""
                  + unit
                  + "\",\"userId\":\""
                  + user
                  + "\",\"checkIn\":\"2030-01-01\",\"checkOut\":\"2030-01-02\"}";
          var first = post(client, port, key, body);
          assertEquals(201, first.statusCode());
          var replay = post(client, port, key, body);
          assertEquals(first.body(), replay.body());
          assertEquals(
              409, post(client, port, key, body.replace("2030-01-02", "2030-01-03")).statusCode());
          var matcher = Pattern.compile("\"id\":\"([^\"]+)\"").matcher(first.body());
          assertTrue(matcher.find());
          var read =
              client.send(
                  HttpRequest.newBuilder(
                          URI.create(
                              "http://127.0.0.1:" + port + "/v1/bookings/" + matcher.group(1)))
                      .header("Authorization", AccessFixture.guest())
                      .GET()
                      .build(),
                  HttpResponse.BodyHandlers.ofString());
          assertEquals(200, read.statusCode());
          assertTrue(read.body().contains("pending_payment"));
          var booking = UUID.fromString(matcher.group(1));
          OutboxProbe.rollback(
              repository.dataSource(),
              booking,
              "UPDATE bookings SET status='CANCELLED' WHERE id=?");
          var stranger = UUID.randomUUID();
          assertEquals(404, repository.find(booking, stranger).status());
          assertEquals(404, repository.cancel(booking, stranger).status());
          assertEquals(200, repository.find(booking, user).status());
          assertEquals(200, repository.cancel(booking, user).status());
          OutboxProbe.verify(
              repository.dataSource(), booking, booking, "booking.created", "booking.cancelled");
        } finally {
          server.stop(0);
        }
      } finally {
        try (Connection connection = repository.dataSource().getConnection()) {
          execute(
              connection,
              "DELETE FROM booking_outbox WHERE aggregate_id IN (SELECT id FROM bookings WHERE idempotency_key=?)",
              key);
          execute(
              connection,
              "DELETE FROM inventory_reservations WHERE booking_id IN (SELECT id FROM bookings WHERE idempotency_key=?)",
              key);
          execute(connection, "DELETE FROM bookings WHERE idempotency_key = ?", key);
          execute(connection, "DELETE FROM idempotency_records WHERE idempotency_key = ?", key);
          execute(connection, "DELETE FROM availability_slots WHERE property_unit_id = ?", unit);
          execute(connection, "DELETE FROM property_units WHERE id = ?", unit);
          execute(connection, "DELETE FROM properties WHERE id = ?", property);
        }
      }
    }
  }

  private static void execute(Connection connection, String sql, Object... values)
      throws Exception {
    try (PreparedStatement statement = connection.prepareStatement(sql)) {
      for (int i = 0; i < values.length; i++) {
        statement.setObject(i + 1, values[i]);
      }
      statement.executeUpdate();
    }
  }

  private static HttpResponse<String> post(HttpClient client, int port, String key, String body)
      throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/v1/bookings"))
            .header("Content-Type", "application/json")
            .header("Idempotency-Key", key)
            .header("Authorization", AccessFixture.guest())
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build();
    return client.send(request, HttpResponse.BodyHandlers.ofString());
  }
}
