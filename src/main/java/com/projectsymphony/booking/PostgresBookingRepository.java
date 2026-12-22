package com.projectsymphony.booking;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/** PostgreSQL adapter for the initial booking records. Inventory holds belong to the saga. */
final class PostgresBookingRepository implements AutoCloseable {
  private final PostgresIdempotencyStore operations;

  PostgresBookingRepository(String databaseUrl, String redisUrl) {
    operations = new PostgresIdempotencyStore(databaseUrl, redisUrl);
  }

  PostgresIdempotencyStore.Result create(
      String key, UUID unitId, UUID userId, LocalDate checkIn, LocalDate checkOut)
      throws SQLException {
    long days = ChronoUnit.DAYS.between(checkIn, checkOut);
    if (days < 1 || days > 365) {
      throw new IllegalArgumentException("booking dates must span 1 to 365 days");
    }
    String request = unitId + "|" + userId + "|" + checkIn + "|" + checkOut;
    return operations.execute(
        key,
        request,
        connection -> {
          long total;
          String currency;
          try (PreparedStatement slots =
              connection.prepareStatement(
                  """
          SELECT count(*), coalesce(sum(s.price_minor), 0), min(s.currency), max(s.currency)
          FROM availability_slots s
          JOIN property_units u ON u.id = s.property_unit_id
          JOIN properties p ON p.id = u.property_id
          WHERE s.property_unit_id = ? AND s.available_on >= ? AND s.available_on < ?
            AND s.remaining_units > 0 AND u.status = 'ACTIVE' AND p.status = 'ACTIVE'
          """)) {
            slots.setObject(1, unitId);
            slots.setObject(2, checkIn);
            slots.setObject(3, checkOut);
            try (ResultSet rows = slots.executeQuery()) {
              rows.next();
              if (rows.getLong(1) != days
                  || !java.util.Objects.equals(rows.getString(3), rows.getString(4))) {
                return new PostgresIdempotencyStore.Result(
                    409, "{\"error\":\"listing_unavailable\"}");
              }
              total = rows.getLong(2);
              currency = rows.getString(3).trim();
            }
          }
          try (PreparedStatement insert =
              connection.prepareStatement(
                  """
          INSERT INTO bookings
            (customer_user_id, property_unit_id, check_in, check_out, status, total_minor, currency, idempotency_key)
          VALUES (?, ?, ?, ?, 'PENDING_PAYMENT', ?, ?, ?)
          RETURNING id::text
          """)) {
            insert.setObject(1, userId);
            insert.setObject(2, unitId);
            insert.setObject(3, checkIn);
            insert.setObject(4, checkOut);
            insert.setLong(5, total);
            insert.setString(6, currency);
            insert.setString(7, key);
            try (ResultSet rows = insert.executeQuery()) {
              rows.next();
              return new PostgresIdempotencyStore.Result(
                  201,
                  json(rows.getString(1), unitId.toString(), userId.toString(), "pending_payment"));
            }
          }
        });
  }

  PostgresIdempotencyStore.Result find(UUID id) throws SQLException {
    try (Connection connection = operations.dataSource().getConnection();
        PreparedStatement query =
            connection.prepareStatement(
                """
            SELECT id::text, property_unit_id::text, customer_user_id::text, lower(status)
            FROM bookings WHERE id = ?
            """)) {
      query.setObject(1, id);
      try (ResultSet rows = query.executeQuery()) {
        return rows.next()
            ? new PostgresIdempotencyStore.Result(
                200,
                json(rows.getString(1), rows.getString(2), rows.getString(3), rows.getString(4)))
            : new PostgresIdempotencyStore.Result(404, "{\"error\":\"booking_not_found\"}");
      }
    }
  }

  PostgresIdempotencyStore.Result cancel(UUID id) throws SQLException {
    try (Connection connection = operations.dataSource().getConnection();
        PreparedStatement update =
            connection.prepareStatement(
                """
            UPDATE bookings SET status = 'CANCELLED', updated_at = now()
            WHERE id = ? AND status IN ('PENDING_PAYMENT', 'CONFIRMED')
            RETURNING id::text, property_unit_id::text, customer_user_id::text, lower(status)
            """)) {
      update.setObject(1, id);
      try (ResultSet rows = update.executeQuery()) {
        if (rows.next()) {
          return new PostgresIdempotencyStore.Result(
              200,
              json(rows.getString(1), rows.getString(2), rows.getString(3), rows.getString(4)));
        }
      }
    }
    return find(id).status() == 404
        ? new PostgresIdempotencyStore.Result(404, "{\"error\":\"booking_not_found\"}")
        : new PostgresIdempotencyStore.Result(409, "{\"error\":\"booking_not_transitionable\"}");
  }

  boolean ready() {
    try (Connection connection = operations.dataSource().getConnection()) {
      return connection.isValid(1);
    } catch (SQLException exception) {
      return false;
    }
  }

  com.zaxxer.hikari.HikariDataSource dataSource() {
    return operations.dataSource();
  }

  private static String json(String id, String unitId, String userId, String status) {
    return "{\"id\":\""
        + id
        + "\",\"listingId\":\""
        + unitId
        + "\",\"userId\":\""
        + userId
        + "\",\"status\":\""
        + status
        + "\"}";
  }

  @Override
  public void close() {
    operations.close();
  }
}
