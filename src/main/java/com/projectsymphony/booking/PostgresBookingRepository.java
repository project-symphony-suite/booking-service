package com.projectsymphony.booking;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/** PostgreSQL booking store. Triggers apply inventory transitions and enqueue domain facts. */
final class PostgresBookingRepository implements AutoCloseable, PaymentHandler {
  private final PostgresIdempotencyStore operations;

  private final int holdSeconds;

  PostgresBookingRepository(String databaseUrl, @Nullable String redisUrl) {
    this(databaseUrl, redisUrl, 900);
  }

  PostgresBookingRepository(String databaseUrl, @Nullable String redisUrl, int holdSeconds) {
    if (holdSeconds < 1 || holdSeconds > 86400) {
      throw new IllegalArgumentException("BOOKING_HOLD_SECONDS must be 1 to 86400");
    }
    this.holdSeconds = holdSeconds;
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
          Price price = lockPrice(connection, unitId, checkIn, checkOut, days);
          if (price == null) {
            return new PostgresIdempotencyStore.Result(409, "{\"error\":\"listing_unavailable\"}");
          }
          try (PreparedStatement insert =
              connection.prepareStatement(
                  """
          INSERT INTO bookings
            (customer_user_id, property_unit_id, check_in, check_out, status, total_minor, currency, idempotency_key, payment_id, expires_at)
          VALUES (?, ?, ?, ?, 'PENDING_PAYMENT', ?, ?, ?, gen_random_uuid(), clock_timestamp() + ? * interval '1 second')
          RETURNING id::text
          """)) {
            insert.setObject(1, userId);
            insert.setObject(2, unitId);
            insert.setObject(3, checkIn);
            insert.setObject(4, checkOut);
            insert.setLong(5, price.total());
            insert.setString(6, price.currency());
            insert.setString(7, key);
            insert.setInt(8, holdSeconds);
            try (ResultSet rows = insert.executeQuery()) {
              rows.next();
              return new PostgresIdempotencyStore.Result(
                  201,
                  json(rows.getString(1), unitId.toString(), userId.toString(), "pending_payment"));
            }
          }
        });
  }

  private record Price(long total, String currency) {}

  private static @Nullable Price lockPrice(
      Connection connection, UUID unitId, LocalDate checkIn, LocalDate checkOut, long days)
      throws SQLException {
    try (PreparedStatement slots =
        connection.prepareStatement(
            """
          WITH nights AS (SELECT s.price_minor, s.currency
          FROM availability_slots s
          JOIN property_units u ON u.id = s.property_unit_id
          JOIN properties p ON p.id = u.property_id
          WHERE s.property_unit_id = ? AND s.available_on >= ? AND s.available_on < ?
            AND s.remaining_units > 0 AND u.status = 'ACTIVE' AND p.status = 'ACTIVE'
          ORDER BY s.available_on FOR UPDATE OF s)
          SELECT count(*), sum(price_minor), min(currency), max(currency) FROM nights
          HAVING sum(price_minor) BETWEEN 1 AND 9007199254740991
          """)) {
      slots.setObject(1, unitId);
      slots.setObject(2, checkIn);
      slots.setObject(3, checkOut);
      try (ResultSet rows = slots.executeQuery()) {
        return rows.next()
                && rows.getLong(1) == days
                && java.util.Objects.equals(rows.getString(3), rows.getString(4))
            ? new Price(rows.getLong(2), rows.getString(3).trim())
            : null;
      }
    }
  }

  PostgresIdempotencyStore.Result find(UUID id, UUID owner) throws SQLException {
    try (Connection connection = operations.dataSource().getConnection();
        PreparedStatement query =
            connection.prepareStatement(
                """
            SELECT id::text, property_unit_id::text, customer_user_id::text, lower(status)
            FROM bookings WHERE id = ? AND customer_user_id = ?
            """)) {
      query.setObject(1, id);
      query.setObject(2, owner);
      try (ResultSet rows = query.executeQuery()) {
        return rows.next()
            ? new PostgresIdempotencyStore.Result(
                200,
                json(rows.getString(1), rows.getString(2), rows.getString(3), rows.getString(4)))
            : new PostgresIdempotencyStore.Result(404, "{\"error\":\"booking_not_found\"}");
      }
    }
  }

  PostgresIdempotencyStore.Result cancel(UUID id, UUID owner) throws SQLException {
    var cancelled = tryCancel(id, owner);
    if (cancelled != null) {
      return cancelled;
    }
    return find(id, owner).status() == 404
        ? new PostgresIdempotencyStore.Result(404, "{\"error\":\"booking_not_found\"}")
        : new PostgresIdempotencyStore.Result(409, "{\"error\":\"booking_not_transitionable\"}");
  }

  private PostgresIdempotencyStore.@Nullable Result tryCancel(UUID id, UUID owner)
      throws SQLException {
    try (Connection connection = operations.dataSource().getConnection();
        PreparedStatement update =
            connection.prepareStatement(
                """
            UPDATE bookings SET status = 'CANCELLED',
                   updated_at = CASE WHEN status='CANCELLED' THEN updated_at ELSE clock_timestamp() END
            WHERE id = ? AND customer_user_id = ? AND status IN ('PENDING_PAYMENT', 'CONFIRMED', 'CANCELLED')
            RETURNING id::text, property_unit_id::text, customer_user_id::text, lower(status)
            """)) {
      update.setObject(1, id);
      update.setObject(2, owner);
      try (ResultSet rows = update.executeQuery()) {
        return rows.next()
            ? new PostgresIdempotencyStore.Result(
                200,
                json(rows.getString(1), rows.getString(2), rows.getString(3), rows.getString(4)))
            : null;
      }
    }
  }

  @Override
  public void apply(PaymentOutcome outcome) throws SQLException {
    // Acquire the row before reading the deadline. A competing cancel or expiry wins once.
    try (var connection = dataSource().getConnection()) {
      connection.setAutoCommit(false);
      try (var lock =
          connection.prepareStatement(
              """
          SELECT payment_id,customer_user_id,total_minor,currency,status
          FROM bookings WHERE id=? FOR UPDATE
          """)) {
        lock.setObject(1, outcome.bookingId());
        try (var rows = lock.executeQuery()) {
          applyLocked(connection, rows, outcome);
        }
        connection.commit();
      } catch (SQLException | RuntimeException failure) {
        connection.rollback();
        throw failure;
      }
    }
  }

  private static void applyLocked(Connection connection, ResultSet rows, PaymentOutcome outcome)
      throws SQLException {
    if (!rows.next() || rows.getObject(1) == null) {
      // Standalone and legacy payments have no saga.
      return;
    }
    if (!outcome.paymentId().equals(rows.getObject(1))
        || !outcome.customerId().equals(rows.getObject(2))
        || outcome.amount() != rows.getLong(3)
        || !outcome.currency().equals(rows.getString(4))) {
      throw new IllegalArgumentException("mismatched payment");
    }
    if ("PENDING_PAYMENT".equals(rows.getString(5))) {
      try (var update =
          connection.prepareStatement(
              """
                UPDATE bookings SET status=CASE WHEN expires_at<=clock_timestamp()
                  THEN 'EXPIRED' ELSE ? END, updated_at=clock_timestamp(), payment_event_id=?
                WHERE id=? AND status='PENDING_PAYMENT'
                """)) {
        update.setString(1, outcome.authorized() ? "CONFIRMED" : "CANCELLED");
        update.setObject(2, outcome.eventId());
        update.setObject(3, outcome.bookingId());
        update.executeUpdate();
      }
    }
  }

  boolean expireNext() throws SQLException {
    try (var connection = dataSource().getConnection();
        var query =
            connection.prepareStatement(
                """
            UPDATE bookings SET status='EXPIRED', updated_at=clock_timestamp()
             WHERE id=(SELECT id FROM bookings WHERE status='PENDING_PAYMENT'
              AND expires_at<=now() ORDER BY expires_at,id LIMIT 1 FOR UPDATE SKIP LOCKED)
            """)) {
      return query.executeUpdate() == 1;
    }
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
