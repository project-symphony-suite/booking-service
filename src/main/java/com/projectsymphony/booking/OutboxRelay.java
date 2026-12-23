package com.projectsymphony.booking;

import java.io.IOException;
import java.sql.SQLException;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;

/** Lock one pending row until acknowledgement. Each aggregate has only one eligible head. */
final class OutboxRelay implements AutoCloseable {
  private static final Logger LOG = Logger.getLogger(OutboxRelay.class.getName());
  private static final String SELECT =
      """
 SELECT id, aggregate_id, attempts, jsonb_build_object(
   'event_id', id, 'event_type', event_type, 'event_version', 1,
   'occurred_at', to_char(created_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
   'producer','booking-service','aggregate_type','booking','aggregate_id',aggregate_id,
   'correlation_id', payload->>'booking_id','payload',payload)::text
 FROM booking_outbox o
 WHERE published_at IS NULL AND retry_at <= now()
   AND (CAST(? AS uuid) IS NULL OR aggregate_id = ?)
   AND NOT EXISTS (
     SELECT 1 FROM booking_outbox prior WHERE prior.aggregate_id=o.aggregate_id
       AND prior.published_at IS NULL AND prior.sequence_no<o.sequence_no)
 ORDER BY sequence_no LIMIT 1 FOR UPDATE SKIP LOCKED
 """;
  private final EventPublisher publisher;
  private final DataSource pool;
  private final Thread worker;

  OutboxRelay(DataSource pool, EventPublisher publisher) {
    this.publisher = publisher;
    this.pool = pool;
    worker = Thread.ofPlatform().daemon().name("booking-outbox").unstarted(this::run);
  }

  static @Nullable OutboxRelay start(
      @Nullable DataSource pool, @Nullable String brokers, String prefix) {
    if (brokers == null || brokers.isBlank()) {
      return null;
    }
    if (pool == null) {
      throw new IllegalArgumentException("Kafka requires PostgreSQL");
    }
    var relay = new OutboxRelay(pool, new KafkaPublisher(brokers, prefix + "ps.booking.v1"));
    relay.worker.start();
    return relay;
  }

  private void run() {
    while (!Thread.currentThread().isInterrupted()) {
      try {
        if (!publishNext(null)) {
          Thread.sleep(250);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      } catch (SQLException | RuntimeException e) {
        LOG.warning("Outbox unavailable. Retrying in one second.");
        try {
          Thread.sleep(1000);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    }
  }

  boolean publishNext(@Nullable UUID aggregate) throws SQLException, InterruptedException {
    try (var conn = pool.getConnection()) {
      conn.setAutoCommit(false);
      try {
        return publishLocked(conn, aggregate);
      } catch (SQLException | RuntimeException | InterruptedException e) {
        conn.rollback();
        throw e;
      }
    }
  }

  private boolean publishLocked(java.sql.Connection conn, @Nullable UUID aggregate)
      throws SQLException, InterruptedException {
    try (var select = conn.prepareStatement(SELECT)) {
      select.setObject(1, aggregate);
      select.setObject(2, aggregate);
      try (var rows = select.executeQuery()) {
        return publishRow(conn, rows);
      }
    }
  }

  private boolean publishRow(java.sql.Connection conn, java.sql.ResultSet rows)
      throws SQLException, InterruptedException {
    if (!rows.next()) {
      conn.rollback();
      return false;
    }
    UUID id = rows.getObject(1, UUID.class);
    try {
      publisher.send(rows.getString(2), rows.getString(4));
      try (var ack =
          conn.prepareStatement(
              "UPDATE booking_outbox SET published_at=clock_timestamp() WHERE id=?")) {
        ack.setObject(1, id);
        ack.executeUpdate();
      }
    } catch (IOException failure) {
      int attempts = rows.getInt(3);
      long delay = ThreadLocalRandom.current().nextLong(500, 1001) * (1L << Math.min(6, attempts));
      try (var retry =
          conn.prepareStatement(
              "UPDATE booking_outbox SET attempts=attempts+1, retry_at=clock_timestamp()+? * interval '1 millisecond' WHERE id=?")) {
        retry.setLong(1, delay);
        retry.setObject(2, id);
        retry.executeUpdate();
      }
      LOG.warning("Outbox send failed for event " + id + " retry in " + delay + " ms");
    }
    conn.commit();
    return true;
  }

  @Override
  public void close() {
    worker.interrupt();
    try {
      worker.join(12000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    publisher.close();
  }
}
