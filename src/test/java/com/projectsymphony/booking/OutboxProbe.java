package com.projectsymphony.booking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

final class OutboxProbe {
  private OutboxProbe() {}

  static void rollback(DataSource pool, UUID id, String sql) throws Exception {
    try (var conn = pool.getConnection();
        var write = conn.prepareStatement(sql)) {
      conn.setAutoCommit(false);
      write.setObject(1, id);
      assertEquals(1, write.executeUpdate());
      try (var count =
          conn.prepareStatement("SELECT count(*) FROM booking_outbox WHERE aggregate_id=?")) {
        count.setObject(1, id);
        try (var rows = count.executeQuery()) {
          rows.next();
          assertEquals(2, rows.getInt(1));
        }
      }
      conn.rollback();
    }
  }

  static void verify(DataSource pool, UUID id, UUID correlation, String type, String next)
      throws Exception {
    String broker = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    String topic = "ps.booking.test." + UUID.randomUUID();
    try (var admin = Admin.create(Map.of("bootstrap.servers", broker))) {
      admin
          .createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
          .all()
          .get(20, TimeUnit.SECONDS);
      try (var publisher = new KafkaPublisher(broker, topic);
          var consumer =
              new KafkaConsumer<String, String>(
                  Map.of("bootstrap.servers", broker, "enable.auto.commit", false),
                  new StringDeserializer(),
                  new StringDeserializer())) {
        var partitions = List.of(new TopicPartition(topic, 0));
        consumer.assign(partitions);
        consumer.seekToBeginning(partitions);
        try (var failing =
            new OutboxRelay(
                pool,
                (key, value) -> {
                  throw new IOException("offline");
                })) {
          assertTrue(failing.publishNext(id));
          try (var conn = pool.getConnection();
              var retry =
                  conn.prepareStatement(
                      "UPDATE booking_outbox SET retry_at=now() WHERE aggregate_id=? AND attempts=1 AND published_at IS NULL")) {
            retry.setObject(1, id);
            assertEquals(1, retry.executeUpdate());
          }
        }
        try (var crash =
            new OutboxRelay(
                pool,
                (key, value) -> {
                  publisher.send(key, value);
                  throw new IllegalStateException("crashed after broker acknowledgement");
                })) {
          assertThrows(IllegalStateException.class, () -> crash.publishNext(id));
        }
        try (var recovering = new OutboxRelay(pool, publisher::send)) {
          assertTrue(recovering.publishNext(id));
          if (next != null) {
            assertTrue(recovering.publishNext(id));
          }
          assertFalse(recovering.publishNext(id));
        }
        int expected = next == null ? 2 : 3;
        var events = new java.util.ArrayList<String>();
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (events.size() < expected && System.nanoTime() < deadline) {
          for (var record : consumer.poll(Duration.ofMillis(500))) {
            assertEquals(id.toString(), record.key());
            events.add(record.value());
          }
        }
        assertEquals(expected, events.size());
        assertEquals(events.get(0), events.get(1));
        assertTrue(events.getFirst().contains(type));
        assertTrue(events.getFirst().contains(correlation.toString()));
        if (next != null) {
          assertTrue(events.getLast().contains(next));
        }
      } finally {
        admin.deleteTopics(List.of(topic)).all().get(20, TimeUnit.SECONDS);
      }
    }
  }
}
