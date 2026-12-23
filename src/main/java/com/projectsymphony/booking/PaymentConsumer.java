package com.projectsymphony.booking;

import java.io.IOException;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.logging.Logger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

/** One in-flight record. Rejoin from the last committed offset on infrastructure failure. */
final class PaymentConsumer implements AutoCloseable {
  private static final Logger LOG = Logger.getLogger(PaymentConsumer.class.getName());
  private final Thread worker;
  private final PaymentHandler handler;
  private final String brokers;
  private final String group;
  private final String topic;
  private volatile boolean stopping;

  PaymentConsumer(PaymentHandler handler, String brokers, String prefix) {
    this.handler = handler;
    this.brokers = brokers;
    this.topic = prefix + "ps.payment.v1";
    this.group = prefix + "ps.booking.v1.saga";
    worker = Thread.ofPlatform().daemon().name("payment-consumer").start(this::run);
  }

  private void run() {
    while (!stopping) {
      try {
        consume();
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        return;
      } catch (SQLException | IOException | RuntimeException unavailable) {
        if (stopping) {
          return;
        }
        LOG.warning("Payment consumer unavailable. Rejoining from committed offsets.");
        try {
          Thread.sleep(1000);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  private void consume() throws IOException, InterruptedException, SQLException {
    var config =
        Map.<String, Object>of(
            "bootstrap.servers",
            brokers,
            "group.id",
            group,
            "enable.auto.commit",
            false,
            "auto.offset.reset",
            "earliest",
            "max.poll.records",
            1,
            "allow.auto.create.topics",
            false,
            "isolation.level",
            "read_committed");
    try (var consumer =
            new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
        var dead = new KafkaPublisher(brokers, group + ".dlq")) {
      consumer.subscribe(List.of(topic));
      while (!stopping) {
        for (var record : consumer.poll(Duration.ofMillis(300))) {
          deliver(record, dead, handler);
          consumer.commitSync(
              Map.of(
                  new TopicPartition(topic, record.partition()),
                  new OffsetAndMetadata(record.offset() + 1)),
              Duration.ofSeconds(5));
        }
      }
    }
  }

  static void deliver(
      ConsumerRecord<String, String> record, EventPublisher dead, PaymentHandler handler)
      throws SQLException, IOException, InterruptedException {
    try {
      var outcome = PaymentEnvelope.decode(record.key(), record.value());
      if (outcome.isEmpty()) {
        return;
      }
      for (int attempt = 0; ; attempt++) {
        try {
          handler.apply(outcome.orElseThrow());
          return;
        } catch (SQLException failure) {
          if ("23505".equals(failure.getSQLState())) {
            throw new IllegalArgumentException("reused payment event ID", failure);
          }
          if (attempt == 2) {
            throw failure;
          }
          Thread.sleep(ThreadLocalRandom.current().nextLong(100, 201) << attempt);
        }
      }
    } catch (IllegalArgumentException invalid) {
      String source = record.topic() + ":" + record.partition() + ":" + record.offset();
      dead.send(source, "{\"source\":\"" + source + "\",\"reason\":\"invalid_payment\"}");
    }
  }

  @Override
  public void close() {
    stopping = true;
    try {
      worker.join(6000);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    }
    if (worker.isAlive()) {
      worker.interrupt();
    }
  }
}
