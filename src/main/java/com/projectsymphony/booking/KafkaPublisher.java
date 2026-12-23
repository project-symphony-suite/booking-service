package com.projectsymphony.booking;

import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.StringSerializer;

final class KafkaPublisher implements EventPublisher {
  private final KafkaProducer<String, String> producer;
  private final String topic;

  KafkaPublisher(String brokers, String topic) {
    this.topic = topic;
    producer =
        new KafkaProducer<>(
            Map.of(
                "bootstrap.servers",
                brokers,
                "acks",
                "all",
                "enable.idempotence",
                true,
                "max.block.ms",
                3000,
                "request.timeout.ms",
                3000,
                "delivery.timeout.ms",
                7000),
            new StringSerializer(),
            new StringSerializer());
  }

  @Override
  public void send(String key, String envelope) throws IOException, InterruptedException {
    try {
      producer.send(new ProducerRecord<>(topic, key, envelope)).get(8, TimeUnit.SECONDS);
    } catch (KafkaException | ExecutionException | TimeoutException e) {
      throw new IOException("Kafka acknowledgement unavailable", e);
    }
  }

  @Override
  public void close() {
    producer.close(Duration.ofSeconds(3));
  }
}
