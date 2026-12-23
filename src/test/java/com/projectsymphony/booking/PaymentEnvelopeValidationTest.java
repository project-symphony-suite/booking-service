package com.projectsymphony.booking;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

final class PaymentEnvelopeValidationTest {
  private static final UUID ID = UUID.randomUUID();
  private static final String KEY = ID.toString();

  static JsonObject event() {
    return JsonParser.parseString(
            """
        {"event_id":"%s","event_type":"payment.authorized","event_version":1,
         "producer":"payment-service","aggregate_type":"payment","aggregate_id":"%s",
         "occurred_at":"2030-01-01T00:00:00Z","correlation_id":"%s",
         "payload":{"booking_id":"%3$s","payment_id":"%2$s","amount_minor":1,
         "currency":"USD","customer_user_id":"%4$s"}}
        """
                .formatted(UUID.randomUUID(), ID, UUID.randomUUID(), UUID.randomUUID()))
        .getAsJsonObject();
  }

  private static void reject(String raw) {
    assertThrows(IllegalArgumentException.class, () -> PaymentEnvelope.decode(KEY, raw));
  }

  @Test
  void rejectsMalformedWireData() {
    for (String raw : List.of("", "null", "{", " ".repeat(65537))) {
      reject(raw);
    }
    var original = event();
    original.addProperty("causation_id", KEY);
    assertTrue(PaymentEnvelope.decode(KEY, original.toString()).orElseThrow().authorized());
    for (String name : original.keySet()) {
      var copy = original.deepCopy();
      copy.add(name, JsonParser.parseString("null"));
      reject(copy.toString());
      copy.remove(name);
      if (!name.equals("causation_id")) {
        reject(copy.toString());
      }
    }
    for (String name :
        List.of("producer", "aggregate_type", "occurred_at", "event_type", "causation_id")) {
      var copy = original.deepCopy();
      copy.addProperty(name, "invalid");
      reject(copy.toString());
    }
    original.addProperty("event_id", "1-1-1-1-1");
    reject(original.toString());
    original.addProperty("event_id", 42);
    reject(original.toString());
  }

  @Test
  void rejectsInvalidAmountsAndMismatchedIdentifiers() {
    var original = event();
    for (String amount : List.of("null", "0", "-1", "1.5", "9007199254740992", "\"2\"")) {
      var copy = original.deepCopy();
      copy.getAsJsonObject("payload").add("amount_minor", JsonParser.parseString(amount));
      reject(copy.toString());
    }
    original.getAsJsonObject("payload").addProperty("currency", "usd");
    reject(original.toString());
    var mismatch = event();
    mismatch.getAsJsonObject("payload").addProperty("payment_id", UUID.randomUUID().toString());
    reject(mismatch.toString());
  }

  @Test
  void validatesCurrencyAndAggregateIdentity() {
    var json = event();
    for (String code : List.of("ZZZ", "XXX", "XTS", "BGN", "123", "usd")) {
      json.getAsJsonObject("payload").addProperty("currency", code);
      reject(json.toString());
    }
    json.getAsJsonObject("payload").addProperty("currency", "JPY");
    assertTrue(PaymentEnvelope.decode(KEY, json.toString()).isPresent());
    json.addProperty("aggregate_id", UUID.randomUUID().toString());
    reject(json.toString());
  }

  @Test
  void transientAndPermanentPaymentFailuresHaveDifferentDeliverySemantics() throws Exception {
    var payload = event();
    var record =
        new org.apache.kafka.clients.consumer.ConsumerRecord<>(
            "payments", 1, 7L, KEY, payload.toString());
    var attempts = new java.util.concurrent.atomic.AtomicInteger();
    var dead = new java.util.ArrayList<String>();
    EventPublisher publisher = (key, body) -> dead.add(key);
    assertThrows(
        java.sql.SQLException.class,
        () ->
            PaymentConsumer.deliver(
                record,
                publisher,
                outcome -> {
                  attempts.incrementAndGet();
                  throw new java.sql.SQLException("retry", "08001");
                }));
    org.junit.jupiter.api.Assertions.assertEquals(3, attempts.get());
    assertTrue(dead.isEmpty());
    PaymentConsumer.deliver(
        record,
        publisher,
        outcome -> {
          throw new java.sql.SQLException("duplicate", "23505");
        });
    org.junit.jupiter.api.Assertions.assertEquals(List.of("payments:1:7"), dead);
    payload.addProperty("event_type", "payment.voided");
    var ignored =
        new org.apache.kafka.clients.consumer.ConsumerRecord<>(
            "payments", 1, 8L, KEY, payload.toString());
    PaymentConsumer.deliver(
        ignored,
        publisher,
        outcome -> {
          throw new AssertionError("unexpected void");
        });
    org.junit.jupiter.api.Assertions.assertEquals(1, dead.size());
  }
}
