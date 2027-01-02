package com.projectsymphony.booking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

final class BookingSagaIT {
  private final UUID property = UUID.randomUUID();
  private final UUID unit = UUID.randomUUID();
  private final UUID user = UUID.randomUUID();
  private final String key = UUID.randomUUID().toString();
  private final LocalDate first = LocalDate.of(2031, 1, 1);
  private final PostgresBookingRepository store =
      new PostgresBookingRepository(System.getenv("BOOKING_DATABASE_URL"), null);

  @BeforeEach
  void prepare() throws Exception {
    execute(
        "INSERT INTO properties (id,owner_user_id,name) VALUES (?,?,'Synthetic')", property, user);
    execute(
        "INSERT INTO property_units (id,property_id,unit_code,capacity) VALUES (?,?,'test',1)",
        unit,
        property);
    for (int i = 0; i < 2; i++) {
      execute(
          "INSERT INTO availability_slots(property_unit_id,available_on,remaining_units,price_minor,currency) VALUES (?,?,1,500,'USD')",
          unit,
          first.plusDays(i));
    }
  }

  @AfterEach
  void clean() throws Exception {
    try (store) {
      execute(
          "DELETE FROM booking_outbox WHERE aggregate_id IN (SELECT id FROM bookings WHERE property_unit_id=?)",
          unit);
      execute(
          "DELETE FROM inventory_reservations WHERE booking_id IN (SELECT id FROM bookings WHERE property_unit_id=?)",
          unit);
      execute("DELETE FROM bookings WHERE property_unit_id=?", unit);
      execute("DELETE FROM idempotency_records WHERE idempotency_key IN (?,?)", key, key + "other");
      execute("DELETE FROM availability_slots WHERE property_unit_id=?", unit);
      execute("DELETE FROM property_units WHERE id=?", unit);
      execute("DELETE FROM properties WHERE id=?", property);
    }
  }

  private @Nullable String execute(String sql, Object... args) throws Exception {
    try (var c = store.dataSource().getConnection();
        var q = c.prepareStatement(sql)) {
      for (int i = 0; i < args.length; i++) {
        q.setObject(i + 1, args[i]);
      }
      if (!q.execute()) {
        return null;
      }
      try (var rows = q.getResultSet()) {
        assertTrue(rows.next());
        return rows.getString(1);
      }
    }
  }

  private PostgresIdempotencyStore.Result create(String requestKey) throws Exception {
    return store.create(requestKey, unit, user, first, first.plusDays(2));
  }

  private PaymentOutcome pending(boolean approve) throws Exception {
    assertEquals(201, create(key).status());
    UUID id = UUID.fromString(execute("SELECT id FROM bookings WHERE property_unit_id=?", unit));
    UUID payment = UUID.fromString(execute("SELECT payment_id FROM bookings WHERE id=?", id));
    return new PaymentOutcome(UUID.randomUUID(), id, payment, user, 1000, "USD", approve);
  }

  private void verify(String state, String reservation, int remaining, int events)
      throws Exception {
    assertEquals(state, execute("SELECT status FROM bookings WHERE property_unit_id=?", unit));
    assertEquals(
        "2",
        execute(
            "SELECT count(*) FROM inventory_reservations r JOIN bookings b ON r.booking_id=b.id WHERE b.property_unit_id=? AND r.status=?",
            unit,
            reservation));
    assertEquals(
        "2",
        execute(
            "SELECT count(*) FROM availability_slots WHERE property_unit_id=? AND remaining_units=?",
            unit,
            remaining));
    assertEquals(
        Integer.toString(events),
        execute(
            "SELECT count(*) FROM booking_outbox o JOIN bookings b ON o.aggregate_id=b.id WHERE b.property_unit_id=?",
            unit));
  }

  @Test
  void twoWritersContendForLastRoom() throws Exception {
    try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
      var barrier = new CyclicBarrier(3);
      var a =
          workers.submit(
              () -> {
                barrier.await(5, TimeUnit.SECONDS);
                return create(key);
              });
      var replay =
          workers.submit(
              () -> {
                barrier.await(5, TimeUnit.SECONDS);
                return create(key);
              });
      var other =
          workers.submit(
              () -> {
                barrier.await(5, TimeUnit.SECONDS);
                return create(key + "other");
              });
      assertEquals(a.get(10, TimeUnit.SECONDS), replay.get(10, TimeUnit.SECONDS));
      assertEquals(
          List.of(201, 409),
          java.util.stream.Stream.of(a.get(), other.get(10, TimeUnit.SECONDS))
              .map(PostgresIdempotencyStore.Result::status)
              .sorted()
              .toList());
      verify("PENDING_PAYMENT", "HELD", 0, 1);
    }
  }

  @Test
  void failureAndExpiryNeverResurrect() throws Exception {
    var payment = pending(false);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            store.apply(
                new PaymentOutcome(
                    UUID.randomUUID(),
                    payment.bookingId(),
                    payment.paymentId(),
                    user,
                    999,
                    "USD",
                    true)));
    verify("PENDING_PAYMENT", "HELD", 0, 1);
    store.apply(payment);
    store.apply(payment);
    store.apply(
        new PaymentOutcome(
            UUID.randomUUID(), payment.bookingId(), payment.paymentId(), user, 1000, "USD", true));
    verify("CANCELLED", "RELEASED", 1, 2);
  }

  @Test
  void deadlineWinsEvenBeforeSweep() throws Exception {
    var payment = pending(true);
    execute(
        "UPDATE bookings SET expires_at=now()-interval '1 second' WHERE id=?", payment.bookingId());
    store.apply(payment);
    verify("EXPIRED", "EXPIRED", 1, 2);
    assertEquals(409, store.cancel(payment.bookingId(), user).status());
  }

  @Test
  void missingPaymentIsSwept() throws Exception {
    var payment = pending(true);
    execute(
        "UPDATE bookings SET expires_at=now()-interval '1 second' WHERE id=?", payment.bookingId());
    assertTrue(store.expireNext());
    store.apply(payment);
    verify("EXPIRED", "EXPIRED", 1, 2);
  }

  @Test
  void consumesDuplicateAndQuarantinesPoison() throws Exception {
    var payment = pending(true);
    String brokers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    String prefix = "test." + UUID.randomUUID() + ".";
    String topic = prefix + "ps.payment.v1";
    String dlq = prefix + "ps.booking.v1.saga.dlq";
    var attempts = new java.util.concurrent.atomic.AtomicInteger();
    PaymentHandler transientFailure =
        outcome -> {
          if (attempts.incrementAndGet() <= 3) {
            throw new java.sql.SQLException("Temporary database failure", "08006");
          }
          store.apply(outcome);
        };
    var topics = List.of(topic, dlq);
    try (var admin = Admin.create(Map.of("bootstrap.servers", brokers))) {
      admin
          .createTopics(topics.stream().map(t -> new NewTopic(t, 1, (short) 1)).toList())
          .all()
          .get(20, TimeUnit.SECONDS);
      try (var publisher = new KafkaPublisher(brokers, topic);
          var reader =
              new KafkaConsumer<>(
                  Map.<String, Object>of("bootstrap.servers", brokers, "enable.auto.commit", false),
                  new StringDeserializer(),
                  new StringDeserializer());
          var consumer = new PaymentConsumer(transientFailure, brokers, prefix)) {
        var parts = List.of(new TopicPartition(dlq, 0));
        reader.assign(parts);
        reader.seekToBeginning(parts);
        String envelope =
            """
            {"event_id":"%s","event_type":"payment.authorized","producer":"payment-service",
            "event_version":1,"aggregate_type":"payment","aggregate_id":"%s",
            "correlation_id":"%s","occurred_at":"2031-01-01T00:00:00Z",
            "payload":{"payment_id":"%s","booking_id":"%s","customer_user_id":"%s","amount_minor":1000,"currency":"USD"}}
            """
                .formatted(
                    payment.eventId(),
                    payment.paymentId(),
                    payment.bookingId(),
                    payment.paymentId(),
                    payment.bookingId(),
                    user);
        publisher.send(payment.paymentId().toString(), envelope);
        publisher.send(payment.paymentId().toString(), envelope);
        publisher.send(payment.paymentId().toString(), "invalid");
        var records = reader.poll(Duration.ofSeconds(25));
        assertEquals(1, records.count());
        assertEquals(5, attempts.get());
        assertTrue(records.iterator().next().value().contains(topic + ":0:2"));
        verify("CONFIRMED", "CONFIRMED", 0, 2);
        assertEquals(200, store.cancel(payment.bookingId(), user).status());
        assertEquals(200, store.cancel(payment.bookingId(), user).status());
        verify("CANCELLED", "RELEASED", 1, 3);
        assertEquals(
            "3",
            execute(
                "SELECT payload->>'revision' FROM booking_outbox WHERE aggregate_id=? AND event_type='booking.cancelled'",
                payment.bookingId()));
      } finally {
        admin.deleteTopics(topics).all().get(20, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  void invalidDateAndMismatchedPaymentCannotChangeState() throws Exception {
    for (int days : new int[] {0, 366}) {
      assertThrows(
          IllegalArgumentException.class,
          () -> store.create(key, unit, user, first, first.plusDays(days)));
    }
    var valid = pending(true);
    UUID id = valid.bookingId(), payment = valid.paymentId();
    store.apply(
        new PaymentOutcome(UUID.randomUUID(), UUID.randomUUID(), payment, user, 1000, "USD", true));
    for (var invalid :
        java.util.List.of(
            new PaymentOutcome(UUID.randomUUID(), id, UUID.randomUUID(), user, 1000, "USD", true),
            new PaymentOutcome(
                UUID.randomUUID(), id, payment, UUID.randomUUID(), 1000, "USD", true),
            new PaymentOutcome(UUID.randomUUID(), id, payment, user, 1001, "USD", true),
            new PaymentOutcome(UUID.randomUUID(), id, payment, user, 1000, "INR", true))) {
      assertThrows(IllegalArgumentException.class, () -> store.apply(invalid));
    }
    assertTrue(store.find(id, user).body().contains("pending_payment"));
    assertEquals(200, store.cancel(id, user).status());
    assertEquals(200, store.cancel(id, user).status());
  }

  @Test
  void databaseAcceptsOnlySupportedCurrencies() throws Exception {
    try (var conn = store.dataSource().getConnection();
        var ps = conn.prepareStatement("SELECT code FROM booking_currencies");
        var rows = ps.executeQuery()) {
      var codes = new java.util.HashSet<String>();
      while (rows.next()) {
        codes.add(rows.getString(1));
      }
      assertEquals(BookingCurrencies.CODES, codes);
    }
    var payment = pending(true);
    for (String code : List.of("ZZZ", "XXX", "XTS", "BGN", "usd", "123")) {
      var availability =
          assertThrows(
              java.sql.SQLException.class,
              () ->
                  execute(
                      "UPDATE availability_slots SET currency=? WHERE property_unit_id=?",
                      code,
                      unit));
      assertTrue(availability.getSQLState().startsWith("23"));
      var transaction =
          assertThrows(
              java.sql.SQLException.class,
              () ->
                  execute("UPDATE bookings SET currency=? WHERE id=?", code, payment.bookingId()));
      assertTrue(transaction.getSQLState().startsWith("23"));
    }
  }

  @Test
  void incompleteOrMixedCurrencyAvailabilityIsRejected() throws Exception {
    assertEquals(409, store.create(key, unit, user, first, first.plusDays(3)).status());
    execute(
        "UPDATE availability_slots SET currency='INR' WHERE property_unit_id=? AND available_on=?",
        unit,
        first);
    assertEquals(409, create(key + "other").status());
  }

  @Test
  void legacyBookingCannotBeChangedByASagaPayment() throws Exception {
    UUID id = UUID.randomUUID();
    execute(
        "INSERT INTO bookings(id,customer_user_id,property_unit_id,check_in,check_out,total_minor,currency,idempotency_key) VALUES (?,?,?,?,?,1000,'USD',?)",
        id,
        user,
        unit,
        first,
        first.plusDays(2),
        key);
    store.apply(
        new PaymentOutcome(UUID.randomUUID(), id, UUID.randomUUID(), user, 1000, "USD", true));
    assertEquals("PENDING_PAYMENT", execute("SELECT status FROM bookings WHERE id=?", id));
  }
}
