package com.projectsymphony.booking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;
import org.junit.jupiter.api.Test;

final class PaymentEnvelopeTest {
  private static final String PAYMENT = UUID.randomUUID().toString();
  private static final String BOOKING = UUID.randomUUID().toString();
  private static final String EVENT =
      """
    {"event_id":"%s","event_type":"payment.failed","producer":"payment-service",
     "aggregate_type":"payment","event_version":1,"occurred_at":"2030-01-01T00:00:00Z",
     "aggregate_id":"%s","correlation_id":"%s","future_field":true,
     "payload":{"payment_id":"%s","booking_id":"%s","customer_user_id":"%s",
                "amount_minor":1234,"currency":"USD"}}
    """
          .formatted(UUID.randomUUID(), PAYMENT, BOOKING, PAYMENT, BOOKING, UUID.randomUUID());

  @Test
  void mapsDeclineAndIgnoresVoids() {
    var outcome = PaymentEnvelope.decode(PAYMENT, EVENT).orElseThrow();
    assertEquals(UUID.fromString(BOOKING), outcome.bookingId());
    assertEquals(false, outcome.authorized());
    assertTrue(
        PaymentEnvelope.decode(PAYMENT, EVENT.replace("payment.failed", "payment.voided"))
            .isEmpty());
  }

  @Test
  void rejectsInvalidEnvelopes() {
    assertThrows(IllegalArgumentException.class, () -> PaymentEnvelope.decode(BOOKING, EVENT));
    for (String value :
        new String[] {
          null,
          "{}",
          EVENT.replaceFirst(BOOKING, PAYMENT),
          EVENT.replace("USD", "usd"),
          EVENT.replace(":1234", ":\"1234\""),
          EVENT.replace(":1234", ":0"),
          EVENT.replace("payment.failed", "payment.invalid"),
          EVENT.replace("2030-01", "2030-13"),
          EVENT.replace("event_version\":1", "event_version\":2")
        }) {
      assertThrows(IllegalArgumentException.class, () -> PaymentEnvelope.decode(PAYMENT, value));
    }
  }
}
