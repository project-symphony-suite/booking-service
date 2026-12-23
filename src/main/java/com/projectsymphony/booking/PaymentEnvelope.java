package com.projectsymphony.booking;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.Strictness;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/** Map the payment-service wire contract to the narrow Booking port. */
final class PaymentEnvelope {
  private static final Gson JSON = new GsonBuilder().setStrictness(Strictness.STRICT).create();

  private PaymentEnvelope() {}

  static Optional<PaymentOutcome> decode(String key, String value) {
    require(value != null && value.length() <= 65536);
    try {
      JsonObject event = JSON.fromJson(value, JsonObject.class);
      if (event == null) {
        throw new IllegalArgumentException("missing event");
      }
      require(integer(event, "event_version") == 1);
      require(
          "payment-service".equals(text(event, "producer"))
              && "payment".equals(text(event, "aggregate_type")));
      UUID id = uuid(event, "event_id");
      if (event.has("causation_id")) {
        uuid(event, "causation_id");
      }
      String time = text(event, "occurred_at");
      require(time.endsWith("Z"));
      Instant.parse(time);
      require(event.has("payload") && event.get("payload").isJsonObject());
      JsonObject payload = event.getAsJsonObject("payload");
      UUID booking = uuid(payload, "booking_id");
      UUID payment = uuid(payload, "payment_id");
      require(
          payment.toString().equals(key)
              && payment.equals(uuid(event, "aggregate_id"))
              && booking.equals(uuid(event, "correlation_id")));
      String kind = text(event, "event_type");
      if (kind.equals("payment.voided")) {
        return Optional.empty();
      }
      require(kind.equals("payment.authorized") || kind.equals("payment.failed"));
      long amount = integer(payload, "amount_minor");
      String currency = text(payload, "currency");
      require(
          amount > 0 && amount <= 9007199254740991L && BookingCurrencies.CODES.contains(currency));
      return Optional.of(
          new PaymentOutcome(
              id,
              booking,
              payment,
              uuid(payload, "customer_user_id"),
              amount,
              currency,
              kind.equals("payment.authorized")));
    } catch (JsonParseException | DateTimeException malformed) {
      throw new IllegalArgumentException("invalid payment", malformed);
    }
  }

  private static String text(JsonObject obj, String name) {
    var field = obj.get(name);
    if (field == null) {
      throw new IllegalArgumentException("missing field");
    }
    require(field.isJsonPrimitive() && field.getAsJsonPrimitive().isString());
    return field.getAsString();
  }

  private static UUID uuid(JsonObject obj, String name) {
    String value = text(obj, name);
    UUID id = UUID.fromString(value);
    require(id.toString().equalsIgnoreCase(value));
    return id;
  }

  private static long integer(JsonObject obj, String name) {
    var field = obj.get(name);
    if (field == null) {
      throw new IllegalArgumentException("missing field");
    }
    require(field.isJsonPrimitive() && field.getAsJsonPrimitive().isNumber());
    require(field.getAsString().matches("[0-9]{1,16}"));
    return Long.parseLong(field.getAsString());
  }

  private static void require(boolean valid) {
    if (!valid) {
      throw new IllegalArgumentException("invalid payment");
    }
  }
}
