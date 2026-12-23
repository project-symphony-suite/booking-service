package com.projectsymphony.booking;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.logging.Logger;

public final class Main {
  private static final Logger LOG = Logger.getLogger(Main.class.getName());
  private static final ConcurrentHashMap<String, Booking> BOOKINGS = new ConcurrentHashMap<>();

  private record Booking(String id, String listingId, String userId, String status) {
    Booking withStatus(String next) {
      return new Booking(id, listingId, userId, next);
    }

    String json() {
      return "{\"id\":\""
          + id
          + "\",\"listingId\":\""
          + listingId
          + "\",\"userId\":\""
          + userId
          + "\",\"status\":\""
          + status
          + "\"}";
    }
  }

  private Main() {}

  public static void main(String[] args) throws IOException {
    Config config = Config.fromEnvironment();
    String databaseUrl = System.getenv("BOOKING_DATABASE_URL");
    PostgresBookingRepository repository =
        databaseUrl == null || databaseUrl.isBlank()
            ? null
            : new PostgresBookingRepository(
                databaseUrl,
                System.getenv("REDIS_URL"),
                Integer.parseInt(System.getenv().getOrDefault("BOOKING_HOLD_SECONDS", "900")));
    String brokers = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
    String prefix = System.getenv().getOrDefault("SAGA_TOPIC_PREFIX", "");
    if (!prefix.matches("[a-zA-Z0-9._-]{0,100}")) {
      throw new IllegalArgumentException("Invalid SAGA_TOPIC_PREFIX");
    }
    var relay =
        OutboxRelay.start(repository == null ? null : repository.dataSource(), brokers, prefix);
    var expiry = Executors.newSingleThreadScheduledExecutor();
    if (repository != null) {
      expiry.scheduleWithFixedDelay(
          () -> {
            try {
              for (int i = 0; i < 100 && !Thread.currentThread().isInterrupted(); i++) {
                if (!repository.expireNext()) {
                  break;
                }
              }
            } catch (SQLException | RuntimeException failure) {
              LOG.warning("Booking expiration failed. Retrying on next sweep.");
            }
          },
          0,
          1,
          java.util.concurrent.TimeUnit.SECONDS);
    }
    var payments = relay == null ? null : new PaymentConsumer(repository, brokers, prefix);
    HttpServer server = start(config, repository);
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  server.stop(1);
                  expiry.shutdownNow();
                  if (payments != null) {
                    payments.close();
                  }
                  if (relay != null) {
                    relay.close();
                  }
                  if (repository != null) {
                    repository.close();
                  }
                }));
    LOG.info("booking service started");
  }

  static HttpServer start(Config config) throws IOException {
    return start(config, null);
  }

  static HttpServer start(Config config, PostgresBookingRepository repository) throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress(config.port()), 0);
    server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    server.createContext("/health", exchange -> respond(exchange, 200, "{\"status\":\"ok\"}"));
    server.createContext(
        "/ready",
        exchange -> {
          boolean ready = repository == null || repository.ready();
          respond(
              exchange,
              ready ? 200 : 503,
              ready ? "{\"status\":\"ready\"}" : "{\"status\":\"unavailable\"}");
        });
    server.createContext(
        "/metrics",
        exchange ->
            respond(exchange, 200, "# TYPE booking_service_up gauge\nbooking_service_up 1\n"));
    server.createContext(
        "/v1/bookings",
        exchange -> {
          String path = exchange.getRequestURI().getPath();
          if (path.equals("/v1/bookings") && exchange.getRequestMethod().equals("POST")) {
            String body =
                new String(readBounded(exchange.getRequestBody()), StandardCharsets.UTF_8);
            String listingId = jsonString(body, "listingId"), userId = jsonString(body, "userId");
            if (listingId == null
                || listingId.isBlank()
                || listingId.length() > 100
                || userId == null
                || userId.isBlank()
                || userId.length() > 100) {
              respond(exchange, 400, "{\"error\":\"invalid_booking\"}");
              return;
            }
            if (repository != null) {
              try {
                String key = exchange.getRequestHeaders().getFirst("Idempotency-Key");
                String checkIn = jsonString(body, "checkIn");
                String checkOut = jsonString(body, "checkOut");
                if (checkIn == null || checkOut == null) {
                  respond(exchange, 400, "{\"error\":\"invalid_booking\"}");
                  return;
                }
                var result =
                    repository.create(
                        key,
                        UUID.fromString(listingId),
                        UUID.fromString(userId),
                        LocalDate.parse(checkIn),
                        LocalDate.parse(checkOut));
                respond(exchange, result.status(), result.body());
              } catch (PostgresIdempotencyStore.Conflict exception) {
                respond(exchange, 409, "{\"error\":\"idempotency_conflict\"}");
              } catch (IllegalArgumentException | DateTimeException exception) {
                respond(exchange, 400, "{\"error\":\"invalid_booking\"}");
              } catch (SQLException exception) {
                respond(exchange, 503, "{\"error\":\"booking_store_unavailable\"}");
              }
              return;
            }
            Booking booking =
                new Booking(UUID.randomUUID().toString(), listingId, userId, "confirmed");
            BOOKINGS.put(booking.id(), booking);
            respond(exchange, 201, booking.json());
            return;
          }
          if (!path.equals("/v1/bookings")) {
            String tail = path.substring("/v1/bookings/".length());
            boolean cancel = tail.endsWith("/cancel");
            String id = cancel ? tail.substring(0, tail.length() - 7) : tail;
            if (repository != null) {
              try {
                UUID bookingId = UUID.fromString(id);
                if ((cancel && exchange.getRequestMethod().equals("POST"))
                    || (!cancel && exchange.getRequestMethod().equals("GET"))) {
                  var result = cancel ? repository.cancel(bookingId) : repository.find(bookingId);
                  respond(exchange, result.status(), result.body());
                } else {
                  respond(exchange, 405, "{\"error\":\"method_not_allowed\"}");
                }
              } catch (IllegalArgumentException exception) {
                respond(exchange, 404, "{\"error\":\"booking_not_found\"}");
              } catch (SQLException exception) {
                respond(exchange, 503, "{\"error\":\"booking_store_unavailable\"}");
              }
              return;
            }
            Booking booking = BOOKINGS.get(id);
            if (booking == null) {
              respond(exchange, 404, "{\"error\":\"booking_not_found\"}");
              return;
            }
            if (cancel && exchange.getRequestMethod().equals("POST")) {
              Booking updated = booking.withStatus("cancelled");
              BOOKINGS.put(id, updated);
              respond(exchange, 200, updated.json());
              return;
            }
            if (!cancel && exchange.getRequestMethod().equals("GET")) {
              respond(exchange, 200, booking.json());
              return;
            }
          }
          respond(exchange, 405, "{\"error\":\"method_not_allowed\"}");
        });
    server.createContext(
        "/v1/listings/",
        exchange -> {
          String path = exchange.getRequestURI().getPath();
          if (exchange.getRequestMethod().equals("GET") && path.endsWith("/availability")) {
            respond(exchange, 200, "{\"available\":true}");
            return;
          }
          respond(exchange, 404, "{\"error\":\"listing_not_found\"}");
        });
    server.start();
    return server;
  }

  private static byte[] readBounded(InputStream input) throws IOException {
    byte[] bytes = input.readNBytes(8193);
    if (bytes.length > 8192) {
      throw new IOException("request body too large");
    }
    return bytes;
  }

  private static String jsonString(String body, String key) {
    var matcher =
        java.util.regex.Pattern.compile("\\\"" + key + "\\\"\\s*:\\s*\\\"([^\\\"\\\\]*)\\\"")
            .matcher(body);
    return matcher.find() ? matcher.group(1) : null;
  }

  private static void respond(HttpExchange exchange, int status, String body) throws IOException {
    String requestId = exchange.getRequestHeaders().getFirst("X-Request-ID");
    if (requestId == null || !requestId.matches("[A-Za-z0-9._-]{1,128}")) {
      requestId = UUID.randomUUID().toString();
    }
    final String responseRequestId = requestId;
    exchange.getResponseHeaders().set("X-Request-ID", responseRequestId);
    exchange
        .getResponseHeaders()
        .set(
            "Content-Type",
            exchange.getRequestURI().getPath().equals("/metrics")
                ? "text/plain; version=0.0.4; charset=utf-8"
                : "application/json; charset=utf-8");
    byte[] bytes = (body + "\n").getBytes(StandardCharsets.UTF_8);
    exchange.sendResponseHeaders(status, bytes.length);
    try (var output = exchange.getResponseBody()) {
      output.write(bytes);
    }
    LOG.info(
        "{\"timestamp\":\""
            + Instant.now()
            + "\",\"request_id\":\""
            + responseRequestId
            + "\",\"path\":\""
            + exchange.getRequestURI().getPath()
            + "\",\"status\":"
            + status
            + "}");
  }
}
