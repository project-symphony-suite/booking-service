package com.projectsymphony.booking;

import java.util.UUID;

record PaymentOutcome(
    UUID eventId,
    UUID bookingId,
    UUID paymentId,
    UUID customerId,
    long amount,
    String currency,
    boolean authorized) {}
