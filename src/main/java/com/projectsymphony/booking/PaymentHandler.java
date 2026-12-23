package com.projectsymphony.booking;

import java.sql.SQLException;

@FunctionalInterface
interface PaymentHandler {
  void apply(PaymentOutcome outcome) throws SQLException;
}
