-- migrate:up
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE properties (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_user_id uuid NOT NULL,
    name text NOT NULL CHECK (length(trim(name)) > 0),
    status text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'INACTIVE')),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX properties_owner_idx ON properties (owner_user_id);

CREATE TABLE property_units (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    property_id uuid NOT NULL REFERENCES properties(id) ON DELETE RESTRICT,
    unit_code text NOT NULL,
    capacity integer NOT NULL CHECK (capacity > 0),
    status text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'INACTIVE')),
    UNIQUE (property_id, unit_code)
);

CREATE TABLE availability_slots (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    property_unit_id uuid NOT NULL REFERENCES property_units(id) ON DELETE CASCADE,
    available_on date NOT NULL,
    remaining_units integer NOT NULL CHECK (remaining_units >= 0),
    price_minor bigint NOT NULL CHECK (price_minor >= 0),
    currency char(3) NOT NULL CHECK (currency = upper(currency)),
    UNIQUE (property_unit_id, available_on)
);
CREATE INDEX availability_search_idx ON availability_slots (available_on, property_unit_id) WHERE remaining_units > 0;

CREATE TABLE bookings (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_user_id uuid NOT NULL,
    property_unit_id uuid NOT NULL REFERENCES property_units(id) ON DELETE RESTRICT,
    check_in date NOT NULL,
    check_out date NOT NULL,
    status text NOT NULL DEFAULT 'PENDING_PAYMENT' CHECK (status IN ('PENDING_PAYMENT', 'CONFIRMED', 'CANCELLED', 'EXPIRED', 'FAILED')),
    total_minor bigint NOT NULL CHECK (total_minor >= 0),
    currency char(3) NOT NULL CHECK (currency = upper(currency)),
    idempotency_key text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT bookings_dates_valid CHECK (check_out > check_in)
);
CREATE INDEX bookings_customer_idx ON bookings (customer_user_id, created_at DESC);
CREATE INDEX bookings_unit_dates_idx ON bookings (property_unit_id, check_in, check_out);

CREATE TABLE booking_guests (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    booking_id uuid NOT NULL REFERENCES bookings(id) ON DELETE CASCADE,
    display_name text NOT NULL CHECK (length(trim(display_name)) > 0),
    is_primary boolean NOT NULL DEFAULT false
);
CREATE UNIQUE INDEX booking_primary_guest_uq ON booking_guests (booking_id) WHERE is_primary;

CREATE TABLE inventory_reservations (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    booking_id uuid NOT NULL REFERENCES bookings(id) ON DELETE RESTRICT,
    availability_slot_id uuid NOT NULL REFERENCES availability_slots(id) ON DELETE RESTRICT,
    status text NOT NULL CHECK (status IN ('HELD', 'CONFIRMED', 'RELEASED', 'EXPIRED')),
    expires_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (booking_id, availability_slot_id)
);
CREATE INDEX inventory_reservations_expiry_idx ON inventory_reservations (expires_at) WHERE status = 'HELD';

CREATE TABLE booking_outbox (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_id uuid NOT NULL REFERENCES bookings(id) ON DELETE RESTRICT,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX booking_outbox_unpublished_idx ON booking_outbox (created_at) WHERE published_at IS NULL;

-- migrate:down
DROP TABLE booking_outbox;
DROP TABLE inventory_reservations;
DROP TABLE booking_guests;
DROP TABLE bookings;
DROP TABLE availability_slots;
DROP TABLE property_units;
DROP TABLE properties;
