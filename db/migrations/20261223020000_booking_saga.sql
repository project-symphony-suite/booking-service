-- migrate:up
-- Existing rows have neither a hold nor an expected authorization. Keep them out of the saga.
ALTER TABLE bookings
    ADD COLUMN payment_id uuid,
    ADD COLUMN expires_at timestamptz,
    ADD COLUMN payment_event_id uuid,
    ADD CONSTRAINT bookings_payment_pair CHECK ((payment_id IS NULL) = (expires_at IS NULL)),
    ADD CONSTRAINT bookings_payment_price CHECK (payment_id IS NULL OR
        (total_minor BETWEEN 1 AND 9007199254740991 AND currency ~ '^[A-Z]{3}$')),
    ADD CONSTRAINT bookings_payment_uq UNIQUE (payment_id),
    ADD CONSTRAINT bookings_payment_event_uq UNIQUE (payment_event_id);
CREATE INDEX bookings_due_idx ON bookings (expires_at, id)
    WHERE status = 'PENDING_PAYMENT' AND expires_at IS NOT NULL;

-- Phase 5 writers keep their old event format until they are drained.
DROP TRIGGER record_booking_event ON bookings;
CREATE TRIGGER record_booking_event AFTER INSERT OR UPDATE OF status ON bookings
    FOR EACH ROW WHEN (NEW.payment_id IS NULL) EXECUTE FUNCTION enqueue_booking_event();

CREATE FUNCTION apply_booking_saga() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    kind text;
    revision integer := 2;
    changed integer;
    extra jsonb := '{}'::jsonb;
BEGIN
    IF TG_OP = 'INSERT' THEN
        kind := 'booking.created';
        revision := 1;
        extra := jsonb_build_object('amount_minor', NEW.total_minor, 'currency', NEW.currency,
            'expires_at', to_char(NEW.expires_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'));
        -- The request has locked all nights in date order before quoting the price.
        INSERT INTO inventory_reservations (booking_id, availability_slot_id, status, expires_at)
            SELECT NEW.id, id, 'HELD', NEW.expires_at FROM availability_slots
            WHERE property_unit_id = NEW.property_unit_id
              AND available_on >= NEW.check_in AND available_on < NEW.check_out;
        UPDATE availability_slots SET remaining_units = remaining_units - 1
            WHERE id IN (SELECT availability_slot_id FROM inventory_reservations WHERE booking_id = NEW.id)
              AND remaining_units > 0;
    ELSIF OLD.status = NEW.status THEN
        RETURN NEW;
    ELSIF NEW.status = 'CONFIRMED' AND OLD.status = 'PENDING_PAYMENT' THEN
        kind := 'booking.confirmed';
        UPDATE inventory_reservations SET status = 'CONFIRMED', expires_at = NULL
            WHERE booking_id = NEW.id AND status = 'HELD';
    ELSIF (NEW.status IN ('EXPIRED', 'CANCELLED') AND OLD.status = 'PENDING_PAYMENT')
          OR (NEW.status = 'CANCELLED' AND OLD.status = 'CONFIRMED') THEN
        kind := CASE WHEN NEW.status = 'EXPIRED' THEN 'booking.expired' ELSE 'booking.cancelled' END;
        IF OLD.status = 'CONFIRMED' THEN
            revision := 3;
        END IF;
        -- Use the creation lock order for overlapping multi-night cancellations.
        PERFORM s.id FROM availability_slots s
            JOIN inventory_reservations r ON r.availability_slot_id = s.id
            WHERE r.booking_id = NEW.id ORDER BY s.available_on FOR UPDATE OF s;
        WITH released AS (
            UPDATE inventory_reservations
               SET status = CASE WHEN NEW.status = 'EXPIRED' THEN 'EXPIRED' ELSE 'RELEASED' END
             WHERE booking_id = NEW.id AND status IN ('HELD', 'CONFIRMED')
             RETURNING availability_slot_id
        )
        UPDATE availability_slots SET remaining_units = remaining_units + 1
            WHERE id IN (SELECT availability_slot_id FROM released);
    ELSE
        RAISE EXCEPTION 'Invalid booking status transition';
    END IF;
    GET DIAGNOSTICS changed = ROW_COUNT;
    IF changed <> NEW.check_out - NEW.check_in THEN
        RAISE EXCEPTION 'Incomplete inventory transition';
    END IF;
    INSERT INTO booking_outbox (aggregate_id, event_type, payload)
        VALUES (NEW.id, kind, jsonb_build_object(
            'booking_id', NEW.id, 'customer_user_id', NEW.customer_user_id,
            'property_unit_id', NEW.property_unit_id, 'payment_id', NEW.payment_id,
            'revision', revision) || extra);
    RETURN NEW;
END;
$$;
CREATE TRIGGER record_booking_saga AFTER INSERT OR UPDATE OF status ON bookings
    FOR EACH ROW WHEN (NEW.payment_id IS NOT NULL) EXECUTE FUNCTION apply_booking_saga();

-- migrate:down
-- Only isolated, empty saga databases may revert. Shared deployments roll forward.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM bookings WHERE payment_id IS NOT NULL) THEN
        RAISE EXCEPTION 'Cannot remove saga state from existing bookings';
    END IF;
END;
$$;
DROP TRIGGER record_booking_saga ON bookings;
DROP FUNCTION apply_booking_saga();
DROP TRIGGER record_booking_event ON bookings;
CREATE TRIGGER record_booking_event AFTER INSERT OR UPDATE OF status ON bookings
    FOR EACH ROW EXECUTE FUNCTION enqueue_booking_event();
DROP INDEX bookings_due_idx;
ALTER TABLE bookings DROP COLUMN payment_event_id, DROP COLUMN payment_id, DROP COLUMN expires_at;
