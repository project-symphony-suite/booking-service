-- migrate:up
ALTER TABLE booking_outbox
    ADD COLUMN sequence_no bigint GENERATED ALWAYS AS IDENTITY,
    ADD COLUMN attempts integer NOT NULL DEFAULT 0,
    ADD COLUMN retry_at timestamptz NOT NULL DEFAULT now();
CREATE INDEX booking_pending_order ON booking_outbox (aggregate_id, sequence_no)
    WHERE published_at IS NULL;

-- The transition and its fact share one PostgreSQL transaction, even for non-HTTP writers.
CREATE FUNCTION enqueue_booking_event() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    kind text;
BEGIN
    IF TG_OP = 'INSERT' THEN
        kind := 'booking.created';
    ELSIF NEW.status = 'CANCELLED' AND OLD.status <> NEW.status THEN
        kind := 'booking.cancelled';
    ELSE
        RETURN NEW;
    END IF;
    INSERT INTO booking_outbox (aggregate_id, event_type, payload)
    VALUES (NEW.id, kind, jsonb_build_object(
        'customer_user_id', NEW.customer_user_id, 'booking_id', NEW.id, 'property_unit_id', NEW.property_unit_id,
        'revision', CASE WHEN TG_OP = 'INSERT' THEN 1 ELSE 2 END));
    RETURN NEW;
END;
$$;
CREATE TRIGGER record_booking_event AFTER INSERT OR UPDATE OF status ON bookings
    FOR EACH ROW EXECUTE FUNCTION enqueue_booking_event();

-- migrate:down
DROP TRIGGER record_booking_event ON bookings;
DROP FUNCTION enqueue_booking_event();
DROP INDEX booking_pending_order;
ALTER TABLE booking_outbox DROP COLUMN sequence_no, DROP COLUMN attempts, DROP COLUMN retry_at;
