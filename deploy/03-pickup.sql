-- Применяется и к новой установке, и к существующим данным; повторный запуск безопасен.
SELECT 'CREATE DATABASE pickup_db' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname='pickup_db') \gexec
\connect orders_db
ALTER TABLE orders ADD COLUMN IF NOT EXISTS pickup_slot_id uuid;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS product_reserved boolean NOT NULL DEFAULT false;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS pickup_reserved boolean NOT NULL DEFAULT false;

\connect pickup_db
BEGIN;
CREATE TABLE IF NOT EXISTS pickup_slots (
 id uuid PRIMARY KEY,
 start_at timestamptz NOT NULL,
 end_at timestamptz NOT NULL CHECK (end_at > start_at),
 capacity integer NOT NULL CHECK (capacity > 0 AND capacity <= 1000000),
 EXCLUDE USING gist (tstzrange(start_at,end_at,'[)') WITH &&)
);
CREATE TABLE IF NOT EXISTS pickup_reservations (
 id uuid PRIMARY KEY,
 order_id uuid NOT NULL UNIQUE,
 slot_id uuid REFERENCES pickup_slots(id),
 status varchar(20) NOT NULL CHECK (status IN ('RESERVED','REJECTED','RELEASED','COMPLETED')),
 completed_at timestamptz,
 order_confirmed boolean NOT NULL DEFAULT false,
 CHECK (status NOT IN ('RESERVED','COMPLETED') OR slot_id IS NOT NULL),
 CHECK ((status = 'COMPLETED') = (completed_at IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS pickup_reservations_active ON pickup_reservations(slot_id) WHERE status IN ('RESERVED','COMPLETED');
CREATE TABLE IF NOT EXISTS outbox (
 id bigserial PRIMARY KEY, event_id uuid UNIQUE NOT NULL, order_id uuid NOT NULL,
 payload jsonb NOT NULL, published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(id) WHERE published_at IS NULL;
COMMIT;
