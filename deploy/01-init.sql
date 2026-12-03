CREATE DATABASE products_db;
CREATE DATABASE orders_db;
\connect products_db
CREATE TABLE products (
 id uuid PRIMARY KEY, name varchar(200) NOT NULL, description text NOT NULL DEFAULT '',
 price_cents bigint NOT NULL CHECK (price_cents > 0), quantity integer NOT NULL CHECK (quantity >= 0),
 archived boolean NOT NULL DEFAULT false,
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE reservations (
 order_id uuid PRIMARY KEY, status text NOT NULL CHECK (status IN ('RESERVED','REJECTED','RELEASED'))
);
CREATE TABLE reservation_items (
 order_id uuid REFERENCES reservations(order_id), product_id uuid REFERENCES products(id),
 quantity integer NOT NULL CHECK (quantity > 0), PRIMARY KEY(order_id, product_id)
);
CREATE TABLE outbox (
 id bigserial PRIMARY KEY, event_id uuid UNIQUE NOT NULL, order_id uuid NOT NULL,
 payload jsonb NOT NULL, published_at timestamptz
);
CREATE INDEX outbox_pending ON outbox(id) WHERE published_at IS NULL;
\connect orders_db
CREATE TABLE orders (
 id uuid PRIMARY KEY, customer_name varchar(200) NOT NULL,
 status text NOT NULL CHECK (status IN ('PENDING','CONFIRMED','REJECTED','CANCELLED','COMPLETED')),
 total_cents bigint NOT NULL CHECK (total_cents > 0), reason text NOT NULL DEFAULT '',
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE order_items (
 order_id uuid REFERENCES orders(id), product_id uuid NOT NULL, quantity integer NOT NULL CHECK (quantity > 0),
 price_cents bigint NOT NULL CHECK (price_cents > 0), PRIMARY KEY(order_id,product_id)
);
CREATE TABLE outbox (
 id bigserial PRIMARY KEY, event_id uuid UNIQUE NOT NULL, order_id uuid NOT NULL,
 payload jsonb NOT NULL, published_at timestamptz
);
CREATE INDEX outbox_pending ON outbox(id) WHERE published_at IS NULL;
