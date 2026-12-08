package db

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Seed sizes the demo data set. The default (2 million orders) makes the
// sales report a few seconds of CPU on a db.m7g.large.
type Seed struct {
	Customers, Products, Orders int
}

const schema = `
CREATE TABLE IF NOT EXISTS customers (
	id         bigserial PRIMARY KEY,
	name       text NOT NULL,
	region     text NOT NULL,
	created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS products (
	id          bigserial PRIMARY KEY,
	name        text NOT NULL,
	category    text NOT NULL,
	price_cents bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS orders (
	id              bigserial PRIMARY KEY,
	customer_id     bigint NOT NULL,
	product_id      bigint NOT NULL,
	quantity        int NOT NULL,
	amount_cents    bigint NOT NULL,
	status          text NOT NULL,
	created_at      timestamptz NOT NULL DEFAULT now(),
	-- Lets a client retry a write whose outcome it does not know (the
	-- connection died during the commit) without creating it twice.
	idempotency_key text UNIQUE
);`

// indexes run on every start: a seed interrupted before them is completed
// on the next one.
const indexes = `
SET statement_timeout = 0;
CREATE INDEX IF NOT EXISTS orders_created_at ON orders (created_at);
CREATE INDEX IF NOT EXISTS orders_customer_id ON orders (customer_id);
RESET statement_timeout;`

// Migrate creates the schema and, on an empty database, the demo data. An
// advisory lock makes it safe with several API replicas starting together.
// It retries until the database answers or ctx ends: right after terraform
// apply the endpoint may not resolve yet.
func (d *DB) Migrate(ctx context.Context, seed Seed) error {
	_, err := d.Do(ctx, 30*time.Minute, func(ctx context.Context) error {
		conn, err := d.Pool.Acquire(ctx)
		if err != nil {
			return err
		}
		defer conn.Release()
		if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(4242)"); err != nil {
			return err
		}
		defer func() {
			// The lock also goes away with the session if this fails.
			uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			conn.Exec(uctx, "SELECT pg_advisory_unlock(4242)")
		}()
		return d.migrate(ctx, conn.Conn(), seed)
	})
	return err
}

func (d *DB) migrate(ctx context.Context, conn *pgx.Conn, seed Seed) error {
	if _, err := conn.Exec(ctx, schema); err != nil {
		return fmt.Errorf("create schema: %w", err)
	}
	var seeded bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM products)").Scan(&seeded); err != nil {
		return err
	}
	if !seeded {
		if err := d.seed(ctx, conn, seed); err != nil {
			return err
		}
	}
	if _, err := conn.Exec(ctx, indexes); err != nil {
		return fmt.Errorf("create indexes: %w", err)
	}
	if !seeded {
		if _, err := conn.Exec(ctx, "SET statement_timeout = 0; ANALYZE customers, products, orders; RESET statement_timeout;"); err != nil {
			return fmt.Errorf("analyze: %w", err)
		}
	}
	return nil
}

func (d *DB) seed(ctx context.Context, conn *pgx.Conn, seed Seed) error {

	d.log.Info("seeding demo data", "customers", seed.Customers, "products", seed.Products, "orders", seed.Orders)
	start := time.Now()
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	steps := []struct {
		sql  string
		args []any
	}{
		{"SET LOCAL statement_timeout = 0", nil},
		{`INSERT INTO customers (name, region)
		  SELECT 'customer-' || g, (ARRAY['north','northeast','midwest','southeast','south'])[1 + (g % 5)::int]
		  FROM generate_series(1, $1::int) g`, []any{seed.Customers}},
		{`INSERT INTO products (name, category, price_cents)
		  SELECT 'product-' || g, (ARRAY['books','games','electronics','home','sports','toys','beauty','food'])[1 + (g % 8)::int],
		         500 + (g * 7919) % 50000
		  FROM generate_series(1, $1::int) g`, []any{seed.Products}},
		{`INSERT INTO orders (customer_id, product_id, quantity, amount_cents, status, created_at)
		  SELECT c, p, q, q * (500 + (p * 7919) % 50000),
		         (ARRAY['paid','shipped','delivered','cancelled'])[1 + floor(random() * 4)::int],
		         now() - random() * interval '90 days'
		  FROM (SELECT 1 + floor(random() * $1::int)::bigint AS c,
		               1 + floor(random() * $2::int)::bigint AS p,
		               1 + floor(random() * 5)::int AS q
		        FROM generate_series(1, $3::int)) s`, []any{seed.Customers, seed.Products, seed.Orders}},
	}
	for _, s := range steps {
		if _, err := tx.Exec(ctx, s.sql, s.args...); err != nil {
			return fmt.Errorf("seed: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	d.log.Info("demo data ready", "took", time.Since(start).Round(time.Second).String())
	return nil
}
