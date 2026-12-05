-- +goose Up

-- Two demo tenants. The raw keys are public on purpose (they're in the README);
-- only their sha256 is stored, exactly as for real tenants.
--   demo-pro  → key gq_demo_pro  → high lane
--   demo-free → key gq_demo_free → low lane
INSERT INTO genqueue.tenants (name, tier, api_key_hash, rate_limit_per_min, max_in_flight)
VALUES
  ('demo-pro',  'pro',  sha256(convert_to('gq_demo_pro',  'UTF8')), 600, 50),
  ('demo-free', 'free', sha256(convert_to('gq_demo_free', 'UTF8')),  60,  5)
ON CONFLICT (name) DO NOTHING;

-- +goose Down

-- Fails (foreign key) if the demo tenants have jobs. That's intentional: rolling back
-- the seed should not silently delete job history.
DELETE FROM genqueue.tenants WHERE name IN ('demo-pro', 'demo-free');
