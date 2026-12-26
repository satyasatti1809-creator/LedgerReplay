CREATE TABLE IF NOT EXISTS transfers (
  id text PRIMARY KEY,
  refund_of text,
  cents bigint NOT NULL CHECK(cents>0),
  state text NOT NULL CHECK(state IN ('pending','posted','failed','reversed')),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CHECK (refund_of IS NULL OR refund_of <> id)
);
CREATE INDEX IF NOT EXISTS refund_idx ON transfers(refund_of);
CREATE UNIQUE INDEX IF NOT EXISTS one_full_refund ON transfers(refund_of) WHERE state='posted';
CREATE TABLE IF NOT EXISTS entries (
  transfer_id text REFERENCES transfers(id),
  account text CHECK(account IN ('customer','merchant')),
  cents bigint NOT NULL CHECK(cents<>0),
  PRIMARY KEY(transfer_id,account)
);
CREATE TABLE IF NOT EXISTS outbox (
  seq bigserial PRIMARY KEY,
  transfer_id text REFERENCES transfers(id),
  state text NOT NULL,
  sent_at timestamptz,
  UNIQUE(transfer_id,state)
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(seq) WHERE sent_at IS NULL;
CREATE TABLE IF NOT EXISTS receipts (
  seq bigint PRIMARY KEY,
  received_at timestamptz NOT NULL DEFAULT now()
);
-- One business fact per posted operation. Refunds have negative merchant deltas.
CREATE TABLE IF NOT EXISTS merchant_activity (
  transfer_id text PRIMARY KEY REFERENCES transfers(id),
  seq bigint UNIQUE NOT NULL REFERENCES receipts(seq),
  delta_cents bigint NOT NULL CHECK(delta_cents <> 0)
);
-- Upgrade existing volumes using acknowledged events only.
INSERT INTO merchant_activity(transfer_id,seq,delta_cents)
SELECT o.transfer_id,o.seq,e.cents FROM receipts r JOIN outbox o USING(seq)
JOIN entries e ON e.transfer_id=o.transfer_id AND e.account='merchant'
WHERE o.state='posted' ON CONFLICT DO NOTHING;
CREATE OR REPLACE VIEW mismatches AS
SELECT t.id FROM transfers t LEFT JOIN entries e ON t.id=e.transfer_id
GROUP BY t.id
HAVING CASE WHEN t.state IN ('posted','reversed') THEN
    count(e.account)<>2 OR sum(e.cents)<>0 OR
    max(e.cents) FILTER (WHERE e.account='merchant') <>
        CASE WHEN t.refund_of IS NULL THEN t.cents ELSE -t.cents END
  ELSE count(e.account)<>0 END
  OR (t.state='reversed') <> EXISTS (
    SELECT 1 FROM transfers r WHERE r.refund_of=t.id AND r.state='posted'
  );
