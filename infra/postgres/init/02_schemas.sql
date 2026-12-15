\connect capstone

-- Enable pgvector extension
CREATE EXTENSION IF NOT EXISTS vector;

-- Create schemas
CREATE SCHEMA IF NOT EXISTS crm;
CREATE SCHEMA IF NOT EXISTS erp;
CREATE SCHEMA IF NOT EXISTS serving;

-- Source tables
CREATE TABLE IF NOT EXISTS crm.accounts (
    id text PRIMARY KEY,
    display_name text NOT NULL,
    region text NOT NULL,
    segment text NOT NULL CHECK (segment IN ('sme', 'mid', 'enterprise')),
    status text NOT NULL CHECK (status IN ('active', 'paused', 'pending')),
    credit_vnd bigint NOT NULL CHECK (credit_vnd >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS erp.orders (
    id text PRIMARY KEY,
    account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    amount_vnd bigint NOT NULL CHECK (amount_vnd >= 0),
    status text NOT NULL CHECK (status IN ('draft', 'confirmed', 'paid')),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS erp.credit_requests (
    id text PRIMARY KEY,
    account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    requested_vnd bigint NOT NULL CHECK (requested_vnd > 0),
    reason text NOT NULL,
    status text NOT NULL CHECK (status IN ('submitted', 'approved', 'rejected')),
    idempotency_key text UNIQUE NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- Serving table populated by lakehouse ingest
CREATE TABLE IF NOT EXISTS serving.account_features (
    account_id text PRIMARY KEY,
    display_name text,
    region text,
    segment text,
    status text,
    credit_vnd bigint,
    confirmed_orders_count bigint,
    confirmed_total_vnd bigint,
    open_credit_requests bigint,
    gold_version bigint,
    updated_at timestamptz
);

-- Indexes for common query patterns
CREATE INDEX IF NOT EXISTS idx_orders_account_id ON erp.orders(account_id);
CREATE INDEX IF NOT EXISTS idx_orders_status ON erp.orders(status);
CREATE INDEX IF NOT EXISTS idx_credit_requests_account_id ON erp.credit_requests(account_id);
CREATE INDEX IF NOT EXISTS idx_credit_requests_status ON erp.credit_requests(status);
CREATE INDEX IF NOT EXISTS idx_accounts_region ON crm.accounts(region);
CREATE INDEX IF NOT EXISTS idx_accounts_segment ON crm.accounts(segment);

-- Least-privilege grants
REVOKE ALL ON SCHEMA crm, erp, serving FROM PUBLIC;

-- cdc: SELECT on crm.* and erp.*
GRANT USAGE ON SCHEMA crm, erp TO cdc;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp TO cdc;
ALTER DEFAULT PRIVILEGES IN SCHEMA crm GRANT SELECT ON TABLES TO cdc;
ALTER DEFAULT PRIVILEGES IN SCHEMA erp GRANT SELECT ON TABLES TO cdc;

-- ingest: ALL on schema serving + tables in serving
GRANT ALL ON SCHEMA serving TO ingest;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA serving TO ingest;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT ALL PRIVILEGES ON TABLES TO ingest;

-- agent_app: SELECT on crm.*, erp.*, serving.*; INSERT only on erp.credit_requests
GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp, serving TO agent_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA crm GRANT SELECT ON TABLES TO agent_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA erp GRANT SELECT ON TABLES TO agent_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT ON TABLES TO agent_app;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA crm FROM agent_app;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA erp FROM agent_app;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA serving FROM agent_app;
GRANT INSERT ON TABLE erp.credit_requests TO agent_app;

-- Enable REPLICA IDENTITY FULL so Debezium delete events include full before values
ALTER TABLE crm.accounts REPLICA IDENTITY FULL;
ALTER TABLE erp.orders REPLICA IDENTITY FULL;
ALTER TABLE erp.credit_requests REPLICA IDENTITY FULL;

-- Create logical replication publication for Debezium
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'day28_publication') THEN
        CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;
    END IF;
END
$$;
