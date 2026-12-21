package database

import (
	log "github.com/sirupsen/logrus"
	"github.com/upper/db/v4"
)

const schemaLock = 7145

func (d *Database) CreateSchema() error {
	log.WithFields(log.Fields{
		"host":     d.config.Host,
		"database": d.config.Name,
	}).Info("Creating database schema")

	tables := []string{`
		CREATE TABLE IF NOT EXISTS regions (
			id UUID PRIMARY KEY,
			code VARCHAR(50) UNIQUE NOT NULL,
			name VARCHAR(250) NOT NULL,
			city VARCHAR(250) NOT NULL,
			country VARCHAR(2) NOT NULL,
			unicast_v4 VARCHAR(50) NOT NULL DEFAULT '',
			unicast_v6 VARCHAR(50) NOT NULL DEFAULT '',
			latitude DOUBLE PRECISION,
			longitude DOUBLE PRECISION,
			is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
			is_canary BOOLEAN NOT NULL DEFAULT FALSE,
			bgp_communities TEXT[] NOT NULL DEFAULT '{}',
			token_hash VARCHAR(64) NOT NULL DEFAULT '',
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, `
		CREATE TABLE IF NOT EXISTS anycast_prefixes (
			id UUID PRIMARY KEY,
			prefix VARCHAR(50) UNIQUE NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, `
		CREATE TABLE IF NOT EXISTS zones (
			id UUID PRIMARY KEY,
			account_name VARCHAR(250) NOT NULL,
			name VARCHAR(253) NOT NULL,
			token VARCHAR(250) NOT NULL,
			status VARCHAR(50) NOT NULL,
			verified_at TIMESTAMPTZ,
			last_checked_at TIMESTAMPTZ,
			failing_since TIMESTAMPTZ,
			last_error VARCHAR(250) NOT NULL DEFAULT '',
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			UNIQUE (account_name, name)
		)`, `
		CREATE SEQUENCE IF NOT EXISTS domain_generation`, `
		CREATE TABLE IF NOT EXISTS domains (
			id UUID PRIMARY KEY,
			account_name VARCHAR(250) NOT NULL,
			zone_id UUID NOT NULL REFERENCES zones (id),
			hostname VARCHAR(253) UNIQUE NOT NULL,
			origin_url VARCHAR(2048) NOT NULL,
			origin_host_header VARCHAR(253) NOT NULL DEFAULT '',
			origin_skip_verify BOOLEAN NOT NULL DEFAULT FALSE,
			cache_enabled BOOLEAN NOT NULL DEFAULT TRUE,
			cache_extensions TEXT[] NOT NULL DEFAULT '{}',
			cache_default_ttl INTEGER NOT NULL DEFAULT 0,
			cache_max_bytes BIGINT NOT NULL DEFAULT 0,
			cache_stale_if_error INTEGER,
			cache_stale_while_revalidate INTEGER,
			generation BIGINT NOT NULL DEFAULT nextval('domain_generation'),
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, `
		CREATE TABLE IF NOT EXISTS domain_regions (
			domain_id UUID NOT NULL REFERENCES domains (id) ON DELETE CASCADE,
			region_id UUID NOT NULL REFERENCES regions (id),
			PRIMARY KEY (domain_id, region_id)
		)`, `
		CREATE TABLE IF NOT EXISTS certificates (
			domain_id UUID PRIMARY KEY REFERENCES domains (id) ON DELETE CASCADE,
			cert_pem TEXT NOT NULL,
			key_encrypted TEXT NOT NULL,
			issuer VARCHAR(500) NOT NULL,
			sans TEXT[] NOT NULL DEFAULT '{}',
			not_after TIMESTAMPTZ NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, `
		CREATE TABLE IF NOT EXISTS purges (
			id UUID PRIMARY KEY,
			seq BIGSERIAL UNIQUE,
			domain_id UUID NOT NULL REFERENCES domains (id) ON DELETE CASCADE,
			account_name VARCHAR(250) NOT NULL,
			urls TEXT[] NOT NULL DEFAULT '{}',
			is_soft BOOLEAN NOT NULL DEFAULT FALSE,
			is_all BOOLEAN NOT NULL DEFAULT FALSE,
			config_version BIGINT,
			status VARCHAR(50) NOT NULL,
			created_by VARCHAR(250) NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			done_at TIMESTAMPTZ
		)`, `
		CREATE TABLE IF NOT EXISTS audit_outbox (
			id BIGSERIAL PRIMARY KEY,
			payload BYTEA NOT NULL,
			created_at TIMESTAMP NOT NULL DEFAULT NOW()
		)`, `
		CREATE TABLE IF NOT EXISTS config_versions (
			version BIGINT PRIMARY KEY,
			delta BYTEA NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			promoted_at TIMESTAMPTZ
		)`, `
		CREATE TABLE IF NOT EXISTS config_snapshot (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			version BIGINT NOT NULL,
			snapshot BYTEA NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, `
		CREATE TABLE IF NOT EXISTS nodes (
			region_id UUID NOT NULL REFERENCES regions (id) ON DELETE CASCADE,
			name VARCHAR(250) NOT NULL,
			applied_version BIGINT NOT NULL DEFAULT 0,
			applied_purge BIGINT NOT NULL DEFAULT 0,
			is_ready BOOLEAN NOT NULL DEFAULT FALSE,
			error TEXT NOT NULL DEFAULT '',
			first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			PRIMARY KEY (region_id, name)
		)`, `
		CREATE TABLE IF NOT EXISTS config_changes (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			counter BIGINT NOT NULL
		)`, `
		INSERT INTO config_changes (id, counter) VALUES (1, 0) ON CONFLICT DO NOTHING`, `
		CREATE TABLE IF NOT EXISTS rollout_state (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			promoted_version BIGINT NOT NULL DEFAULT 0,
			is_halted BOOLEAN NOT NULL DEFAULT FALSE,
			is_rolled_back BOOLEAN NOT NULL DEFAULT FALSE,
			reason VARCHAR(250) NOT NULL DEFAULT '',
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, `
		INSERT INTO rollout_state (id) VALUES (1) ON CONFLICT DO NOTHING`, `
		CREATE OR REPLACE FUNCTION config_changed() RETURNS trigger AS $$
		BEGIN
			UPDATE config_changes SET counter = counter + 1 WHERE id = 1;
			RETURN NULL;
		END
		$$ LANGUAGE plpgsql`, `
		CREATE OR REPLACE TRIGGER domains_config_changed AFTER INSERT OR UPDATE OR DELETE ON domains
		FOR EACH STATEMENT EXECUTE FUNCTION config_changed()`, `
		CREATE OR REPLACE TRIGGER domain_regions_config_changed AFTER INSERT OR UPDATE OR DELETE ON domain_regions
		FOR EACH STATEMENT EXECUTE FUNCTION config_changed()`, `
		CREATE OR REPLACE TRIGGER certificates_config_changed AFTER INSERT OR UPDATE OR DELETE ON certificates
		FOR EACH STATEMENT EXECUTE FUNCTION config_changed()`, `
		CREATE OR REPLACE TRIGGER regions_config_changed AFTER INSERT OR UPDATE OR DELETE ON regions
		FOR EACH STATEMENT EXECUTE FUNCTION config_changed()`, `
		CREATE OR REPLACE TRIGGER anycast_prefixes_config_changed AFTER INSERT OR UPDATE OR DELETE ON anycast_prefixes
		FOR EACH STATEMENT EXECUTE FUNCTION config_changed()`, `
		CREATE OR REPLACE TRIGGER zones_config_changed AFTER UPDATE OF status ON zones
		FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status) EXECUTE FUNCTION config_changed()`, `
		CREATE OR REPLACE FUNCTION zone_serving() RETURNS trigger AS $$
		BEGIN
			UPDATE domains SET generation = nextval('domain_generation') WHERE zone_id = NEW.id;
			RETURN NULL;
		END
		$$ LANGUAGE plpgsql`, `
		CREATE OR REPLACE TRIGGER zones_serving AFTER UPDATE OF status ON zones
		FOR EACH ROW WHEN (OLD.status NOT IN ('verified', 'failing') AND NEW.status IN ('verified', 'failing'))
		EXECUTE FUNCTION zone_serving()`,
	}

	return d.session.Tx(func(sess db.Session) error {
		if _, err := sess.SQL().Exec(`SELECT pg_advisory_xact_lock(?)`, schemaLock); err != nil {
			return err
		}
		for _, table := range tables {
			if _, err := sess.SQL().Exec(table); err != nil {
				return err
			}
		}
		return nil
	})
}
