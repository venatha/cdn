package database

import log "github.com/sirupsen/logrus"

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
			is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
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
			generation INTEGER NOT NULL DEFAULT 0,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, `
		CREATE TABLE IF NOT EXISTS domain_regions (
			domain_id UUID NOT NULL REFERENCES domains (id) ON DELETE CASCADE,
			region_id UUID NOT NULL REFERENCES regions (id),
			PRIMARY KEY (domain_id, region_id)
		)`, `
		CREATE TABLE IF NOT EXISTS rules (
			id UUID PRIMARY KEY,
			domain_id UUID NOT NULL REFERENCES domains (id) ON DELETE CASCADE,
			name VARCHAR(250) NOT NULL,
			is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
			position INTEGER NOT NULL,
			config JSONB NOT NULL DEFAULT '{}'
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
			domain_id UUID NOT NULL REFERENCES domains (id) ON DELETE CASCADE,
			account_name VARCHAR(250) NOT NULL,
			paths TEXT[] NOT NULL DEFAULT '{}',
			is_soft BOOLEAN NOT NULL DEFAULT FALSE,
			is_all BOOLEAN NOT NULL DEFAULT FALSE,
			status VARCHAR(50) NOT NULL,
			created_by VARCHAR(250) NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, `
		CREATE TABLE IF NOT EXISTS audit_outbox (
			id BIGSERIAL PRIMARY KEY,
			payload BYTEA NOT NULL,
			created_at TIMESTAMP NOT NULL DEFAULT NOW()
		)`,
	}

	for _, table := range tables {
		if _, err := d.session.SQL().Exec(table); err != nil {
			return err
		}
	}
	return nil
}
