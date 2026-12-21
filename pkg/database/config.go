package database

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/upper/db/v4"
)

type ConfigData struct {
	Domains       []Domain
	RegionCodes   map[string][]string
	Certificates  []Certificate
	PurgeAllIds   []string
	CanaryRegions map[string]bool
	Prefixes      []string
	Communities   map[string][]string
}

type ConfigVersion struct {
	Version    uint64     `db:"version"`
	Delta      []byte     `db:"delta"`
	CreatedAt  time.Time  `db:"created_at,omitempty"`
	PromotedAt *time.Time `db:"promoted_at,omitempty"`
}

type ConfigSnapshot struct {
	Id       int    `db:"id"`
	Version  uint64 `db:"version"`
	Snapshot []byte `db:"snapshot"`
}

func (d *Database) ConfigChanges() (int64, error) {
	var counter int64
	row, err := d.session.SQL().QueryRow(`SELECT counter FROM config_changes WHERE id = 1`)
	if err != nil {
		return 0, err
	}
	err = row.Scan(&counter)
	return counter, err
}

// LoadConfig reads everything the distributor compiles in one consistent read.
func (d *Database) LoadConfig() (*ConfigData, error) {
	data := &ConfigData{RegionCodes: map[string][]string{}, CanaryRegions: map[string]bool{}, Communities: map[string][]string{}}
	err := d.session.TxContext(context.Background(), func(sess db.Session) error {
		err := sess.SQL().
			Select("d.*").
			From("domains AS d").
			Join("zones AS z").On("z.id = d.zone_id").
			Where("z.status IN ?", []string{ZoneVerified, ZoneFailing}).
			OrderBy("d.hostname").
			All(&data.Domains)
		if err != nil {
			return err
		}

		rows, err := sess.SQL().Query(`
			SELECT dr.domain_id, r.code FROM domain_regions dr
			JOIN regions r ON r.id = dr.region_id
			WHERE r.is_enabled ORDER BY r.code`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var domainId, code string
			if err := rows.Scan(&domainId, &code); err != nil {
				return err
			}
			data.RegionCodes[domainId] = append(data.RegionCodes[domainId], code)
		}
		if err := rows.Err(); err != nil {
			return err
		}

		if err := sess.Collection("certificates").Find().All(&data.Certificates); err != nil {
			return err
		}

		// Purge-alls whose generation bump is in this read, so the version built from it carries them.
		var purges []Purge
		if err := sess.Collection("purges").Find(db.Cond{"is_all": true, "config_version IS": nil}).Select("id").All(&purges); err != nil {
			return err
		}
		for _, p := range purges {
			data.PurgeAllIds = append(data.PurgeAllIds, p.Id)
		}

		var canary []Region
		if err := sess.Collection("regions").Find(db.Cond{"is_canary": true}).Select("id").All(&canary); err != nil {
			return err
		}
		for _, r := range canary {
			data.CanaryRegions[r.Id] = true
		}

		var prefixes []AnycastPrefix
		if err := sess.Collection("anycast_prefixes").Find().OrderBy("prefix").All(&prefixes); err != nil {
			return err
		}
		for _, p := range prefixes {
			data.Prefixes = append(data.Prefixes, p.Prefix)
		}

		var regions []Region
		if err := sess.Collection("regions").Find().Select("id", "bgp_communities").All(&regions); err != nil {
			return err
		}
		for _, r := range regions {
			data.Communities[r.Id] = r.BgpCommunities
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	return data, err
}

func (d *Database) GetConfigSnapshot() (*ConfigSnapshot, error) {
	var snap ConfigSnapshot
	err := d.session.Collection("config_snapshot").Find(db.Cond{"id": 1}).One(&snap)
	if errors.Is(err, db.ErrNoMoreRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &snap, nil
}

func (d *Database) GetConfigVersions() ([]ConfigVersion, error) {
	var versions []ConfigVersion
	err := d.session.Collection("config_versions").Find().OrderBy("version").All(&versions)
	return versions, err
}

// SaveConfigVersion stores a delta and drops deltas up to and including pruneTo.
func (d *Database) SaveConfigVersion(version uint64, delta []byte, pruneTo uint64) error {
	return d.session.Tx(func(sess db.Session) error {
		if _, err := sess.Collection("config_versions").Insert(ConfigVersion{Version: version, Delta: delta}); err != nil {
			return err
		}
		return sess.Collection("config_versions").Find(db.Cond{"version <=": pruneTo}).Delete()
	})
}

func (d *Database) SaveConfigSnapshot(version uint64, snapshot []byte) error {
	_, err := d.session.SQL().Exec(`
		INSERT INTO config_snapshot (id, version, snapshot, updated_at) VALUES (1, ?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET version = EXCLUDED.version, snapshot = EXCLUDED.snapshot, updated_at = EXCLUDED.updated_at`,
		version, snapshot, time.Now())
	return err
}

// WaitForLock blocks until it holds the session advisory lock key on a dedicated connection.
func (d *Database) WaitForLock(ctx context.Context, key int64) (*sql.Conn, error) {
	conn, err := d.session.Driver().(*sql.DB).Conn(ctx)
	if err != nil {
		return nil, err
	}
	for {
		var locked bool
		if err := conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock($1)`, key).Scan(&locked); err != nil {
			_ = conn.Close()
			return nil, err
		}
		if locked {
			return conn, nil
		}
		select {
		case <-ctx.Done():
			_ = conn.Close()
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

func (d *Database) GetConfigVersionsPage(limit int, page int) ([]ConfigVersion, int, error) {
	res := d.session.Collection("config_versions").Find().OrderBy("-version")
	count, err := res.Count()
	if err != nil {
		return nil, 0, err
	}
	var versions []ConfigVersion
	err = res.Paginate(uint(limit)).Page(uint(page)).All(&versions)
	return versions, int(count), err
}

func (d *Database) GetConfigVersion(version uint64) (*ConfigVersion, error) {
	var v ConfigVersion
	err := d.session.Collection("config_versions").Find(db.Cond{"version": version}).One(&v)
	if errors.Is(err, db.ErrNoMoreRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &v, nil
}
