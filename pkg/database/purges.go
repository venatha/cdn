package database

import (
	"time"

	"github.com/upper/db/v4"
)

const (
	PurgePending = "pending"
	PurgeDone    = "done"
)

// purgeLock serialises purge inserts so rows become visible in seq order.
const purgeLock = 7148

func (d *Database) Purges() db.Store {
	return d.session.Collection("purges")
}

func (d *Database) GetPurges(domainId string, limit int, page int) ([]Purge, int, error) {
	res := d.Purges().Find(db.Cond{"domain_id": domainId}).OrderBy("-created_at")
	count, err := res.Count()
	if err != nil {
		return nil, 0, err
	}
	var purges []Purge
	err = res.Paginate(uint(limit)).Page(uint(page)).All(&purges)
	return purges, int(count), err
}

func (d *Database) CreatePurge(purge *Purge) error {
	return d.session.Tx(func(sess db.Session) error {
		if _, err := sess.SQL().Exec(`SELECT pg_advisory_xact_lock(?)`, purgeLock); err != nil {
			return err
		}
		return sess.Collection("purges").InsertReturning(purge)
	})
}

func (d *Database) PurgeAll(purge *Purge) (int64, error) {
	var generation int64
	err := d.session.Tx(func(sess db.Session) error {
		if _, err := sess.SQL().Exec(`SELECT pg_advisory_xact_lock(?)`, purgeLock); err != nil {
			return err
		}
		row, err := sess.SQL().QueryRow(`
			UPDATE domains SET generation = nextval('domain_generation'), updated_at = ?
			WHERE id = ? RETURNING generation`, time.Now(), purge.DomainId)
		if err != nil {
			return err
		}
		if err := row.Scan(&generation); err != nil {
			return err
		}
		return sess.Collection("purges").InsertReturning(purge)
	})
	return generation, err
}

// PurgeBounds returns the lowest and highest stored purge seq, or zeros when there are none.
func (d *Database) PurgeBounds() (uint64, uint64, error) {
	var oldest, latest uint64
	row, err := d.session.SQL().QueryRow(`SELECT COALESCE(MIN(seq), 0), COALESCE(MAX(seq), 0) FROM purges`)
	if err != nil {
		return 0, 0, err
	}
	err = row.Scan(&oldest, &latest)
	return oldest, latest, err
}

// GetPurgesAfter returns URL purges after seq in order, with their domain hostname.
func (d *Database) GetPurgesAfter(seq uint64, limit int) ([]PurgeWithHostname, error) {
	var purges []PurgeWithHostname
	err := d.session.SQL().
		Select("p.*", "d.hostname").
		From("purges AS p").
		Join("domains AS d").On("d.id = p.domain_id").
		Where("p.seq > ? AND NOT p.is_all", seq).
		OrderBy("p.seq").
		Limit(limit).
		All(&purges)
	return purges, err
}

func (d *Database) SetPurgeAllVersion(ids []string, version uint64) error {
	_, err := d.session.SQL().
		Update("purges").
		Set("config_version", version).
		Where("id IN ? AND config_version IS NULL", ids).
		Exec()
	return err
}

// MarkPurgesDone marks pending purges done once every node seen since activeSince has applied them.
func (d *Database) MarkPurgesDone(activeSince time.Time) (int64, error) {
	res, err := d.session.SQL().Exec(`
		WITH active AS (
			SELECT MIN(applied_purge) AS purge, MIN(applied_version) AS version
			FROM nodes WHERE last_seen_at > ?
		)
		UPDATE purges SET status = ?, done_at = ?
		FROM active
		WHERE status = ? AND (
			(NOT is_all AND seq <= active.purge) OR
			(is_all AND config_version <= active.version)
		)`, activeSince, PurgeDone, time.Now(), PurgePending)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// PrunePurges deletes purges created before the cutoff, always keeping the newest so the latest seq is never lost.
func (d *Database) PrunePurges(before time.Time) (int64, error) {
	res, err := d.session.SQL().Exec(`
		DELETE FROM purges WHERE created_at < ? AND seq < (SELECT MAX(seq) FROM purges)`, before)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
