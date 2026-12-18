package database

import (
	"time"

	"github.com/upper/db/v4"
)

const (
	PurgePending = "pending"
	PurgeDone    = "done"
)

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
	return d.Purges().InsertReturning(purge)
}

func (d *Database) PurgeAll(purge *Purge) (int, error) {
	var generation int
	err := d.session.Tx(func(sess db.Session) error {
		row, err := sess.SQL().QueryRow(`
			UPDATE domains SET generation = generation + 1, updated_at = ?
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
