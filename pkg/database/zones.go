package database

import (
	"errors"
	"time"

	"github.com/upper/db/v4"
)

const (
	ZonePending   = "pending"
	ZoneVerified  = "verified"
	ZoneFailing   = "failing"
	ZoneSuspended = "suspended"

	zoneClaimLock = 7146
)

var ErrZoneConflict = errors.New("zone is verified by another account")

func (d *Database) Zones() db.Store {
	return d.session.Collection("zones")
}

func (d *Database) GetZones(accountName string, limit int, page int) ([]Zone, int, error) {
	res := d.Zones().Find(db.Cond{"account_name": accountName}).OrderBy("name")
	count, err := res.Count()
	if err != nil {
		return nil, 0, err
	}
	var zones []Zone
	err = res.Paginate(uint(limit)).Page(uint(page)).All(&zones)
	return zones, int(count), err
}

func (d *Database) GetZone(accountName string, id string) (*Zone, error) {
	var zone Zone
	err := d.Zones().Find(db.Cond{"account_name": accountName, "id": id}).One(&zone)
	if errors.Is(err, db.ErrNoMoreRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &zone, nil
}

func (d *Database) GetZoneByName(accountName string, name string) (*Zone, error) {
	var zone Zone
	err := d.Zones().Find(db.Cond{"account_name": accountName, "name": name}).One(&zone)
	if errors.Is(err, db.ErrNoMoreRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &zone, nil
}

func (d *Database) ZoneExists(accountName string, name string) (bool, error) {
	count, err := d.Zones().Find(db.Cond{"account_name": accountName, "name": name}).Count()
	return count > 0, err
}

func (d *Database) CreateZone(zone *Zone) error {
	return d.Zones().InsertReturning(zone)
}

func (d *Database) UpdateZone(zone *Zone) error {
	return d.Zones().Find(db.Cond{"id": zone.Id}).Update(zone)
}

func (d *Database) DeleteZone(id string) error {
	return d.Zones().Find(db.Cond{"id": id}).Delete()
}

func (d *Database) ZoneHasDomains(id string) (bool, error) {
	count, err := d.session.Collection("domains").Find(db.Cond{"zone_id": id}).Count()
	return count > 0, err
}

func (d *Database) DueZones(pendingInterval, pendingFor, recheckInterval time.Duration, limit int) ([]Zone, error) {
	now := time.Now()
	rows, err := d.session.SQL().Query(`
		SELECT * FROM zones
		WHERE (status = ? AND created_at > ? AND (last_checked_at IS NULL OR last_checked_at < ?))
		   OR (status <> ? AND (last_checked_at IS NULL OR last_checked_at < ?))
		ORDER BY last_checked_at NULLS FIRST LIMIT ?`,
		ZonePending, now.Add(-pendingFor), now.Add(-pendingInterval),
		ZonePending, now.Add(-recheckInterval), limit)
	if err != nil {
		return nil, err
	}
	var zones []Zone
	err = d.session.SQL().NewIterator(rows).All(&zones)
	return zones, err
}

// ClaimZone marks zone verified unless another account holds the same name.
// Other accounts' suspended zones with the name are deleted with their domains.
func (d *Database) ClaimZone(zone *Zone) ([]Zone, error) {
	var removed []Zone
	err := d.session.Tx(func(sess db.Session) error {
		if _, err := sess.SQL().Exec(`SELECT pg_advisory_xact_lock(?)`, zoneClaimLock); err != nil {
			return err
		}
		others := sess.Collection("zones").Find(db.Cond{
			"name":            zone.Name,
			"account_name <>": zone.AccountName,
		})

		held, err := others.And(db.Cond{"status IN": []string{ZoneVerified, ZoneFailing}}).Count()
		if err != nil {
			return err
		}
		if held > 0 {
			return ErrZoneConflict
		}

		suspended := others.And(db.Cond{"status": ZoneSuspended})
		if err := suspended.All(&removed); err != nil {
			return err
		}
		if len(removed) > 0 {
			ids := make([]string, len(removed))
			for i, z := range removed {
				ids[i] = z.Id
			}
			if err := sess.Collection("domains").Find(db.Cond{"zone_id IN": ids}).Delete(); err != nil {
				return err
			}
			if err := sess.Collection("zones").Find(db.Cond{"id IN": ids}).Delete(); err != nil {
				return err
			}
		}

		return sess.Collection("zones").Find(db.Cond{"id": zone.Id}).Update(zone)
	})
	return removed, err
}
