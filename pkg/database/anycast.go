package database

import (
	"errors"

	"github.com/upper/db/v4"
)

func (d *Database) AnycastPrefixes() db.Store {
	return d.session.Collection("anycast_prefixes")
}

func (d *Database) GetAnycastPrefixesPage(limit int, page int) ([]AnycastPrefix, int, error) {
	res := d.AnycastPrefixes().Find().OrderBy("prefix")
	count, err := res.Count()
	if err != nil {
		return nil, 0, err
	}
	var prefixes []AnycastPrefix
	err = res.Paginate(uint(limit)).Page(uint(page)).All(&prefixes)
	return prefixes, int(count), err
}

func (d *Database) GetAnycastPrefix(id string) (*AnycastPrefix, error) {
	var prefix AnycastPrefix
	err := d.AnycastPrefixes().Find(db.Cond{"id": id}).One(&prefix)
	if errors.Is(err, db.ErrNoMoreRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &prefix, nil
}

func (d *Database) AnycastPrefixExists(prefix string) (bool, error) {
	count, err := d.AnycastPrefixes().Find(db.Cond{"prefix": prefix}).Count()
	return count > 0, err
}

func (d *Database) CreateAnycastPrefix(prefix *AnycastPrefix) error {
	return d.AnycastPrefixes().InsertReturning(prefix)
}

func (d *Database) DeleteAnycastPrefix(id string) error {
	return d.AnycastPrefixes().Find(db.Cond{"id": id}).Delete()
}
