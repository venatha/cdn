package database

import (
	"errors"

	"github.com/upper/db/v4"
)

func (d *Database) Regions() db.Store {
	return d.session.Collection("regions")
}

func (d *Database) GetRegions(includeDisabled bool, limit int, page int) ([]Region, int, error) {
	cond := db.Cond{"is_enabled": true}
	if includeDisabled {
		cond = db.Cond{}
	}
	res := d.Regions().Find(cond).OrderBy("code")
	count, err := res.Count()
	if err != nil {
		return nil, 0, err
	}
	var regions []Region
	err = res.Paginate(uint(limit)).Page(uint(page)).All(&regions)
	return regions, int(count), err
}

func (d *Database) GetRegion(id string) (*Region, error) {
	return d.findRegion(db.Cond{"id": id})
}

func (d *Database) GetRegionByCode(code string) (*Region, error) {
	return d.findRegion(db.Cond{"code": code})
}

func (d *Database) GetRegionByTokenHash(hash string) (*Region, error) {
	if hash == "" {
		return nil, ErrNotFound
	}
	return d.findRegion(db.Cond{"token_hash": hash})
}

func (d *Database) SetRegionTokenHash(id string, hash string) error {
	_, err := d.session.SQL().Update("regions").Set("token_hash", hash).Where("id = ?", id).Exec()
	return err
}

func (d *Database) findRegion(cond db.Cond) (*Region, error) {
	var region Region
	err := d.Regions().Find(cond).One(&region)
	if errors.Is(err, db.ErrNoMoreRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &region, nil
}

func (d *Database) CreateRegion(region *Region) error {
	return d.Regions().InsertReturning(region)
}

func (d *Database) UpdateRegion(region *Region) error {
	return d.Regions().Find(db.Cond{"id": region.Id}).Update(region)
}

func (d *Database) DeleteRegion(id string) error {
	return d.Regions().Find(db.Cond{"id": id}).Delete()
}

func (d *Database) RegionInUse(id string) (bool, error) {
	count, err := d.session.Collection("domain_regions").Find(db.Cond{"region_id": id}).Count()
	return count > 0, err
}
