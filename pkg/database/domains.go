package database

import (
	"errors"
	"time"

	"github.com/upper/db/v4"
)

func (d *Database) Domains() db.Store {
	return d.session.Collection("domains")
}

func (d *Database) selectDomains() db.Selector {
	return d.session.SQL().
		Select("d.*", "z.status AS zone_status").
		From("domains AS d").
		Join("zones AS z").On("z.id = d.zone_id")
}

func (d *Database) GetDomains(accountName string, limit int, page int) ([]DomainWithZone, int, error) {
	count, err := d.Domains().Find(db.Cond{"account_name": accountName}).Count()
	if err != nil {
		return nil, 0, err
	}
	var domains []DomainWithZone
	err = d.selectDomains().
		Where("d.account_name = ?", accountName).
		OrderBy("d.hostname").
		Paginate(uint(limit)).Page(uint(page)).
		All(&domains)
	return domains, int(count), err
}

func (d *Database) GetDomain(accountName string, id string) (*DomainWithZone, error) {
	var domain DomainWithZone
	err := d.selectDomains().Where("d.account_name = ? AND d.id = ?", accountName, id).One(&domain)
	if errors.Is(err, db.ErrNoMoreRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &domain, nil
}

func (d *Database) HostnameExists(hostname string) (bool, error) {
	count, err := d.Domains().Find(db.Cond{"hostname": hostname}).Count()
	return count > 0, err
}

func (d *Database) CreateDomain(domain *Domain, regionIds []string) error {
	return d.session.Tx(func(sess db.Session) error {
		if err := sess.Collection("domains").InsertReturning(domain); err != nil {
			return err
		}
		for _, regionId := range regionIds {
			if _, err := sess.Collection("domain_regions").Insert(map[string]string{
				"domain_id": domain.Id,
				"region_id": regionId,
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

// UpdateDomain writes the origin and cache settings only, so it can't undo a concurrent purge-all.
func (d *Database) UpdateDomain(domain *Domain) error {
	domain.UpdatedAt = time.Now()
	_, err := d.session.SQL().Update("domains").Set(map[string]any{
		"origin_url":                   domain.OriginUrl,
		"origin_host_header":           domain.OriginHostHeader,
		"origin_skip_verify":           domain.OriginSkipVerify,
		"cache_enabled":                domain.CacheEnabled,
		"cache_extensions":             domain.CacheExtensions,
		"cache_default_ttl":            domain.CacheDefaultTtl,
		"cache_max_bytes":              domain.CacheMaxBytes,
		"cache_stale_if_error":         domain.CacheStaleIfError,
		"cache_stale_while_revalidate": domain.CacheStaleWhileRevalidate,
		"updated_at":                   domain.UpdatedAt,
	}).Where("id = ?", domain.Id).Exec()
	return err
}

func (d *Database) DeleteDomain(id string) error {
	return d.Domains().Find(db.Cond{"id": id}).Delete()
}

func (d *Database) GetDomainRegions(domainIds []string) (map[string][]Region, error) {
	var rows []DomainRegion
	err := d.session.SQL().
		Select("dr.domain_id", "r.*").
		From("domain_regions AS dr").
		Join("regions AS r").On("r.id = dr.region_id").
		Where("dr.domain_id IN ?", domainIds).
		OrderBy("r.code").
		All(&rows)
	if err != nil {
		return nil, err
	}
	regions := map[string][]Region{}
	for _, row := range rows {
		regions[row.DomainId] = append(regions[row.DomainId], row.Region)
	}
	return regions, nil
}

func (d *Database) AddDomainRegion(domainId string, regionId string) error {
	return d.session.Tx(func(sess db.Session) error {
		if _, err := sess.SQL().Exec(`
			INSERT INTO domain_regions (domain_id, region_id) VALUES (?, ?)
			ON CONFLICT DO NOTHING`, domainId, regionId); err != nil {
			return err
		}
		_, err := sess.SQL().Update("domains").Set("updated_at", time.Now()).Where("id = ?", domainId).Exec()
		return err
	})
}

func (d *Database) RemoveDomainRegion(domainId string, regionId string) error {
	return d.session.Tx(func(sess db.Session) error {
		if err := sess.Collection("domain_regions").Find(db.Cond{"domain_id": domainId, "region_id": regionId}).Delete(); err != nil {
			return err
		}
		_, err := sess.SQL().Update("domains").Set("updated_at", time.Now()).Where("id = ?", domainId).Exec()
		return err
	})
}
