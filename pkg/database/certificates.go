package database

import (
	"errors"
	"time"

	"github.com/upper/db/v4"
)

func (d *Database) Certificates() db.Store {
	return d.session.Collection("certificates")
}

func (d *Database) GetCertificate(domainId string) (*Certificate, error) {
	var cert Certificate
	err := d.Certificates().Find(db.Cond{"domain_id": domainId}).One(&cert)
	if errors.Is(err, db.ErrNoMoreRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &cert, nil
}

func (d *Database) GetCertificates(domainIds []string) (map[string]Certificate, error) {
	var certs []Certificate
	if err := d.Certificates().Find(db.Cond{"domain_id IN": domainIds}).All(&certs); err != nil {
		return nil, err
	}
	byDomain := map[string]Certificate{}
	for _, cert := range certs {
		byDomain[cert.DomainId] = cert
	}
	return byDomain, nil
}

func (d *Database) SaveCertificate(cert *Certificate) error {
	return d.session.Tx(func(sess db.Session) error {
		if err := sess.Collection("certificates").Find(db.Cond{"domain_id": cert.DomainId}).Delete(); err != nil {
			return err
		}
		if err := sess.Collection("certificates").InsertReturning(cert); err != nil {
			return err
		}
		_, err := sess.SQL().Update("domains").Set("updated_at", time.Now()).Where("id = ?", cert.DomainId).Exec()
		return err
	})
}

func (d *Database) DeleteCertificate(domainId string) error {
	return d.session.Tx(func(sess db.Session) error {
		if err := sess.Collection("certificates").Find(db.Cond{"domain_id": domainId}).Delete(); err != nil {
			return err
		}
		_, err := sess.SQL().Update("domains").Set("updated_at", time.Now()).Where("id = ?", domainId).Exec()
		return err
	})
}
