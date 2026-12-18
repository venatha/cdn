package database

import (
	"cdn/pkg/config"
	"errors"

	log "github.com/sirupsen/logrus"
	"github.com/upper/db/v4"
	"github.com/upper/db/v4/adapter/postgresql"
)

var ErrNotFound = errors.New("not found")

type Database struct {
	config  config.Database
	session db.Session
}

func (d *Database) Close() error {
	log.WithFields(log.Fields{
		"host":     d.config.Host,
		"database": d.config.Name,
		"username": d.config.Username,
	}).Info("Closing database")
	return d.session.Close()
}

func (d *Database) Connect() error {
	log.WithFields(log.Fields{
		"host":     d.config.Host,
		"database": d.config.Name,
		"username": d.config.Username,
	}).Info("Connecting to database")

	settings := postgresql.ConnectionURL{
		Database: d.config.Name,
		Host:     d.config.Host,
		User:     d.config.Username,
		Password: d.config.Password,
	}
	var err error
	d.session, err = postgresql.Open(settings)
	if err != nil {
		return err
	}
	db.LC().SetLevel(db.LogLevelError)
	return d.CreateSchema()
}

func NewDatabase(c config.Database) *Database {
	return &Database{config: c}
}
