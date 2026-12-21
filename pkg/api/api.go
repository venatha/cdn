package api

import (
	"cdn/pkg/api/anycastprefixes"
	"cdn/pkg/api/configversions"
	"cdn/pkg/api/domains"
	"cdn/pkg/api/nodes"
	"cdn/pkg/api/regions"
	"cdn/pkg/api/rollout"
	"cdn/pkg/api/zones"
	"cdn/pkg/config"
	"cdn/pkg/database"
	"cdn/pkg/verifier"
	"context"

	"github.com/fernet/fernet-go"
	coreApi "github.com/m247europe/go-core-libs/api"
	"github.com/m247europe/go-core-libs/audit"
	log "github.com/sirupsen/logrus"
)

type Api struct {
	*coreApi.Api
	db       *database.Database
	verifier *verifier.Verifier
}

func NewApi(c *config.Config) *Api {
	if _, err := fernet.DecodeKeys(c.Api.EncryptionKey); err != nil {
		log.WithError(err).Fatal("Invalid encryption_key")
	}

	p := Api{
		Api: coreApi.NewApi(c),
		db:  database.NewDatabase(c.Api.Database),
	}

	if err := p.db.Connect(); err != nil {
		log.WithError(err).Fatal("Failed to connect to database")
	}

	p.verifier = verifier.New(p.db)
	go p.verifier.Run()

	p.RegisterRoutes()

	if c.Audit.IsEnabled {
		client, err := audit.Dial(c.Audit.Addr, c.Audit.Token)
		if err != nil {
			log.WithError(err).Fatal("Failed to create audit client")
		}
		p.Api.SetAuditor(audit.NewRecorder(p.db, "cdn"))
		go audit.NewShipper(p.db, client).Run(context.Background())
	}
	return &p
}

func (a *Api) RegisterRoutes() {
	regions.New(a).Register(regions.Middleware{
		Authorize: a.Authorize,
		StaffOnly: a.StaffOnly,
	})

	anycastprefixes.New(a).Register(anycastprefixes.Middleware{
		Authorize: a.Authorize,
		StaffOnly: a.StaffOnly,
	})

	zones.New(a).Register(zones.Middleware{
		Authorize: a.Authorize,
		StaffOnly: a.StaffOnly,
	})

	domains.New(a).Register(domains.Middleware{
		Authorize: a.Authorize,
		StaffOnly: a.StaffOnly,
	})

	nodes.New(a).Register(nodes.Middleware{
		Authorize: a.Authorize,
		StaffOnly: a.StaffOnly,
	})

	configversions.New(a).Register(configversions.Middleware{
		Authorize: a.Authorize,
		StaffOnly: a.StaffOnly,
	})

	rollout.New(a).Register(rollout.Middleware{
		Authorize: a.Authorize,
		StaffOnly: a.StaffOnly,
	})
}

func (a *Api) Database() *database.Database {
	return a.db
}

func (a *Api) Verifier() *verifier.Verifier {
	return a.verifier
}

func (a *Api) GetConfig() *config.Config {
	return a.Config.(*config.Config)
}
