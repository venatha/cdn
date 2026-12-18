package main

import (
	"cdn/pkg/api"
	"cdn/pkg/config"

	log "github.com/sirupsen/logrus"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.WithError(err).Fatal("Failed to load config")
	}

	a := api.NewApi(&cfg)
	log.Info("Starting API")
	log.Fatal(a.Run())
}
