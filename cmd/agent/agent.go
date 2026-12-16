package main

import (
	"cdn/pkg/agent"
	"cdn/pkg/config"

	log "github.com/sirupsen/logrus"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.WithError(err).Fatal("Failed to load config")
	}

	log.Info("Starting agent")
	agent.New(cfg.Agent).Run()
}
