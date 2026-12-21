package main

import (
	"cdn/pkg/agent"
	"cdn/pkg/config"
	"os"
	"os/signal"
	"syscall"

	log "github.com/sirupsen/logrus"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.WithError(err).Fatal("Failed to load config")
	}

	log.Info("Starting agent")
	a := agent.New(cfg.Agent)
	go a.Run()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	log.Info("Shutting down")
	a.Shutdown()
	log.Info("Shut down")
}
