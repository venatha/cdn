package main

import (
	"cdn/pkg/config"
	"cdn/pkg/distributor"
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

	d := distributor.New(cfg.Distributor)

	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		log.Info("Shutting down")
		d.Shutdown()
		os.Exit(0)
	}()

	log.Info("Starting distributor")
	d.Run()
}
