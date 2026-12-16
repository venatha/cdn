package main

import (
	"cdn/pkg/store"
	"crypto/tls"
	"fmt"
	"log"
	"net/http"
	"time"
)

func getCertificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	rt := store.GetRuntime()

	if cert, ok := rt.Certs[hello.ServerName]; ok {
		return cert, nil
	}
	if cert, ok := rt.Certs["default"]; ok {
		return cert, nil
	}
	return nil, fmt.Errorf("no certificate for %q", hello.ServerName)
}

func main() {
	etcdStore := store.NewStore([]string{"localhost:2379"})
	etcdStore.Watch()

	http.HandleFunc("/", handler)

	httpServer := &http.Server{
		Addr:              ":80",
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.Println("edge listening on :80")
		if err := httpServer.ListenAndServe(); err != nil {
			log.Fatal(err)
		}
	}()

	httpsServer := &http.Server{
		Addr: ":443",
		TLSConfig: &tls.Config{
			GetCertificate: getCertificate,
			MinVersion:     tls.VersionTLS12,
		},
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	log.Println("edge listening on :443 (SNI enabled)")
	log.Fatal(httpsServer.ListenAndServeTLS("", ""))
}
