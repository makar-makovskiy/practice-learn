package main

import (
	"flag"
	"log"

	"messagebroker/internal/manager"
)

func main() {
	addr := flag.String("addr", ":8081", "listen address")
	registry := flag.String("registry", "./data/manager/registry.json", "registry file path")
	flag.Parse()

	srv, err := manager.NewServer(*addr, *registry)
	if err != nil {
		log.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		log.Fatal(err)
	}
}
