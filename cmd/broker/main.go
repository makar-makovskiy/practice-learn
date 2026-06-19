package main

import (
	"flag"
	"log"

	"messagebroker/internal/broker"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	dataDir := flag.String("data", "./data/broker", "data directory")
	flag.Parse()

	srv, err := broker.NewServer(*addr, *dataDir)
	if err != nil {
		log.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		log.Fatal(err)
	}
}
