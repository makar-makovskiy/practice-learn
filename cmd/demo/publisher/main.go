package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"

	"messagebroker/pkg/sdk"
)

func main() {
	brokerURL := flag.String("broker", "http://localhost:8080", "broker URL")
	topic := flag.String("topic", "demo", "topic name")
	count := flag.Int("count", 1, "number of messages")
	prefix := flag.String("prefix", "msg", "message prefix")
	flag.Parse()

	pub := sdk.NewPublisher(*brokerURL)
	for i := 0; i < *count; i++ {
		body := fmt.Sprintf("%s-%d", *prefix, i)
		offset, err := pub.Publish(*topic, body)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("published offset=%d payload=%s\n", offset, body)
	}
	fmt.Fprintf(os.Stderr, "sent %s messages\n", strconv.Itoa(*count))
}
