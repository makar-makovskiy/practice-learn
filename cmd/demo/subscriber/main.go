package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"messagebroker/pkg/sdk"
)

func main() {
	managerURL := flag.String("manager", "http://localhost:8081", "manager URL")
	topic := flag.String("topic", "demo", "topic name")
	groupID := flag.String("group", "group-1", "consumer group id")
	consumerID := flag.String("consumer", "consumer-1", "consumer id")
	limit := flag.Int("limit", 1, "messages per poll")
	once := flag.Bool("once", false, "poll once and exit")
	max := flag.Int("max", 0, "stop after processing N messages (0 = unlimited)")
	flag.Parse()

	sub := sdk.NewSubscriber(*managerURL, *topic, *groupID, *consumerID)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)

	processed := 0
	for {
		msgs, err := sub.Poll(*limit)
		if err != nil {
			log.Printf("poll error: %v", err)
		} else {
			for _, msg := range msgs {
				fmt.Printf("[%s] offset=%d payload=%s\n", *consumerID, msg.Offset, msg.Payload)
				if err := sub.Ack(msg.Offset); err != nil {
					log.Printf("ack error: %v", err)
					continue
				}
				processed++
			}
		}

		if *once && len(msgs) == 0 {
			fmt.Printf("done, processed=%d\n", processed)
			return
		}

		if *max > 0 && processed >= *max {
			fmt.Printf("done, processed=%d\n", processed)
			return
		}

		select {
		case <-sig:
			fmt.Printf("stopped, processed=%d\n", processed)
			return
		default:
			time.Sleep(200 * time.Millisecond)
		}
	}
}
