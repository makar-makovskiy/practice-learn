package sdk

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

type Message struct {
	Offset  int64  `json:"offset"`
	Payload string `json:"payload"`
}

type Publisher struct {
	brokerURL string
	client    *http.Client
}

func NewPublisher(brokerURL string) *Publisher {
	return &Publisher{
		brokerURL: brokerURL,
		client:    &http.Client{Timeout: 10 * time.Second},
	}
}

func (p *Publisher) Publish(topic, message string) (int64, error) {
	body, _ := json.Marshal(map[string]string{
		"topic":   topic,
		"message": message,
	})
	resp, err := p.client.Post(p.brokerURL+"/api/publish", "application/json", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return 0, fmt.Errorf("publish failed: %s", string(b))
	}
	var result struct {
		Offset int64 `json:"offset"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return 0, err
	}
	return result.Offset, nil
}

type Subscriber struct {
	managerURL string
	topic      string
	groupID    string
	consumerID string
	client     *http.Client
}

func NewSubscriber(managerURL, topic, groupID, consumerID string) *Subscriber {
	return &Subscriber{
		managerURL: managerURL,
		topic:      topic,
		groupID:    groupID,
		consumerID: consumerID,
		client:     &http.Client{Timeout: 10 * time.Second},
	}
}

func (s *Subscriber) Poll(limit int) ([]Message, error) {
	body, _ := json.Marshal(map[string]any{
		"topic":       s.topic,
		"group_id":    s.groupID,
		"consumer_id": s.consumerID,
		"limit":       limit,
	})
	resp, err := s.client.Post(s.managerURL+"/api/poll", "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("poll failed: %s", string(b))
	}
	var result struct {
		Messages []Message `json:"messages"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result.Messages, nil
}

func (s *Subscriber) Ack(offset int64) error {
	body, _ := json.Marshal(map[string]any{
		"topic":       s.topic,
		"group_id":    s.groupID,
		"consumer_id": s.consumerID,
		"offset":      offset,
	})
	resp, err := s.client.Post(s.managerURL+"/api/ack", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("ack failed: %s", string(b))
	}
	return nil
}

func RegisterBroker(managerURL, brokerURL string) error {
	body, _ := json.Marshal(map[string]string{"url": brokerURL})
	resp, err := http.Post(managerURL+"/api/broker/register", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("register broker failed: %s", string(b))
	}
	return nil
}
