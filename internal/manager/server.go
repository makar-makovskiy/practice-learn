package manager

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"messagebroker/internal/storage"
)

type Server struct {
	registry *Registry
	client   *http.Client
	mux      *http.Server
}

type pollRequest struct {
	Topic      string `json:"topic"`
	GroupID    string `json:"group_id"`
	ConsumerID string `json:"consumer_id"`
	Limit      int    `json:"limit"`
}

type messageResponse struct {
	Offset  int64  `json:"offset"`
	Payload string `json:"payload"`
}

type pollResponse struct {
	Messages []messageResponse `json:"messages"`
}

type ackRequest struct {
	Topic      string `json:"topic"`
	GroupID    string `json:"group_id"`
	ConsumerID string `json:"consumer_id"`
	Offset     int64  `json:"offset"`
}

type registerBrokerRequest struct {
	URL string `json:"url"`
}

func NewServer(addr, registryPath string) (*Server, error) {
	reg, err := NewRegistry(registryPath)
	if err != nil {
		return nil, err
	}

	mux := http.NewServeMux()
	s := &Server{
		registry: reg,
		client:   &http.Client{Timeout: 5 * time.Second},
	}
	s.setupRoutes(mux)
	s.mux = &http.Server{Addr: addr, Handler: mux}
	return s, nil
}

func (s *Server) setupRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /status", s.handleStatus)
	mux.HandleFunc("POST /api/poll", s.handlePoll)
	mux.HandleFunc("POST /api/ack", s.handleAck)
	mux.HandleFunc("POST /api/broker/register", s.handleRegisterBroker)
}

func (s *Server) Start() error {
	log.Printf("queue manager listening on %s", s.mux.Addr)
	return s.mux.ListenAndServe()
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleRegisterBroker(w http.ResponseWriter, r *http.Request) {
	var req registerBrokerRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.URL == "" {
		http.Error(w, "url required", http.StatusBadRequest)
		return
	}
	s.registry.RegisterBroker(req.URL)
	writeJSON(w, http.StatusOK, map[string]string{"status": "registered"})
}

func (s *Server) activeBrokerURL() (string, error) {
	data := s.registry.Snapshot()
	for _, b := range data.Brokers {
		if err := s.pingBroker(b.URL); err == nil {
			if !b.Active {
				s.registry.SetBrokerActive(b.URL, true)
			}
			return b.URL, nil
		}
		s.registry.SetBrokerActive(b.URL, false)
	}
	return "", fmt.Errorf("no active broker")
}

func (s *Server) pingBroker(url string) error {
	resp, err := s.client.Get(url + "/health")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("broker unhealthy: %d", resp.StatusCode)
	}
	return nil
}

func (s *Server) handlePoll(w http.ResponseWriter, r *http.Request) {
	var req pollRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Topic == "" || req.GroupID == "" || req.ConsumerID == "" {
		http.Error(w, "topic, group_id and consumer_id required", http.StatusBadRequest)
		return
	}
	if req.Limit <= 0 {
		req.Limit = 1
	}

	brokerURL, err := s.activeBrokerURL()
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}

	total, err := s.brokerCount(brokerURL, req.Topic)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	var messages []messageResponse
	for i := 0; i < req.Limit; i++ {
		offset, ok := s.registry.NextOffset(req.Topic, req.GroupID, req.ConsumerID, total)
		if !ok {
			break
		}

		msgs, err := s.fetchFromBroker(brokerURL, req.Topic, offset, 1)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		if len(msgs) == 0 {
			break
		}
		messages = append(messages, messageResponse{
			Offset:  msgs[0].Offset,
			Payload: msgs[0].Payload,
		})
	}

	writeJSON(w, http.StatusOK, pollResponse{Messages: messages})
}

func (s *Server) handleAck(w http.ResponseWriter, r *http.Request) {
	var req ackRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Topic == "" || req.GroupID == "" || req.ConsumerID == "" {
		http.Error(w, "topic, group_id and consumer_id required", http.StatusBadRequest)
		return
	}

	ok := s.registry.Ack(req.Topic, req.GroupID, req.ConsumerID, req.Offset)
	if !ok {
		http.Error(w, "ack failed", http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

type statusResponse struct {
	Brokers []BrokerInfo       `json:"brokers"`
	Groups  []groupStatus      `json:"groups"`
	Topics  []topicStatus      `json:"topics"`
}

type groupStatus struct {
	Topic           string   `json:"topic"`
	GroupID         string   `json:"group_id"`
	CommittedOffset int64    `json:"committed_offset"`
	NextAssign      int64    `json:"next_assign_offset"`
	Consumers       []string `json:"consumers"`
	InFlightTotal   int      `json:"in_flight_total"`
}

type topicStatus struct {
	Topic string `json:"topic"`
	Count int64  `json:"count"`
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	data := s.registry.Snapshot()

	var groups []groupStatus
	topicSet := map[string]struct{}{}

	for _, g := range data.Groups {
		inFlight := 0
		for _, offsets := range g.InFlight {
			inFlight += len(offsets)
		}
		groups = append(groups, groupStatus{
			Topic:           g.Topic,
			GroupID:         g.GroupID,
			CommittedOffset: g.CommittedOffset,
			NextAssign:      g.NextAssignOffset,
			Consumers:       g.Consumers,
			InFlightTotal:   inFlight,
		})
		topicSet[g.Topic] = struct{}{}
	}

	var topics []topicStatus
	brokerURL, brokerErr := s.activeBrokerURL()
	for topic := range topicSet {
		count := int64(0)
		if brokerErr == nil {
			if c, err := s.brokerCount(brokerURL, topic); err == nil {
				count = c
			}
		}
		topics = append(topics, topicStatus{Topic: topic, Count: count})
	}

	writeJSON(w, http.StatusOK, statusResponse{
		Brokers: data.Brokers,
		Groups:  groups,
		Topics:  topics,
	})
}

func (s *Server) brokerCount(brokerURL, topic string) (int64, error) {
	resp, err := s.client.Get(fmt.Sprintf("%s/api/count?topic=%s", brokerURL, topic))
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var result struct {
		Count int64 `json:"count"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return 0, err
	}
	return result.Count, nil
}

func (s *Server) fetchFromBroker(brokerURL, topic string, from int64, limit int) ([]storage.StoredMessage, error) {
	url := fmt.Sprintf("%s/api/messages?topic=%s&from=%d&limit=%d", brokerURL, topic, from, limit)
	resp, err := s.client.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var msgs []storage.StoredMessage
	if err := json.Unmarshal(body, &msgs); err != nil {
		return nil, err
	}
	return msgs, nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
