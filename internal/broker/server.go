package broker

import (
	"encoding/json"
	"log"
	"net/http"
	"strconv"

	"messagebroker/internal/storage"
)

type Server struct {
	store  *storage.TopicStore
	mux    *http.ServeMux
	server *http.Server
}

type publishRequest struct {
	Topic   string `json:"topic"`
	Message string `json:"message"`
}

type publishResponse struct {
	Offset int64  `json:"offset"`
	Status string `json:"status"`
}

func NewServer(addr, dataDir string) (*Server, error) {
	store, err := storage.NewTopicStore(dataDir)
	if err != nil {
		return nil, err
	}

	s := &Server{store: store, mux: http.NewServeMux()}
	s.routes()
	s.server = &http.Server{Addr: addr, Handler: s.mux}
	return s, nil
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("POST /api/publish", s.handlePublish)
	s.mux.HandleFunc("GET /api/messages", s.handleMessages)
	s.mux.HandleFunc("GET /api/count", s.handleCount)
}

func (s *Server) Start() error {
	log.Printf("broker listening on %s", s.server.Addr)
	return s.server.ListenAndServe()
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handlePublish(w http.ResponseWriter, r *http.Request) {
	var req publishRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Topic == "" || req.Message == "" {
		http.Error(w, "topic and message required", http.StatusBadRequest)
		return
	}

	offset, err := s.store.Append(req.Topic, req.Message)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, publishResponse{Offset: offset, Status: "ok"})
}

func (s *Server) handleMessages(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	if topic == "" {
		http.Error(w, "topic required", http.StatusBadRequest)
		return
	}

	from, _ := strconv.ParseInt(r.URL.Query().Get("from"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 {
		limit = 10
	}

	msgs, err := s.store.Read(topic, from, limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if msgs == nil {
		msgs = []storage.StoredMessage{}
	}
	writeJSON(w, http.StatusOK, msgs)
}

func (s *Server) handleCount(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	if topic == "" {
		http.Error(w, "topic required", http.StatusBadRequest)
		return
	}

	count, err := s.store.Count(topic)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int64{"count": count})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
