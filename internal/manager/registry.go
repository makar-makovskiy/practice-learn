package manager

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
)

// Registry — JSON-реестр offsets и состояния групп.
type Registry struct {
	path string
	mu   sync.Mutex
	data RegistryData
}

type RegistryData struct {
	Groups  map[string]*GroupState `json:"groups"`
	Brokers []BrokerInfo           `json:"brokers"`
}

type GroupState struct {
	Topic            string            `json:"topic"`
	GroupID          string            `json:"group_id"`
	CommittedOffset  int64             `json:"committed_offset"`
	NextAssignOffset int64             `json:"next_assign_offset"`
	InFlight         map[string][]int64 `json:"in_flight"` // consumer_id -> offsets
	Consumers        []string          `json:"consumers"`
}

type BrokerInfo struct {
	URL    string `json:"url"`
	Active bool   `json:"active"`
}

func NewRegistry(path string) (*Registry, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}

	r := &Registry{
		path: path,
		data: RegistryData{
			Groups:  make(map[string]*GroupState),
			Brokers: []BrokerInfo{},
		},
	}
	if err := r.load(); err != nil {
		return nil, err
	}
	return r, nil
}

func groupKey(topic, groupID string) string {
	return topic + ":" + groupID
}

func (r *Registry) load() error {
	b, err := os.ReadFile(r.path)
	if err != nil {
		if os.IsNotExist(err) {
			return r.save()
		}
		return err
	}
	if len(b) == 0 {
		return nil
	}
	return json.Unmarshal(b, &r.data)
}

func (r *Registry) save() error {
	b, err := json.MarshalIndent(r.data, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(r.path, b, 0o644)
}

func (r *Registry) getOrCreateGroup(topic, groupID string) *GroupState {
	key := groupKey(topic, groupID)
	g, ok := r.data.Groups[key]
	if !ok {
		g = &GroupState{
			Topic:            topic,
			GroupID:          groupID,
			CommittedOffset:  0,
			NextAssignOffset: 0,
			InFlight:         make(map[string][]int64),
			Consumers:        []string{},
		}
		r.data.Groups[key] = g
	}
	return g
}

func (r *Registry) RegisterBroker(url string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for i, b := range r.data.Brokers {
		if b.URL == url {
			r.data.Brokers[i].Active = true
			_ = r.save()
			return
		}
	}
	r.data.Brokers = append(r.data.Brokers, BrokerInfo{URL: url, Active: true})
	_ = r.save()
}

func (r *Registry) SetBrokerActive(url string, active bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for i, b := range r.data.Brokers {
		if b.URL == url {
			r.data.Brokers[i].Active = active
			_ = r.save()
			return
		}
	}
}

func (r *Registry) NextOffset(topic, groupID, consumerID string, total int64) (int64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	g := r.getOrCreateGroup(topic, groupID)
	r.trackConsumer(g, consumerID)

	if g.NextAssignOffset >= total {
		return 0, false
	}

	offset := g.NextAssignOffset
	g.NextAssignOffset++
	g.InFlight[consumerID] = append(g.InFlight[consumerID], offset)
	_ = r.save()
	return offset, true
}

func (r *Registry) trackConsumer(g *GroupState, consumerID string) {
	for _, c := range g.Consumers {
		if c == consumerID {
			return
		}
	}
	g.Consumers = append(g.Consumers, consumerID)
}

func (r *Registry) Ack(topic, groupID, consumerID string, offset int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := groupKey(topic, groupID)
	g, ok := r.data.Groups[key]
	if !ok {
		return false
	}

	if !removeInFlight(g, consumerID, offset) {
		return false
	}

	// Продвигаем committed_offset, если все меньшие offset уже обработаны.
	for {
		if r.isOffsetDone(g, g.CommittedOffset) {
			g.CommittedOffset++
		} else {
			break
		}
	}
	_ = r.save()
	return true
}

func removeInFlight(g *GroupState, consumerID string, offset int64) bool {
	offsets := g.InFlight[consumerID]
	for i, o := range offsets {
		if o == offset {
			g.InFlight[consumerID] = append(offsets[:i], offsets[i+1:]...)
			return true
		}
	}
	return false
}

func (r *Registry) isOffsetDone(g *GroupState, offset int64) bool {
	if offset >= g.NextAssignOffset {
		return false
	}
	for _, offsets := range g.InFlight {
		for _, o := range offsets {
			if o == offset {
				return false
			}
		}
	}
	return true
}

func (r *Registry) Snapshot() RegistryData {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.data
}

func (r *Registry) GroupState(topic, groupID string) *GroupState {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := groupKey(topic, groupID)
	g, ok := r.data.Groups[key]
	if !ok {
		return nil
	}
	copy := *g
	copy.InFlight = make(map[string][]int64)
	for k, v := range g.InFlight {
		copy.InFlight[k] = append([]int64(nil), v...)
	}
	return &copy
}
