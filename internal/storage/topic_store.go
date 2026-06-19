package storage

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// TopicStore — append-only файловое хранилище сообщений по топикам.
type TopicStore struct {
	dir string
	mu  sync.RWMutex
}

type StoredMessage struct {
	Offset  int64  `json:"offset"`
	Payload string `json:"payload"`
}

func NewTopicStore(dir string) (*TopicStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &TopicStore{dir: dir}, nil
}

func (s *TopicStore) topicPath(topic string) string {
	return filepath.Join(s.dir, topic+".log")
}

// Append записывает сообщение в конец файла топика и возвращает offset.
func (s *TopicStore) Append(topic, payload string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	path := s.topicPath(topic)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	offset, err := s.countLinesLocked(topic)
	if err != nil {
		return 0, err
	}

	line, err := json.Marshal(StoredMessage{Offset: offset, Payload: payload})
	if err != nil {
		return 0, err
	}
	if _, err := f.Write(append(line, '\n')); err != nil {
		return 0, err
	}
	return offset, nil
}

func (s *TopicStore) countLinesLocked(topic string) (int64, error) {
	path := s.topicPath(topic)
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	defer f.Close()

	var count int64
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		count++
	}
	return count, scanner.Err()
}

// Count возвращает количество сообщений в топике.
func (s *TopicStore) Count(topic string) (int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.countLinesLocked(topic)
}

// Read читает сообщения начиная с offset, не более limit штук.
func (s *TopicStore) Read(topic string, from int64, limit int) ([]StoredMessage, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	path := s.topicPath(topic)
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()

	var result []StoredMessage
	var current int64
	scanner := bufio.NewScanner(scannerBuffer(f))
	for scanner.Scan() {
		if current >= from {
			var msg StoredMessage
			if err := json.Unmarshal(scanner.Bytes(), &msg); err != nil {
				return nil, fmt.Errorf("parse line %d: %w", current, err)
			}
			result = append(result, msg)
			if len(result) >= limit {
				break
			}
		}
		current++
	}
	return result, scanner.Err()
}

func scannerBuffer(f *os.File) *os.File {
	return f
}
