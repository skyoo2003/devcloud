// SPDX-License-Identifier: Apache-2.0

package azurequeue

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

var (
	ErrQueueNotFound      = errors.New("QueueNotFound")
	ErrQueueAlreadyExists = errors.New("QueueAlreadyExists")
	ErrMessageNotFound    = errors.New("MessageNotFound")
	ErrPopReceiptMismatch = errors.New("PopReceiptMismatch")
	ErrInvalidQueueName   = errors.New("InvalidQueueName")
	ErrMetadataMismatch   = errors.New("queue exists with other metadata")
)

type QueueMessage struct {
	ID              string
	Text            string
	InsertionTime   time.Time
	ExpirationTime  time.Time
	PopReceipt      string
	TimeNextVisible time.Time
	DequeueCount    int
}

type Queue struct {
	Name     string
	Account  string
	Metadata map[string]string
	Messages []*QueueMessage
}

type Store struct {
	mu      sync.RWMutex
	baseDir string
	queues  map[string]*Queue // key: "account/queue"
}

func NewStore(baseDir string) *Store {
	abs, err := filepath.Abs(baseDir)
	if err != nil {
		abs = filepath.Clean(baseDir)
	}
	cleaned := filepath.Clean(abs)
	_ = os.MkdirAll(cleaned, 0755)
	return &Store{
		baseDir: cleaned,
		queues:  make(map[string]*Queue),
	}
}

func randomID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *Store) queueKey(account, queue string) string {
	if account == "" {
		account = "devstoreaccount1"
	}
	return account + "/" + queue
}

func (s *Store) CreateQueue(account, queue string, metadata map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if queue == "" || strings.Contains(queue, "/") || strings.Contains(queue, "\\") || strings.Contains(queue, "..") {
		return ErrInvalidQueueName
	}

	key := s.queueKey(account, queue)
	if q, exists := s.queues[key]; exists {
		if !maps.Equal(q.Metadata, metadata) {
			return ErrMetadataMismatch
		}
		return ErrQueueAlreadyExists
	}

	if metadata == nil {
		metadata = make(map[string]string)
	}
	s.queues[key] = &Queue{
		Name:     queue,
		Account:  account,
		Metadata: metadata,
		Messages: make([]*QueueMessage, 0),
	}
	return nil
}

func (s *Store) DeleteQueue(account, queue string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := s.queueKey(account, queue)
	if _, exists := s.queues[key]; !exists {
		return ErrQueueNotFound
	}
	delete(s.queues, key)
	return nil
}

func (s *Store) ListQueues(account, prefix string) ([]*Queue, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if account == "" {
		account = "devstoreaccount1"
	}
	var res []*Queue
	accPrefix := account + "/"
	for k, q := range s.queues {
		if strings.HasPrefix(k, accPrefix) {
			if prefix == "" || strings.HasPrefix(q.Name, prefix) {
				res = append(res, q)
			}
		}
	}
	slices.SortFunc(res, func(a, b *Queue) int { return strings.Compare(a.Name, b.Name) })
	return res, nil
}

func (s *Store) GetQueueMetadata(account, queue string) (map[string]string, int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	key := s.queueKey(account, queue)
	q, exists := s.queues[key]
	if !exists {
		return nil, 0, ErrQueueNotFound
	}

	now := time.Now().UTC()
	count := 0
	for _, m := range q.Messages {
		if m.ExpirationTime.After(now) {
			count++
		}
	}
	return q.Metadata, count, nil
}

func (s *Store) SetQueueMetadata(account, queue string, meta map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := s.queueKey(account, queue)
	q, exists := s.queues[key]
	if !exists {
		return ErrQueueNotFound
	}
	q.Metadata = meta
	return nil
}

// PutMessage adds a message. With a negative ttl it does not expire.
func (s *Store) PutMessage(account, queue, text string, visibilityTimeout, ttl time.Duration) (*QueueMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := s.queueKey(account, queue)
	q, exists := s.queues[key]
	if !exists {
		return nil, ErrQueueNotFound
	}

	now := time.Now().UTC()
	expires := now.Add(ttl)
	if ttl < 0 {
		expires = time.Date(9999, time.December, 31, 23, 59, 59, 0, time.UTC)
	}
	msg := &QueueMessage{
		ID:              randomID(),
		Text:            text,
		InsertionTime:   now,
		ExpirationTime:  expires,
		PopReceipt:      randomID(),
		TimeNextVisible: now.Add(visibilityTimeout),
		DequeueCount:    0,
	}
	q.Messages = append(q.Messages, msg)
	return msg, nil
}

func (s *Store) GetMessages(account, queue string, numMessages int, visibilityTimeout time.Duration) ([]QueueMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := s.queueKey(account, queue)
	q, exists := s.queues[key]
	if !exists {
		return nil, ErrQueueNotFound
	}

	now := time.Now().UTC()
	var visible []QueueMessage
	for _, m := range q.Messages {
		if m.ExpirationTime.After(now) && !m.TimeNextVisible.After(now) {
			m.DequeueCount++
			m.PopReceipt = randomID()
			m.TimeNextVisible = now.Add(visibilityTimeout)
			visible = append(visible, *m)
			if len(visible) >= numMessages {
				break
			}
		}
	}
	return visible, nil
}

func (s *Store) PeekMessages(account, queue string, numMessages int) ([]QueueMessage, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	key := s.queueKey(account, queue)
	q, exists := s.queues[key]
	if !exists {
		return nil, ErrQueueNotFound
	}

	now := time.Now().UTC()
	var visible []QueueMessage
	for _, m := range q.Messages {
		if m.ExpirationTime.After(now) && !m.TimeNextVisible.After(now) {
			visible = append(visible, *m)
			if len(visible) >= numMessages {
				break
			}
		}
	}
	return visible, nil
}

// findMessage returns a queue and the index of the message that the receipt is
// for. The caller holds the lock.
func (s *Store) findMessage(account, queue, messageID, popReceipt string) (*Queue, int, error) {
	q, exists := s.queues[s.queueKey(account, queue)]
	if !exists {
		return nil, 0, ErrQueueNotFound
	}
	now := time.Now().UTC()
	i := slices.IndexFunc(q.Messages, func(m *QueueMessage) bool { return m.ID == messageID && m.ExpirationTime.After(now) })
	if i < 0 {
		return nil, 0, ErrMessageNotFound
	}
	if q.Messages[i].PopReceipt != popReceipt {
		return nil, 0, ErrPopReceiptMismatch
	}
	return q, i, nil
}

func (s *Store) DeleteMessage(account, queue, messageID, popReceipt string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	q, i, err := s.findMessage(account, queue, messageID, popReceipt)
	if err != nil {
		return err
	}
	q.Messages = slices.Delete(q.Messages, i, i+1)
	return nil
}

// UpdateMessage gives a message a new receipt and visibility timeout, and a new
// text unless text is nil.
func (s *Store) UpdateMessage(account, queue, messageID, popReceipt string, text *string, visibilityTimeout time.Duration) (QueueMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	q, i, err := s.findMessage(account, queue, messageID, popReceipt)
	if err != nil {
		return QueueMessage{}, err
	}
	m := q.Messages[i]
	if text != nil {
		m.Text = *text
	}
	m.PopReceipt = randomID()
	m.TimeNextVisible = time.Now().UTC().Add(visibilityTimeout)
	return *m, nil
}

func (s *Store) ClearMessages(account, queue string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := s.queueKey(account, queue)
	q, exists := s.queues[key]
	if !exists {
		return ErrQueueNotFound
	}
	q.Messages = make([]*QueueMessage, 0)
	return nil
}
