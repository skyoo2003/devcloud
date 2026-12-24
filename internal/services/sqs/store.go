// SPDX-License-Identifier: Apache-2.0

package sqs

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Sentinel errors.
var (
	ErrQueueAlreadyExists = errors.New("queue already exists")
	ErrQueueNotFound      = errors.New("queue not found")
	ErrReceiptInvalid     = errors.New("receipt handle is invalid")
	ErrSourceNotDLQ       = errors.New("source queue is not configured as a dead-letter queue")
	ErrTaskNotFound       = errors.New("message move task not found")
	ErrTaskNotCancellable = errors.New("message move task is not running and cannot be cancelled")
	ErrAmbiguousDest      = errors.New("DestinationArn is required because the dead-letter queue has more than one source queue")
)

// QueueInfo holds metadata about an SQS queue.
type QueueInfo struct {
	Name      string
	URL       string
	AccountID string
	CreatedAt time.Time
}

// MessageAttribute represents a single SQS message attribute.
type MessageAttribute struct {
	DataType    string
	StringValue string
	BinaryValue []byte
}

// Message represents a single SQS message.
type Message struct {
	MessageID         string
	Body              string
	MD5OfBody         string
	ReceiptHandle     string
	SentTimestamp     time.Time
	MessageAttributes map[string]MessageAttribute

	// FIFO fields
	MessageGroupID         string
	MessageDeduplicationID string
	SequenceNumber         string

	// invisibleUntil tracks when the message becomes visible again after a receive.
	invisibleUntil time.Time
	// deleted marks the message as permanently removed.
	deleted bool
	// receiveCount tracks how many times the message has been received.
	receiveCount int
}

// queue is an internal per-queue data structure.
type queue struct {
	info       QueueInfo
	messages   []*Message
	attributes map[string]string
	mu         sync.Mutex
	changed    chan struct{} // closed by wake, then replaced

	// Tags support
	tags map[string]string

	// DLQ support
	MaxReceiveCount     int
	DeadLetterTargetArn string

	// FIFO support
	IsFIFO            bool
	ContentBasedDedup bool
	dedupCache        map[string]time.Time // deduplicationID -> sent time
	seqCounter        int64
}

// wake releases every receive waiting on q. Call it, holding q.mu, after any
// change that can make a message visible sooner. A visibility timeout running
// out needs no call: waiters watch the clock for that.
func (q *queue) wake() {
	close(q.changed)
	q.changed = make(chan struct{})
}

// QueueStore is a thread-safe in-memory store for SQS queues.
type QueueStore struct {
	mu          sync.RWMutex
	queues      map[string]*queue    // key: "accountID/queueName"
	moveTasks   map[string]*moveTask // key: task handle
	moveTaskSeq int64                // monotonic sequence for deterministic move-task ordering
	port        int                  // HTTP port for queue-URL construction

	draining  context.Context // done while receives must not wait
	stopWaits context.CancelFunc
}

// NewQueueStore creates and returns an empty QueueStore bound to the given
// HTTP port, which is used when building queue URLs. Pass 0 to accept the
// default (4747).
func NewQueueStore(port int) *QueueStore {
	if port <= 0 {
		port = 4747
	}
	draining, stopWaits := context.WithCancel(context.Background())
	return &QueueStore{
		queues:    make(map[string]*queue),
		moveTasks: make(map[string]*moveTask),
		port:      port,
		draining:  draining,
		stopWaits: stopWaits,
	}
}

// drain makes receives return without waiting until resume is called.
func (s *QueueStore) drain() (resume func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopWaits()
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.draining, s.stopWaits = context.WithCancel(context.Background())
	}
}

func queueKey(accountID, name string) string {
	return accountID + "/" + name
}

// QueueURL returns the canonical queue URL for the given account and queue
// name, honoring the configured server port.
func (s *QueueStore) QueueURL(accountID, name string) string {
	return fmt.Sprintf("http://localhost:%d/%s/%s", s.port, accountID, name)
}

// CreateQueue creates a new queue with the given name under accountID.
// Returns ErrQueueAlreadyExists if the queue already exists.
func (s *QueueStore) CreateQueue(name, accountID string) error {
	return s.CreateQueueWithAttributes(name, accountID, nil)
}

// CreateQueueWithAttributes creates a new queue with the given name, accountID, and initial attributes.
// Returns ErrQueueAlreadyExists if the queue already exists.
func (s *QueueStore) CreateQueueWithAttributes(name, accountID string, attrs map[string]string) error {
	key := queueKey(accountID, name)

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.queues[key]; exists {
		return ErrQueueAlreadyExists
	}

	isFIFO := strings.HasSuffix(name, ".fifo")
	contentBasedDedup := false
	if attrs != nil {
		if v, ok := attrs["FifoQueue"]; ok && v == "true" {
			isFIFO = true
		}
		if v, ok := attrs["ContentBasedDeduplication"]; ok && v == "true" {
			contentBasedDedup = true
		}
	}

	q := &queue{
		info: QueueInfo{
			Name:      name,
			URL:       s.QueueURL(accountID, name),
			AccountID: accountID,
			CreatedAt: time.Now(),
		},
		messages:          make([]*Message, 0),
		changed:           make(chan struct{}),
		attributes:        make(map[string]string),
		tags:              make(map[string]string),
		IsFIFO:            isFIFO,
		ContentBasedDedup: contentBasedDedup,
		dedupCache:        make(map[string]time.Time),
	}

	// Preserve queue settings, including the visibility window consumers use.
	for key, value := range attrs {
		q.attributes[key] = value
	}
	// Store FIFO attributes so GetQueueAttributes returns them
	if isFIFO {
		q.attributes["FifoQueue"] = "true"
	}
	if contentBasedDedup {
		q.attributes["ContentBasedDeduplication"] = "true"
	}

	s.queues[key] = q
	return nil
}

// DeleteQueue removes the queue identified by name and accountID.
// Returns ErrQueueNotFound if it does not exist.
func (s *QueueStore) DeleteQueue(name, accountID string) error {
	key := queueKey(accountID, name)

	s.mu.Lock()
	q, exists := s.queues[key]
	delete(s.queues, key)
	s.mu.Unlock()

	if !exists {
		return ErrQueueNotFound
	}

	q.mu.Lock()
	q.wake() // waiting receives find the queue gone
	q.mu.Unlock()
	return nil
}

// ListQueues returns the QueueInfo for all queues belonging to accountID whose
// name starts with prefix. An empty prefix matches all queues.
func (s *QueueStore) ListQueues(accountID, prefix string) []QueueInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var result []QueueInfo
	for _, q := range s.queues {
		if q.info.AccountID != accountID {
			continue
		}
		if prefix != "" && !strings.HasPrefix(q.info.Name, prefix) {
			continue
		}
		result = append(result, q.info)
	}
	return result
}

// GetQueueUrl returns the URL for the named queue under accountID.
// Returns ErrQueueNotFound if it does not exist.
func (s *QueueStore) GetQueueUrl(name, accountID string) (string, error) {
	key := queueKey(accountID, name)

	s.mu.RLock()
	defer s.mu.RUnlock()

	q, exists := s.queues[key]
	if !exists {
		return "", ErrQueueNotFound
	}
	return q.info.URL, nil
}

// randomID generates a cryptographically random hex string of n bytes.
func randomID(n int) string {
	b := make([]byte, n)
	rand.Read(b) //nolint:errcheck
	return hex.EncodeToString(b)
}

// md5Hex returns the hex-encoded MD5 of s.
func md5Hex(s string) string {
	sum := md5.Sum([]byte(s))
	return fmt.Sprintf("%x", sum)
}

// sha256Hex returns the hex-encoded SHA-256 of s.
func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// SendMessage enqueues a message onto the named queue.
// Returns the generated MessageID and ErrQueueNotFound if the queue does not exist.
func (s *QueueStore) SendMessage(queueName, accountID, body string) (string, error) {
	return s.SendMessageWithAttributes(queueName, accountID, body, nil)
}

// SendMessageFIFOOptions holds FIFO-specific send options.
type SendMessageFIFOOptions struct {
	MessageGroupID         string
	MessageDeduplicationID string
}

// SendMessageWithAttributes enqueues a message with optional message attributes.
func (s *QueueStore) SendMessageWithAttributes(queueName, accountID, body string, attrs map[string]MessageAttribute) (string, error) {
	return s.SendMessageFull(queueName, accountID, body, attrs, SendMessageFIFOOptions{})
}

// SendMessageFull enqueues a message with all options (attributes + FIFO fields).
func (s *QueueStore) SendMessageFull(queueName, accountID, body string, attrs map[string]MessageAttribute, fifoOpts SendMessageFIFOOptions) (string, error) {
	key := queueKey(accountID, queueName)

	s.mu.RLock()
	q, exists := s.queues[key]
	s.mu.RUnlock()

	if !exists {
		return "", ErrQueueNotFound
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	// FIFO deduplication logic
	if q.IsFIFO {
		dedupID := fifoOpts.MessageDeduplicationID
		if dedupID == "" && q.ContentBasedDedup {
			dedupID = sha256Hex(body)
		}
		if dedupID != "" {
			cacheID := dedupID
			if q.attributes["DeduplicationScope"] == "messageGroup" {
				encoded, _ := json.Marshal([]string{fifoOpts.MessageGroupID, dedupID})
				cacheID = string(encoded)
			}
			// Clean up expired dedup cache entries (5 min window)
			now := time.Now()
			for k, t := range q.dedupCache {
				if now.Sub(t) > 5*time.Minute {
					delete(q.dedupCache, k)
				}
			}
			if sentAt, found := q.dedupCache[cacheID]; found {
				if time.Since(sentAt) < 5*time.Minute {
					// Duplicate: return success without enqueuing
					return randomID(16), nil
				}
			}
			q.dedupCache[cacheID] = now
		}
	}

	msgID := randomID(16)
	q.seqCounter++
	seqNum := fmt.Sprintf("%020d", q.seqCounter)

	msg := &Message{
		MessageID:              msgID,
		Body:                   body,
		MD5OfBody:              md5Hex(body),
		ReceiptHandle:          randomID(32),
		SentTimestamp:          time.Now(),
		MessageAttributes:      attrs,
		MessageGroupID:         fifoOpts.MessageGroupID,
		MessageDeduplicationID: fifoOpts.MessageDeduplicationID,
		SequenceNumber:         seqNum,
	}

	q.messages = append(q.messages, msg)
	q.wake()

	return msgID, nil
}

// GetQueueAttributes returns attributes for the named queue.
func (s *QueueStore) GetQueueAttributes(queueName, accountID string, attributeNames []string) (map[string]string, error) {
	key := queueKey(accountID, queueName)

	s.mu.RLock()
	q, exists := s.queues[key]
	s.mu.RUnlock()

	if !exists {
		return nil, ErrQueueNotFound
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	// Count visible messages
	now := time.Now()
	approxVisible := 0
	approxNotVisible := 0
	for _, msg := range q.messages {
		if msg.deleted {
			continue
		}
		if now.Before(msg.invisibleUntil) {
			approxNotVisible++
		} else {
			approxVisible++
		}
	}

	all := false
	requested := make(map[string]bool)
	for _, n := range attributeNames {
		if n == "All" {
			all = true
			break
		}
		requested[n] = true
	}

	result := make(map[string]string)

	// Built-in computed attributes
	builtIn := map[string]string{
		"QueueArn":                              fmt.Sprintf("arn:aws:sqs:us-east-1:%s:%s", accountID, queueName),
		"ApproximateNumberOfMessages":           fmt.Sprintf("%d", approxVisible),
		"ApproximateNumberOfMessagesNotVisible": fmt.Sprintf("%d", approxNotVisible),
		"CreatedTimestamp":                      fmt.Sprintf("%d", q.info.CreatedAt.Unix()),
		"LastModifiedTimestamp":                 fmt.Sprintf("%d", q.info.CreatedAt.Unix()),
		"VisibilityTimeout":                     "30",
		"MaximumMessageSize":                    "262144",
		"MessageRetentionPeriod":                "345600",
		"DelaySeconds":                          "0",
		"ReceiveMessageWaitTimeSeconds":         "0",
	}

	// Override built-in defaults with stored attributes
	for k, v := range q.attributes {
		builtIn[k] = v
	}

	for k, v := range builtIn {
		if all || requested[k] {
			result[k] = v
		}
	}

	return result, nil
}

// SetQueueAttributes sets attributes on the named queue.
func (s *QueueStore) SetQueueAttributes(queueName, accountID string, attrs map[string]string) error {
	key := queueKey(accountID, queueName)

	s.mu.RLock()
	q, exists := s.queues[key]
	s.mu.RUnlock()

	if !exists {
		return ErrQueueNotFound
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	for k, v := range attrs {
		q.attributes[k] = v
		// Parse RedrivePolicy for DLQ support
		if k == "RedrivePolicy" {
			var policy struct {
				MaxReceiveCount     interface{} `json:"maxReceiveCount"`
				DeadLetterTargetArn string      `json:"deadLetterTargetArn"`
			}
			if err := json.Unmarshal([]byte(v), &policy); err == nil {
				q.DeadLetterTargetArn = policy.DeadLetterTargetArn
				switch n := policy.MaxReceiveCount.(type) {
				case float64:
					q.MaxReceiveCount = int(n)
				case string:
					_, _ = fmt.Sscanf(n, "%d", &q.MaxReceiveCount)
				}
			}
		}
	}
	return nil
}

// PurgeQueue removes all messages from the named queue.
func (s *QueueStore) PurgeQueue(queueName, accountID string) error {
	key := queueKey(accountID, queueName)

	s.mu.RLock()
	q, exists := s.queues[key]
	s.mu.RUnlock()

	if !exists {
		return ErrQueueNotFound
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	q.messages = make([]*Message, 0)
	return nil
}

// ReceiveMessage returns up to maxMessages visible messages from the queue,
// making them invisible for visibilityTimeout seconds.
// Returns ErrQueueNotFound if the queue does not exist.
func (s *QueueStore) ReceiveMessage(queueName, accountID string, maxMessages, visibilityTimeout int) ([]*Message, error) {
	key := queueKey(accountID, queueName)

	s.mu.RLock()
	q, exists := s.queues[key]
	s.mu.RUnlock()

	if !exists {
		return nil, ErrQueueNotFound
	}

	now := time.Now()
	invisibleUntil := now.Add(time.Duration(visibilityTimeout) * time.Second)

	q.mu.Lock()
	maxReceiveCount, dlqArn := q.MaxReceiveCount, q.DeadLetterTargetArn
	q.mu.Unlock()

	// Look up DLQ if configured
	var dlqQueue *queue
	if maxReceiveCount > 0 && dlqArn != "" {
		dlqName := arnToQueueName(dlqArn)
		if dlqName != "" {
			dlqKey := queueKey(accountID, dlqName)
			s.mu.RLock()
			dlqQueue = s.queues[dlqKey]
			s.mu.RUnlock()
		}
	}

	var result, dead []*Message
	q.mu.Lock()
	for _, msg := range q.messages {
		if len(result) >= maxMessages {
			break
		}
		if msg.deleted {
			continue
		}
		if now.Before(msg.invisibleUntil) {
			// Still within an active visibility window.
			continue
		}

		// Increment receive count
		msg.receiveCount++

		// Check DLQ threshold
		if maxReceiveCount > 0 && msg.receiveCount > maxReceiveCount && dlqQueue != nil {
			// Move to DLQ
			dead = append(dead, &Message{
				MessageID:         msg.MessageID,
				Body:              msg.Body,
				MD5OfBody:         msg.MD5OfBody,
				ReceiptHandle:     randomID(32),
				SentTimestamp:     msg.SentTimestamp,
				MessageAttributes: msg.MessageAttributes,
			})
			msg.deleted = true
			continue
		}

		// Make the message invisible for the requested duration.
		msg.invisibleUntil = invisibleUntil
		// Generate a fresh receipt handle each time the message is delivered.
		msg.ReceiptHandle = randomID(32)
		result = append(result, msg)
	}
	q.mu.Unlock()

	// Lock one queue at a time: the DLQ can be this queue, or have it as its own DLQ.
	if len(dead) > 0 {
		dlqQueue.mu.Lock()
		dlqQueue.messages = append(dlqQueue.messages, dead...)
		dlqQueue.wake()
		dlqQueue.mu.Unlock()
	}

	return result, nil
}

// ReceiveMessageWait is ReceiveMessage, except that it waits for a message when
// none is visible. It returns empty-handed after wait, when ctx ends, or when
// the store drains. A negative wait means the queue's own
// ReceiveMessageWaitTimeSeconds.
func (s *QueueStore) ReceiveMessageWait(ctx context.Context, queueName, accountID string, maxMessages, visibilityTimeout int, wait time.Duration) ([]*Message, error) {
	s.mu.RLock()
	q, exists := s.queues[queueKey(accountID, queueName)]
	draining := s.draining
	s.mu.RUnlock()
	if !exists {
		return nil, ErrQueueNotFound
	}
	if wait < 0 {
		q.mu.Lock()
		seconds, _ := strconv.Atoi(q.attributes["ReceiveMessageWaitTimeSeconds"])
		q.mu.Unlock()
		wait = time.Duration(seconds) * time.Second
	}
	deadline := time.Now().Add(wait)
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	defer context.AfterFunc(draining, cancel)()

	for {
		// Taken before looking, so a message that arrives in between is not missed.
		q.mu.Lock()
		changed := q.changed
		q.mu.Unlock()

		msgs, err := s.ReceiveMessage(queueName, accountID, maxMessages, visibilityTimeout)
		if err != nil || len(msgs) > 0 || ctx.Err() != nil {
			return msgs, err
		}

		visible := time.NewTimer(time.Until(q.nextVisible(deadline)))
		select {
		case <-changed:
		case <-visible.C:
		case <-ctx.Done():
			// No last look: the client may be gone, and would lose the message.
			visible.Stop()
			return nil, nil
		}
		visible.Stop()
	}
}

// nextVisible returns when the next in-flight message becomes visible again, or
// limit if that is sooner.
func (q *queue) nextVisible(limit time.Time) time.Time {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, msg := range q.messages {
		if !msg.deleted && msg.invisibleUntil.Before(limit) {
			limit = msg.invisibleUntil
		}
	}
	return limit
}

// arnToQueueName extracts queue name from an ARN like arn:aws:sqs:region:accountID:queueName.
func arnToQueueName(arn string) string {
	parts := strings.Split(arn, ":")
	if len(parts) < 6 {
		return ""
	}
	return parts[5]
}

// ChangeMessageVisibility changes the visibility timeout of a message.
func (s *QueueStore) ChangeMessageVisibility(accountID, queueName, receiptHandle string, visibilityTimeout int) error {
	key := queueKey(accountID, queueName)

	s.mu.RLock()
	q, exists := s.queues[key]
	s.mu.RUnlock()

	if !exists {
		return ErrQueueNotFound
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	for _, msg := range q.messages {
		if msg.ReceiptHandle == receiptHandle && !msg.deleted {
			msg.invisibleUntil = time.Now().Add(time.Duration(visibilityTimeout) * time.Second)
			q.wake()
			return nil
		}
	}
	return errors.New("message not found")
}

// DeleteMessage permanently removes the message identified by receiptHandle
// from the named queue.
// Returns ErrQueueNotFound or ErrReceiptInvalid on failure.
func (s *QueueStore) DeleteMessage(queueName, accountID, receiptHandle string) error {
	key := queueKey(accountID, queueName)

	s.mu.RLock()
	q, exists := s.queues[key]
	s.mu.RUnlock()

	if !exists {
		return ErrQueueNotFound
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	found := false
	for _, msg := range q.messages {
		if msg.ReceiptHandle == receiptHandle {
			msg.deleted = true
			found = true
			break
		}
	}

	if !found {
		return ErrReceiptInvalid
	}

	// Compact: remove all deleted messages to prevent unbounded growth.
	alive := q.messages[:0]
	for _, msg := range q.messages {
		if !msg.deleted {
			alive = append(alive, msg)
		}
	}
	// Nil out tail entries so deleted messages can be garbage collected.
	for i := len(alive); i < len(q.messages); i++ {
		q.messages[i] = nil
	}
	q.messages = alive

	return nil
}

// TagQueue adds or updates tags on the named queue.
func (s *QueueStore) TagQueue(queueName, accountID string, tags map[string]string) error {
	key := queueKey(accountID, queueName)

	s.mu.RLock()
	q, exists := s.queues[key]
	s.mu.RUnlock()

	if !exists {
		return ErrQueueNotFound
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	for k, v := range tags {
		q.tags[k] = v
	}
	return nil
}

// UntagQueue removes specified tag keys from the named queue.
func (s *QueueStore) UntagQueue(queueName, accountID string, tagKeys []string) error {
	key := queueKey(accountID, queueName)

	s.mu.RLock()
	q, exists := s.queues[key]
	s.mu.RUnlock()

	if !exists {
		return ErrQueueNotFound
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	for _, k := range tagKeys {
		delete(q.tags, k)
	}
	return nil
}

// ListQueueTags returns all tags for the named queue.
func (s *QueueStore) ListQueueTags(queueName, accountID string) (map[string]string, error) {
	key := queueKey(accountID, queueName)

	s.mu.RLock()
	q, exists := s.queues[key]
	s.mu.RUnlock()

	if !exists {
		return nil, ErrQueueNotFound
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	result := make(map[string]string, len(q.tags))
	for k, v := range q.tags {
		result[k] = v
	}
	return result, nil
}

// --- Dead-letter redrive (message move tasks) ---

// moveTask records a dead-letter redrive task. Redrive runs synchronously (in-memory),
// so a task is created already in the terminal COMPLETED state (there is no RUNNING phase).
type moveTask struct {
	Handle         string
	SourceArn      string
	DestinationArn string
	MaxRate        int    // MaxNumberOfMessagesPerSecond; 0 = unlimited
	Status         string // always "COMPLETED" (synchronous redrive)
	Moved          int
	StartedMillis  int64 // epoch milliseconds, matching AWS's StartedTimestamp (a Long)
	seq            int64 // monotonic insertion order; sole ordering key (StartedMillis can collide)
}

// maxTasksPerSource caps how many move-task records are retained per source queue,
// matching the ListMessageMoveTasks result cap so the registry stays bounded.
const maxTasksPerSource = 10

// sourceQueuesForDLQ returns the queues under accountID that name dlqName as their
// dead-letter target. The caller must hold s.mu (read or write); each candidate queue's
// own mutex is taken briefly to read its redrive target.
func (s *QueueStore) sourceQueuesForDLQ(dlqName, accountID string) []*queue {
	var out []*queue
	for _, q := range s.queues {
		if q.info.AccountID != accountID {
			continue
		}
		q.mu.Lock()
		target := arnToQueueName(q.DeadLetterTargetArn)
		q.mu.Unlock()
		if target == dlqName {
			out = append(out, q)
		}
	}
	return out
}

// ListDeadLetterSourceQueues returns the URLs of queues that use the named queue as
// their dead-letter target. Returns ErrQueueNotFound if the DLQ does not exist.
func (s *QueueStore) ListDeadLetterSourceQueues(dlqName, accountID string) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if _, ok := s.queues[queueKey(accountID, dlqName)]; !ok {
		return nil, ErrQueueNotFound
	}

	sources := s.sourceQueuesForDLQ(dlqName, accountID)
	urls := make([]string, 0, len(sources))
	for _, q := range sources {
		urls = append(urls, q.info.URL)
	}
	return urls, nil
}

// StartMessageMoveTask redrives messages out of a dead-letter queue (identified by
// sourceArn) into a destination queue. When destArn is empty, messages go to the first
// queue that references the DLQ as its dead-letter target. Returns the task handle.
func (s *QueueStore) StartMessageMoveTask(sourceArn, destArn string, maxRate int, accountID string) (string, error) {
	srcName := arnToQueueName(sourceArn)

	// Resolve the source and destination queue pointers under s.mu, then release it so the
	// drain/fill runs under only the per-queue locks — the store-wide lock must not be held
	// across a potentially large message move (it would block all other queues).
	s.mu.Lock()
	src, ok := s.queues[queueKey(accountID, srcName)]
	if !ok {
		s.mu.Unlock()
		return "", ErrQueueNotFound
	}

	sources := s.sourceQueuesForDLQ(srcName, accountID)
	if len(sources) == 0 {
		s.mu.Unlock()
		return "", ErrSourceNotDLQ
	}

	var dst *queue
	if destArn != "" {
		dst, ok = s.queues[queueKey(accountID, arnToQueueName(destArn))]
		if !ok {
			s.mu.Unlock()
			return "", ErrQueueNotFound
		}
	} else {
		// Without an explicit destination, messages go back to the source queue. Per-message
		// origin isn't tracked, so this is only unambiguous when the DLQ has a single source;
		// with multiple sources the caller must pass DestinationArn.
		if len(sources) > 1 {
			s.mu.Unlock()
			return "", ErrAmbiguousDest
		}
		dst = sources[0]
	}
	s.mu.Unlock()

	// ponytail: accepted — redrive runs synchronously with no RUNNING state or rate
	// limiting. Deliberate for a mock: synchronous is more test-deterministic than
	// async. Revisit only if timing fidelity is ever needed (goroutine + MaxRate throttle).
	// Lock only one queue at a time (drain the source, then fill the destination) to stay
	// deadlock-free with the source→DLQ path in ReceiveMessage.
	now := time.Now()
	src.mu.Lock()
	moved := make([]*Message, 0, len(src.messages))
	remaining := make([]*Message, 0)
	for _, m := range src.messages {
		if m.deleted {
			continue // compacted away, as before
		}
		if now.Before(m.invisibleUntil) {
			// In-flight (received but not yet deleted): leave it in the DLQ so the consumer's
			// receipt handle stays valid. Only available messages are redriven.
			remaining = append(remaining, m)
			continue
		}
		moved = append(moved, m)
	}
	src.messages = remaining
	src.mu.Unlock()

	dst.mu.Lock()
	for _, m := range moved {
		m.ReceiptHandle = randomID(32)
		m.invisibleUntil = time.Time{}
		m.receiveCount = 0
		m.deleted = false
		dst.messages = append(dst.messages, m)
	}
	dst.wake()
	dst.mu.Unlock()

	handle := randomID(16)
	s.mu.Lock()
	s.moveTaskSeq++
	s.moveTasks[handle] = &moveTask{
		Handle:         handle,
		SourceArn:      sourceArn,
		DestinationArn: destArn,
		MaxRate:        maxRate,
		Status:         "COMPLETED",
		Moved:          len(moved),
		StartedMillis:  now.UnixMilli(),
		seq:            s.moveTaskSeq,
	}
	// Retain only the most recent tasks per source so a long-running process that repeatedly
	// redrives the same source can't grow the registry without limit.
	s.pruneMoveTasks(sourceArn)
	s.mu.Unlock()
	return handle, nil
}

// sortedTasksForSource returns the move tasks for sourceArn, newest first (by insertion
// sequence, which is unique and monotonic — StartedMillis alone can collide). The caller
// must hold s.mu (read or write).
func (s *QueueStore) sortedTasksForSource(sourceArn string) []*moveTask {
	var out []*moveTask
	for _, t := range s.moveTasks {
		if t.SourceArn == sourceArn {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].seq > out[j].seq })
	return out
}

// pruneMoveTasks drops all but the most recent maxTasksPerSource tasks for sourceArn.
// The caller must hold s.mu (write).
func (s *QueueStore) pruneMoveTasks(sourceArn string) {
	forSource := s.sortedTasksForSource(sourceArn)
	if len(forSource) <= maxTasksPerSource {
		return
	}
	for _, t := range forSource[maxTasksPerSource:] {
		delete(s.moveTasks, t.Handle)
	}
}

// ListMessageMoveTasks returns copies of the move tasks for the given source ARN, newest
// first. Copies (not shared pointers) are returned so callers can read the fields without
// holding s.mu while CancelMessageMoveTask may mutate the live records. The result count is
// clamped to [1, maxTasksPerSource]; a non-positive maxResults defaults to 1 (AWS's default).
func (s *QueueStore) ListMessageMoveTasks(sourceArn string, maxResults int) []moveTask {
	if maxResults <= 0 {
		maxResults = 1
	}
	if maxResults > maxTasksPerSource {
		maxResults = maxTasksPerSource
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	forSource := s.sortedTasksForSource(sourceArn)
	if len(forSource) > maxResults {
		forSource = forSource[:maxResults]
	}
	out := make([]moveTask, len(forSource))
	for i, t := range forSource {
		out[i] = *t
	}
	return out
}

// CancelMessageMoveTask cancels the running task with the given handle and returns the number
// of messages already moved. Returns ErrTaskNotFound if the handle is unknown, or
// ErrTaskNotCancellable if the task is not RUNNING. Because redrive here is synchronous, tasks
// are always already COMPLETED, so — matching AWS, which only cancels RUNNING tasks — a cancel
// never succeeds.
func (s *QueueStore) CancelMessageMoveTask(handle string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.moveTasks[handle]
	if !ok {
		return 0, ErrTaskNotFound
	}
	if t.Status != "RUNNING" {
		return t.Moved, ErrTaskNotCancellable
	}
	t.Status = "CANCELLED"
	return t.Moved, nil
}
