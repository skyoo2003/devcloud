// SPDX-License-Identifier: Apache-2.0

package sqs

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Sentinel errors.
var (
	ErrQueueNotFound  error = &RequestError{"AWS.SimpleQueueService.NonExistentQueue", "The specified queue does not exist."}
	ErrReceiptInvalid error = &RequestError{"ReceiptHandleIsInvalid", "The input receipt handle is invalid."}

	ErrSourceNotDLQ       = errors.New("source queue is not configured as a dead-letter queue")
	ErrTaskNotFound       = errors.New("message move task not found")
	ErrTaskNotCancellable = errors.New("message move task is not running and cannot be cancelled")
	ErrAmbiguousDest      = errors.New("DestinationArn is required because the dead-letter queue has more than one source queue")
)

// RequestError is a refusal with the code and message that AWS gives.
type RequestError struct{ Code, Message string }

func (e *RequestError) Error() string { return e.Message }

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

	// invisibleUntil is when a delay or a visibility timeout ends.
	invisibleUntil time.Time
	// deleted marks the message as permanently removed.
	deleted bool
	// receiveCount is how often this queue has delivered the message, and
	// earlierReceives how often the queues it was dead-lettered from did.
	receiveCount    int
	earlierReceives int
	firstReceived   time.Time
}

func (m *Message) receives() int { return m.earlierReceives + m.receiveCount }

// queue is an internal per-queue data structure.
type queue struct {
	info       QueueInfo
	secret     string // signs receipt handles
	messages   []*Message
	attributes map[string]string
	mu         sync.Mutex
	changed    chan struct{} // closed by wake, then replaced

	// Tags support
	tags map[string]string

	// DLQ support
	MaxReceiveCount     int
	DeadLetterTargetArn string
	deadLettering       sync.Mutex // held over a move, so moves arrive in order; taken before any mu

	// FIFO support
	IsFIFO     bool
	dedupCache map[string]time.Time // deduplicationID -> sent time
	seqCounter int64
}

// seconds returns a queue attribute as a duration. The caller holds q.mu.
func (q *queue) seconds(attribute string, unset int) time.Duration {
	n, err := strconv.Atoi(q.attributes[attribute])
	if err != nil {
		n = unset
	}
	return time.Duration(n) * time.Second
}

// add appends msg, numbering it if the queue is FIFO. The caller holds q.mu.
func (q *queue) add(msg *Message) {
	msg.SequenceNumber = ""
	if q.IsFIFO {
		q.seqCounter++
		msg.SequenceNumber = fmt.Sprintf("%020d", q.seqCounter)
	}
	q.messages = append(q.messages, msg)
}

// checkSend reports what the queue's type does not allow. The caller holds q.mu.
func (q *queue) checkSend(opts SendMessageFIFOOptions) error {
	if d := opts.DelaySeconds; d != nil {
		reason := ""
		if *d < 0 || *d > maxDelaySeconds {
			reason = fmt.Sprintf("DelaySeconds must be >= 0 and <= %d.", maxDelaySeconds)
		} else if q.IsFIFO && *d > 0 {
			reason = "The request include parameter that is not valid for this queue type."
		}
		if reason != "" {
			return &RequestError{"InvalidParameterValue", fmt.Sprintf("Value %d for parameter DelaySeconds is invalid. Reason: %s", *d, reason)}
		}
	}
	if q.IsFIFO && opts.MessageGroupID == "" {
		return &RequestError{"MissingParameter", "The request must contain the parameter MessageGroupId."}
	}
	if q.IsFIFO && opts.MessageDeduplicationID == "" && q.attributes["ContentBasedDeduplication"] != "true" {
		return &RequestError{"InvalidParameterValue", "The queue should either have ContentBasedDeduplication enabled or MessageDeduplicationId provided explicitly"}
	}
	return nil
}

// receiptHandle returns a new handle for a message. It is signed, so that a
// handle of a message that is gone can be told from one never issued.
func (q *queue) receiptHandle(messageID string) string {
	handle := messageID + randomID(8)
	return handle + q.sign(handle)
}

func (q *queue) sign(handle string) string { return sha256Hex(q.secret + handle)[:16] }

// messageByHandle returns the message a receipt handle refers to, or nil if it
// is gone or was received again since. The caller holds q.mu.
func (q *queue) messageByHandle(handle string) (*Message, error) {
	if len(handle) != 64 || q.sign(handle[:48]) != handle[48:] {
		return nil, ErrReceiptInvalid
	}
	for _, msg := range q.messages {
		if msg.deleted || msg.MessageID != handle[:32] {
			continue
		}
		current := msg.ReceiptHandle == handle
		if q.IsFIFO && (!current || !time.Now().Before(msg.invisibleUntil)) {
			return nil, &RequestError{"InvalidParameterValue", fmt.Sprintf("Value %s for parameter ReceiptHandle is invalid. Reason: The receipt handle has expired.", handle)}
		}
		if current {
			return msg, nil
		}
	}
	return nil, nil
}

// wake releases every receive waiting on q. Call it, holding q.mu, after any
// change that can make a message visible sooner. A delay or visibility timeout
// running out needs no call: waiters watch the clock for that.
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
func (s *QueueStore) CreateQueue(name, accountID string) error {
	return s.CreateQueueWithAttributes(name, accountID, nil)
}

// CreateQueueWithAttributes creates a new queue with the given name, accountID, and initial attributes.
func (s *QueueStore) CreateQueueWithAttributes(name, accountID string, attrs map[string]string) error {
	return s.CreateTaggedQueue(name, accountID, attrs, nil)
}

// CreateTaggedQueue creates a new queue. If the queue exists, it succeeds without
// a change, unless an attribute or the tags given differ from those of the queue.
func (s *QueueStore) CreateTaggedQueue(name, accountID string, attrs, tags map[string]string) error {
	key := queueKey(accountID, name)

	s.mu.Lock()
	defer s.mu.Unlock()

	if q, exists := s.queues[key]; exists {
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.checkSame(attrs, tags)
	}

	if err := checkTags(name, tags, len(tags)); err != nil {
		return err
	}
	isFIFO := strings.HasSuffix(name, ".fifo")
	if attrs["FifoQueue"] == "true" {
		isFIFO = true
	}

	q := &queue{
		info: QueueInfo{
			Name:      name,
			URL:       s.QueueURL(accountID, name),
			AccountID: accountID,
			CreatedAt: time.Now(),
		},
		secret:     randomID(16),
		messages:   make([]*Message, 0),
		changed:    make(chan struct{}),
		attributes: make(map[string]string),
		tags:       make(map[string]string),
		IsFIFO:     isFIFO,
		dedupCache: make(map[string]time.Time),
	}

	if err := q.setAttributes(attrs); err != nil {
		return err
	}
	// Store FIFO attributes so GetQueueAttributes returns them
	if isFIFO {
		q.attributes["FifoQueue"] = "true"
	}
	maps.Copy(q.tags, tags)

	s.queues[key] = q
	return nil
}

// defaultAttributes are the values of attributes that were never set.
var defaultAttributes = map[string]string{
	"VisibilityTimeout":             "30",
	"MaximumMessageSize":            "1048576",
	"MessageRetentionPeriod":        "345600",
	"DelaySeconds":                  "0",
	"ReceiveMessageWaitTimeSeconds": "0",
}

// unreportedDefaults are defaults that GetQueueAttributes leaves out.
var unreportedDefaults = map[string]string{
	"FifoQueue":                    "false",
	"ContentBasedDeduplication":    "false",
	"DeduplicationScope":           "queue",
	"FifoThroughputLimit":          "perQueue",
	"KmsDataKeyReusePeriodSeconds": "300",
	"SqsManagedSseEnabled":         "true",
}

// checkSame reports a difference between q and what a CreateQueue asks for. The
// caller holds q.mu.
func (q *queue) checkSame(attrs, tags map[string]string) error {
	const exists = "A queue already exists with the same name and a different value for "
	for _, name := range slices.Sorted(maps.Keys(attrs)) {
		have, ok := q.attributes[name]
		if !ok {
			have = defaultAttributes[name] + unreportedDefaults[name]
		}
		if have != attrs[name] && !samePolicy(have, attrs[name]) {
			return &RequestError{"QueueAlreadyExists", exists + "attribute " + name}
		}
	}
	if len(tags) > 0 && !maps.Equal(tags, q.tags) {
		return &RequestError{"QueueAlreadyExists", exists + "tags"}
	}
	return nil
}

// samePolicy reports whether a and b are JSON documents that differ at most in
// layout and in statement IDs, which AWS does not compare.
func samePolicy(a, b string) bool {
	var documents [2]map[string]any
	for i, text := range []string{a, b} {
		if json.Unmarshal([]byte(text), &documents[i]) != nil {
			return false
		}
		statements, _ := documents[i]["Statement"].([]any)
		for _, statement := range statements {
			if fields, ok := statement.(map[string]any); ok {
				delete(fields, "Sid")
			}
		}
	}
	return reflect.DeepEqual(documents[0], documents[1])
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

// md5OfAttributes returns the digest of message attributes that SDKs verify, or
// "" if there are none.
func md5OfAttributes(attrs map[string]MessageAttribute) string {
	if len(attrs) == 0 {
		return ""
	}
	var data []byte
	add := func(field string) {
		data = binary.BigEndian.AppendUint32(data, uint32(len(field)))
		data = append(data, field...)
	}
	for _, name := range slices.Sorted(maps.Keys(attrs)) {
		attr := attrs[name]
		add(name)
		add(attr.DataType)
		if strings.HasPrefix(attr.DataType, "Binary") {
			data = append(data, 2)
			add(string(attr.BinaryValue))
		} else {
			data = append(data, 1)
			add(attr.StringValue)
		}
	}
	return md5Hex(string(data))
}

// SendMessage enqueues a message onto the named queue.
// Returns the generated MessageID and ErrQueueNotFound if the queue does not exist.
func (s *QueueStore) SendMessage(queueName, accountID, body string) (string, error) {
	return s.SendMessageWithAttributes(queueName, accountID, body, nil)
}

const maxDelaySeconds = 900

// SendMessageFIFOOptions holds the FIFO identifiers and the delay of a send.
type SendMessageFIFOOptions struct {
	MessageGroupID         string
	MessageDeduplicationID string
	DelaySeconds           *int // nil means the queue's own delay
}

// CheckSend returns the error a send with these options would get.
func (s *QueueStore) CheckSend(queueName, accountID string, opts SendMessageFIFOOptions) error {
	s.mu.RLock()
	q, exists := s.queues[queueKey(accountID, queueName)]
	s.mu.RUnlock()
	if !exists {
		return ErrQueueNotFound
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.checkSend(opts)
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

	if err := q.checkSend(fifoOpts); err != nil {
		return "", err
	}
	now := time.Now()
	delay := q.seconds("DelaySeconds", 0)
	dedupID := fifoOpts.MessageDeduplicationID

	// FIFO deduplication logic
	if q.IsFIFO {
		if dedupID == "" {
			dedupID = sha256Hex(body)
		}
		cacheID := dedupID
		if q.attributes["DeduplicationScope"] == "messageGroup" {
			encoded, _ := json.Marshal([]string{fifoOpts.MessageGroupID, dedupID})
			cacheID = string(encoded)
		}
		// Clean up expired dedup cache entries (5 min window)
		for k, t := range q.dedupCache {
			if now.Sub(t) > 5*time.Minute {
				delete(q.dedupCache, k)
			}
		}
		if sentAt, found := q.dedupCache[cacheID]; found {
			if now.Sub(sentAt) < 5*time.Minute {
				// Duplicate: return success without enqueuing
				return randomID(16), nil
			}
		}
		q.dedupCache[cacheID] = now
	} else if fifoOpts.DelaySeconds != nil {
		delay = time.Duration(*fifoOpts.DelaySeconds) * time.Second
	}

	msgID := randomID(16)
	msg := &Message{
		MessageID:              msgID,
		Body:                   body,
		MD5OfBody:              md5Hex(body),
		SentTimestamp:          now,
		MessageAttributes:      attrs,
		MessageGroupID:         fifoOpts.MessageGroupID,
		MessageDeduplicationID: dedupID,
		invisibleUntil:         now.Add(delay),
	}

	q.add(msg)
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
	approxDelayed := 0
	for _, msg := range q.messages {
		if msg.deleted {
			continue
		}
		switch {
		case !now.Before(msg.invisibleUntil):
			approxVisible++
		case msg.receives() == 0:
			approxDelayed++
		default:
			approxNotVisible++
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
		"ApproximateNumberOfMessagesDelayed":    fmt.Sprintf("%d", approxDelayed),
		"CreatedTimestamp":                      fmt.Sprintf("%d", q.info.CreatedAt.Unix()),
		"LastModifiedTimestamp":                 fmt.Sprintf("%d", q.info.CreatedAt.Unix()),
	}
	maps.Copy(builtIn, defaultAttributes)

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

	if v, ok := attrs["FifoQueue"]; ok && (v == "true") != q.IsFIFO {
		return &RequestError{"InvalidAttributeValue", "Invalid value for the parameter FifoQueue. Reason: Modifying queue type is not supported."}
	}
	return q.setAttributes(attrs)
}

// setAttributes changes the attributes of q. The caller holds q.mu.
func (q *queue) setAttributes(attrs map[string]string) error {
	if v, ok := attrs["RedrivePolicy"]; ok {
		var policy struct {
			MaxReceiveCount     any    `json:"maxReceiveCount"`
			DeadLetterTargetArn string `json:"deadLetterTargetArn"`
		}
		if v != "" && json.Unmarshal([]byte(v), &policy) != nil {
			return &RequestError{"InvalidAttributeValue", "Invalid value for the parameter RedrivePolicy. Reason: Redrive policy is not a valid JSON map."}
		}
		q.DeadLetterTargetArn, q.MaxReceiveCount = policy.DeadLetterTargetArn, 0
		switch n := policy.MaxReceiveCount.(type) {
		case float64:
			q.MaxReceiveCount = int(n)
		case string:
			q.MaxReceiveCount, _ = strconv.Atoi(n)
		}
	}
	for k, v := range attrs {
		if v == "" { // an empty value takes the attribute off the queue
			delete(q.attributes, k)
		} else {
			q.attributes[k] = v
		}
	}
	// On a FIFO queue a new delay also applies to messages already sent.
	if _, ok := attrs["DelaySeconds"]; ok && q.IsFIFO {
		for _, msg := range q.messages {
			if msg.receives() == 0 {
				msg.invisibleUntil = msg.SentTimestamp.Add(q.seconds("DelaySeconds", 0))
			}
		}
		q.wake()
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

// queueDefaultVisibility asks for the queue's own visibility timeout.
const queueDefaultVisibility = -1

// ReceiveMessage returns copies of up to maxMessages visible messages from the
// queue, making them invisible for visibilityTimeout seconds.
// Returns ErrQueueNotFound if the queue does not exist.
func (s *QueueStore) ReceiveMessage(queueName, accountID string, maxMessages, visibilityTimeout int) ([]*Message, error) {
	key := queueKey(accountID, queueName)

	s.mu.RLock()
	q, exists := s.queues[key]
	s.mu.RUnlock()

	if !exists {
		return nil, ErrQueueNotFound
	}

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

	if dlqQueue != nil {
		q.deadLettering.Lock()
		defer q.deadLettering.Unlock()
	}

	var result, dead []*Message
	blocked := make(map[string]bool) // FIFO groups with an earlier message still hidden
	q.mu.Lock()
	now := time.Now()
	visibility := time.Duration(visibilityTimeout) * time.Second
	if visibilityTimeout < 0 {
		visibility = q.seconds("VisibilityTimeout", 30)
	}
	for _, msg := range q.messages {
		if len(result) >= maxMessages {
			break
		}
		if msg.deleted {
			continue
		}
		if now.Before(msg.invisibleUntil) {
			// Still within a delay or an active visibility window.
			blocked[msg.MessageGroupID] = q.IsFIFO
			continue
		}
		if blocked[msg.MessageGroupID] {
			continue
		}

		// Increment receive count
		msg.receiveCount++

		// Check DLQ threshold
		if maxReceiveCount > 0 && msg.receiveCount > maxReceiveCount && dlqQueue != nil {
			// Move to DLQ
			moved := &Message{
				MessageID:              msg.MessageID,
				Body:                   msg.Body,
				MD5OfBody:              msg.MD5OfBody,
				SentTimestamp:          msg.SentTimestamp,
				MessageAttributes:      msg.MessageAttributes,
				MessageGroupID:         msg.MessageGroupID,
				MessageDeduplicationID: msg.MessageDeduplicationID,
				earlierReceives:        msg.receives() - 1, // this one was not delivered
				firstReceived:          msg.firstReceived,
			}
			if q.IsFIFO {
				// As on AWS: the move resets the time and replaces the deduplication ID.
				moved.SentTimestamp = now
				moved.MessageDeduplicationID = msg.MessageID
			}
			dead = append(dead, moved)
			msg.deleted = true
			continue
		}

		// Make the message invisible for the requested duration.
		msg.invisibleUntil = now.Add(visibility)
		if msg.firstReceived.IsZero() {
			msg.firstReceived = now
		}
		// Generate a fresh receipt handle each time the message is delivered.
		msg.ReceiptHandle = q.receiptHandle(msg.MessageID)
		delivered := *msg
		result = append(result, &delivered)
	}
	if len(dead) > 0 {
		q.messages = slices.DeleteFunc(q.messages, func(m *Message) bool { return m.deleted })
	}
	q.mu.Unlock()

	// Lock one queue at a time: the DLQ can be this queue, or have it as its own DLQ.
	if len(dead) > 0 {
		dlqQueue.mu.Lock()
		for _, msg := range dead {
			dlqQueue.add(msg)
		}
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
		wait = q.seconds("ReceiveMessageWaitTimeSeconds", 0)
		q.mu.Unlock()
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
		looked := time.Now()

		msgs, err := s.ReceiveMessage(queueName, accountID, maxMessages, visibilityTimeout)
		if err != nil || len(msgs) > 0 || ctx.Err() != nil {
			return msgs, err
		}

		visible := time.NewTimer(time.Until(q.nextVisible(looked, deadline)))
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

// nextVisible returns when the next delay or visibility timeout after since
// ends, or limit if that is sooner. A message visible before since is waiting
// for its FIFO group, not for the clock.
func (q *queue) nextVisible(since, limit time.Time) time.Time {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, msg := range q.messages {
		if !msg.deleted && msg.invisibleUntil.After(since) && msg.invisibleUntil.Before(limit) {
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

	msg, err := q.messageByHandle(receiptHandle)
	if err != nil {
		return err
	}
	if msg == nil {
		return &RequestError{"InvalidParameterValue", fmt.Sprintf("Value %s for parameter ReceiptHandle is invalid. Reason: Message does not exist or is not available for visibility timeout change.", receiptHandle)}
	}
	msg.invisibleUntil = time.Now().Add(time.Duration(visibilityTimeout) * time.Second)
	q.wake()
	return nil
}

// DeleteMessage permanently removes the message identified by receiptHandle
// from the named queue.
// As on AWS, it succeeds without a change if the message is gone, or if a
// standard queue has delivered it again since.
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

	msg, err := q.messageByHandle(receiptHandle)
	if msg == nil {
		return err
	}
	msg.deleted = true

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
	q.wake() // the next message of its FIFO group may be free now

	return nil
}

// checkTags refuses reserved keys and more than 50 tags on one queue.
func checkTags(queueName string, tags map[string]string, total int) error {
	for k := range tags {
		if strings.HasPrefix(strings.ToLower(k), "aws:") {
			return &RequestError{"InvalidParameterValue", "Caller is an end user and not allowed to mutate system tags"}
		}
	}
	if total > 50 {
		return &RequestError{"InvalidParameterValue", fmt.Sprintf("Too many tags added for queue %s.", queueName)}
	}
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

	total := len(q.tags)
	for k := range tags {
		if _, exists := q.tags[k]; !exists {
			total++
		}
	}
	if err := checkTags(queueName, tags, total); err != nil {
		return err
	}
	maps.Copy(q.tags, tags)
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
	blocked := make(map[string]bool) // FIFO groups with an earlier message left behind
	for _, m := range src.messages {
		if m.deleted {
			continue // compacted away, as before
		}
		if blocked[m.MessageGroupID] || now.Before(m.invisibleUntil) {
			blocked[m.MessageGroupID] = src.IsFIFO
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
		m.ReceiptHandle = ""
		m.invisibleUntil = time.Time{}
		m.receiveCount = 0
		m.earlierReceives = 0
		m.firstReceived = time.Time{}
		m.SentTimestamp = now
		m.deleted = false
		dst.add(m)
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
