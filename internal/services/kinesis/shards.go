// SPDX-License-Identifier: Apache-2.0

package kinesis

import (
	"crypto/md5"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"sync"
	"time"
)

var (
	errShardNotFound   = errors.New("shard not found")
	errInvalidArgument = errors.New("invalid argument")
)

// hashKeys is the number of hash keys: partition keys map to 0 .. 2^128-1.
var hashKeys = new(big.Int).Lsh(big.NewInt(1), 128)

// Shard is one shard of a stream. Everything but its records is persisted.
type Shard struct {
	ID               string
	ParentID         string // empty for the shards a stream was created with
	AdjacentParentID string // set on the result of a merge
	HashStart        *big.Int
	HashEnd          *big.Int // inclusive

	// Sequence numbers are the time in nanoseconds, or one more than the last
	// one if that is higher. They keep growing over a restart, and those of a
	// child are above those of its parent.
	StartSequence int64
	EndSequence   int64 // 0 while the shard is open

	records []BufferRecord
}

func (s *Shard) open() bool { return s.EndSequence == 0 }

func (s *Shard) contains(hashKey *big.Int) bool {
	return hashKey.Cmp(s.HashStart) >= 0 && hashKey.Cmp(s.HashEnd) <= 0
}

// openAt reports whether the shard was open at the time in Unix nanoseconds.
func (s *Shard) openAt(nano int64) bool {
	return s.StartSequence <= nano && (s.open() || s.EndSequence >= nano)
}

// BufferRecord is a single record stored in memory.
type BufferRecord struct {
	PartitionKey string
	Data         []byte
	Sequence     int64
	Timestamp    time.Time
}

// streamShards is the shards of one stream in the order of their creation,
// which is also the order of their IDs.
type streamShards struct {
	shards       []*Shard
	retention    time.Duration
	lastSequence int64
}

func (l *streamShards) nextSequence(now time.Time) int64 {
	l.lastSequence = max(l.lastSequence+1, now.UnixNano())
	return l.lastSequence
}

func (l *streamShards) find(id string) (*Shard, error) {
	for _, s := range l.shards {
		if s.ID == id {
			return s, nil
		}
	}
	return nil, fmt.Errorf("%w: %s", errShardNotFound, id)
}

func (l *streamShards) findOpen(id string) (*Shard, error) {
	s, err := l.find(id)
	if err == nil && !s.open() {
		return nil, fmt.Errorf("%w: shard %s has already been merged or split", errInvalidArgument, id)
	}
	return s, err
}

func (l *streamShards) openShard(hashKey *big.Int) *Shard {
	for _, s := range l.shards {
		if s.open() && s.contains(hashKey) {
			return s
		}
	}
	return nil // cannot happen: the open shards cover every hash key
}

// openCount returns the number of open shards.
func (l *streamShards) openCount() int {
	n := 0
	for _, s := range l.shards {
		if s.open() {
			n++
		}
	}
	return n
}

// add appends an open shard for the hash keys from start to end.
func (l *streamShards) add(start, end *big.Int, sequence int64) *Shard {
	next := 0
	if len(l.shards) > 0 {
		_, _ = fmt.Sscanf(l.shards[len(l.shards)-1].ID, "shardId-%d", &next)
		next++
	}
	s := &Shard{ID: fmt.Sprintf("shardId-%012d", next), HashStart: start, HashEnd: end, StartSequence: sequence}
	l.shards = append(l.shards, s)
	return s
}

// expire drops the closed shards whose records are all past the retention
// period.
func (l *streamShards) expire(now time.Time) {
	horizon := now.Add(-l.retention).UnixNano()
	l.shards = slices.DeleteFunc(l.shards, func(s *Shard) bool { return !s.open() && s.EndSequence < horizon })
}

// split closes a shard and gives its hash keys to two children, the second of
// which starts at hashKey.
func (l *streamShards) split(id string, hashKey *big.Int, now time.Time) error {
	parent, err := l.findOpen(id)
	if err != nil {
		return err
	}
	if hashKey.Cmp(parent.HashStart) <= 0 || hashKey.Cmp(parent.HashEnd) > 0 {
		return fmt.Errorf("%w: NewStartingHashKey %s does not split the range %s to %s of shard %s",
			errInvalidArgument, hashKey, parent.HashStart, parent.HashEnd, id)
	}
	parent.EndSequence = l.nextSequence(now)
	sequence := l.nextSequence(now)
	l.add(parent.HashStart, new(big.Int).Sub(hashKey, big.NewInt(1)), sequence).ParentID = id
	l.add(hashKey, parent.HashEnd, sequence).ParentID = id
	return nil
}

// merge closes two shards with neighbouring hash keys and gives them to one
// child, which it returns.
func (l *streamShards) merge(id, adjacentID string, now time.Time) (*Shard, error) {
	parent, err := l.findOpen(id)
	if err != nil {
		return nil, err
	}
	adjacent, err := l.findOpen(adjacentID)
	if err != nil {
		return nil, err
	}
	low, high := parent, adjacent
	if low.HashStart.Cmp(high.HashStart) > 0 {
		low, high = high, low
	}
	if new(big.Int).Add(low.HashEnd, big.NewInt(1)).Cmp(high.HashStart) != 0 {
		return nil, fmt.Errorf("%w: shards %s and %s are not adjacent", errInvalidArgument, id, adjacentID)
	}
	end := l.nextSequence(now)
	parent.EndSequence, adjacent.EndSequence = end, end
	child := l.add(low.HashStart, high.HashEnd, l.nextSequence(now))
	child.ParentID, child.AdjacentParentID = id, adjacentID
	return child, nil
}

// hashBoundary returns the first hash key of shard i of count equal ones.
func hashBoundary(i, count int) *big.Int {
	n := new(big.Int).Mul(hashKeys, big.NewInt(int64(i)))
	return n.Div(n, big.NewInt(int64(count)))
}

// scale splits and merges the open shards until there are count equal ones.
func (l *streamShards) scale(count int, now time.Time) error {
	for i := range count {
		start := hashBoundary(i, count)
		if s := l.openShard(start); s.HashStart.Cmp(start) != 0 {
			if err := l.split(s.ID, start, now); err != nil {
				return err
			}
		}
	}
	for i := range count {
		s := l.openShard(hashBoundary(i, count))
		for next := hashBoundary(i+1, count); ; {
			after := new(big.Int).Add(s.HashEnd, big.NewInt(1))
			if after.Cmp(next) == 0 {
				break
			}
			merged, err := l.merge(s.ID, l.openShard(after).ID, now)
			if err != nil {
				return err
			}
			s = merged
		}
	}
	return nil
}

// Iterator tracks a consumer's read position in a shard.
type Iterator struct {
	StreamName string
	ShardID    string
	Position   int
}

// StreamBuffer holds the shards and records of all streams.
type StreamBuffer struct {
	mu        sync.Mutex
	streams   map[string]*streamShards
	iterators map[string]*Iterator
	iterSeq   int64
	now       func() time.Time
}

func newStreamBuffer() *StreamBuffer {
	return &StreamBuffer{
		streams:   make(map[string]*streamShards),
		iterators: make(map[string]*Iterator),
		now:       time.Now,
	}
}

// stream returns the shards of a stream that are not expired. The caller holds
// b.mu.
func (b *StreamBuffer) stream(name string) (*streamShards, error) {
	l, ok := b.streams[name]
	if !ok {
		return nil, errStreamNotFound
	}
	l.expire(b.now())
	return l, nil
}

func (b *StreamBuffer) setRetention(name string, hours int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if l, ok := b.streams[name]; ok {
		l.retention = time.Duration(hours) * time.Hour
	}
}

// listShards returns the shards of a stream that match the filter, whose zero
// value matches all.
func (b *StreamBuffer) listShards(name string, f shardFilter) ([]Shard, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	l, err := b.stream(name)
	if err != nil {
		return nil, err
	}
	nano := f.Timestamp.UnixNano()
	if f.Type == "AT_TRIM_HORIZON" {
		nano = max(b.now().Add(-l.retention).UnixNano(), l.shards[0].StartSequence)
	}
	shards := make([]Shard, 0, len(l.shards))
	for _, s := range l.shards {
		var match bool
		switch f.Type {
		case "", "FROM_TRIM_HORIZON":
			match = true
		case "AFTER_SHARD_ID":
			match = s.ID > f.ShardID
		case "AT_LATEST":
			match = s.open()
		case "AT_TRIM_HORIZON", "AT_TIMESTAMP":
			match = s.openAt(nano)
		case "FROM_TIMESTAMP":
			match = s.open() || s.EndSequence >= nano
		default:
			return nil, fmt.Errorf("%w: ShardFilter type %q", errInvalidArgument, f.Type)
		}
		if match {
			shards = append(shards, *s)
		}
	}
	return shards, nil
}

type shardFilter struct {
	Type      string
	ShardID   string
	Timestamp time.Time
}

func parseHashKey(s string) (*big.Int, error) {
	n, ok := new(big.Int).SetString(s, 10)
	if !ok || n.Sign() < 0 || n.Cmp(hashKeys) >= 0 {
		return nil, fmt.Errorf("%w: %q is not a hash key", errInvalidArgument, s)
	}
	return n, nil
}

// putRecord stores a record in the open shard for explicitHashKey or, if that
// is empty, for the MD5 hash of the partition key.
func (b *StreamBuffer) putRecord(name, partitionKey, explicitHashKey string, data []byte) (shardID, sequence string, err error) {
	hash := md5.Sum([]byte(partitionKey))
	hashKey := new(big.Int).SetBytes(hash[:])
	if explicitHashKey != "" {
		if hashKey, err = parseHashKey(explicitHashKey); err != nil {
			return "", "", err
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	l, err := b.stream(name)
	if err != nil {
		return "", "", err
	}
	now := b.now()
	shard := l.openShard(hashKey)
	record := BufferRecord{PartitionKey: partitionKey, Data: data, Sequence: l.nextSequence(now), Timestamp: now}
	shard.records = append(shard.records, record)
	return shard.ID, strconv.FormatInt(record.Sequence, 10), nil
}

func (b *StreamBuffer) createIterator(name, shardID, iteratorType, startingSeqNum string, timestamp time.Time) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	l, err := b.stream(name)
	if err != nil {
		return "", err
	}
	shard, err := l.find(shardID)
	if err != nil {
		return "", err
	}

	first := func(match func(BufferRecord) bool) int {
		if i := slices.IndexFunc(shard.records, match); i >= 0 {
			return i
		}
		return len(shard.records)
	}
	var position int
	switch iteratorType {
	case "TRIM_HORIZON":
	case "LATEST":
		position = len(shard.records)
	case "AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER":
		// Compared by value, because the record may be from before a restart.
		wanted, ok := new(big.Int).SetString(startingSeqNum, 10)
		if !ok {
			return "", fmt.Errorf("%w: StartingSequenceNumber %q", errInvalidArgument, startingSeqNum)
		}
		if iteratorType == "AFTER_SEQUENCE_NUMBER" {
			wanted.Add(wanted, big.NewInt(1))
		}
		position = first(func(r BufferRecord) bool { return big.NewInt(r.Sequence).Cmp(wanted) >= 0 })
	case "AT_TIMESTAMP":
		position = first(func(r BufferRecord) bool { return !r.Timestamp.Before(timestamp) })
	default:
		return "", fmt.Errorf("%w: ShardIteratorType %q", errInvalidArgument, iteratorType)
	}
	return b.addIterator(name, shardID, position), nil
}

func (b *StreamBuffer) addIterator(name, shardID string, position int) string {
	b.iterSeq++
	id := fmt.Sprintf("iter-%s-%s-%d", name, shardID, b.iterSeq)
	b.iterators[id] = &Iterator{StreamName: name, ShardID: shardID, Position: position}
	return id
}

type readResult struct {
	records      []BufferRecord
	nextIterator string // empty at the end of a closed shard
	millisBehind int64
	children     []Shard // of a closed shard, at its end
}

func (b *StreamBuffer) getRecords(iteratorID string, limit int) (*readResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	iter, ok := b.iterators[iteratorID]
	if !ok {
		return nil, fmt.Errorf("iterator not found or expired")
	}
	l, err := b.stream(iter.StreamName)
	if err != nil {
		return nil, err
	}
	shard, err := l.find(iter.ShardID)
	if err != nil {
		return nil, err
	}

	start := min(iter.Position, len(shard.records))
	end := min(start+limit, len(shard.records))
	result := &readResult{records: slices.Clone(shard.records[start:end])}
	if end < len(shard.records) {
		result.millisBehind = max(0, b.now().Sub(shard.records[end-1].Timestamp).Milliseconds())
	}

	delete(b.iterators, iteratorID)
	if end < len(shard.records) || shard.open() {
		result.nextIterator = b.addIterator(iter.StreamName, iter.ShardID, end)
		return result, nil
	}
	for _, s := range l.shards {
		if s.ParentID == shard.ID || s.AdjacentParentID == shard.ID {
			result.children = append(result.children, *s)
		}
	}
	return result, nil
}

// --- Persistence ---

// newShards returns count open shards that share the hash keys equally.
func newShards(count, retentionHours int, now time.Time) *streamShards {
	l := &streamShards{retention: time.Duration(retentionHours) * time.Hour}
	sequence := l.nextSequence(now)
	for i := range count {
		end := hashBoundary(i+1, count)
		l.add(hashBoundary(i, count), end.Sub(end, big.NewInt(1)), sequence)
	}
	return l
}

func saveShards(tx *sql.Tx, name string, l *streamShards) error {
	if _, err := tx.Exec(`DELETE FROM shards WHERE stream_name = ?`, name); err != nil {
		return err
	}
	for _, s := range l.shards {
		if _, err := tx.Exec(
			`INSERT INTO shards (stream_name, shard_id, parent_id, adjacent_parent_id, hash_start, hash_end, start_sequence, end_sequence)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			name, s.ID, s.ParentID, s.AdjacentParentID, s.HashStart.String(), s.HashEnd.String(), s.StartSequence, s.EndSequence,
		); err != nil {
			return err
		}
	}
	_, err := tx.Exec(`UPDATE streams SET shard_count = ? WHERE name = ?`, l.openCount(), name)
	return err
}

// inTx runs f in a transaction and commits it if f succeeds.
func (s *Store) inTx(f func(*sql.Tx) error) error {
	tx, err := s.sqlStore.DB().Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := f(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// loadShards rebuilds the shards of the stored streams, without the records of
// the last run.
func (s *Store) loadShards() error {
	streams, err := s.ListStreams()
	if err != nil {
		return err
	}
	for _, st := range streams {
		l := &streamShards{retention: time.Duration(st.RetentionHours) * time.Hour}
		if err := s.readShards(st.Name, l); err != nil {
			return err
		}
		// v1.8.0 and earlier stored only the number of shards.
		if len(l.shards) == 0 {
			l = newShards(st.ShardCount, st.RetentionHours, s.buffer.now())
			if err := s.inTx(func(tx *sql.Tx) error { return saveShards(tx, st.Name, l) }); err != nil {
				return err
			}
		}
		s.buffer.streams[st.Name] = l
	}
	return nil
}

func (s *Store) readShards(name string, l *streamShards) error {
	rows, err := s.sqlStore.DB().Query(
		`SELECT shard_id, parent_id, adjacent_parent_id, hash_start, hash_end, start_sequence, end_sequence
		 FROM shards WHERE stream_name = ? ORDER BY shard_id`, name)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var shard Shard
		var start, end string
		if err := rows.Scan(&shard.ID, &shard.ParentID, &shard.AdjacentParentID, &start, &end, &shard.StartSequence, &shard.EndSequence); err != nil {
			return err
		}
		if shard.HashStart, err = parseHashKey(start); err != nil {
			return err
		}
		if shard.HashEnd, err = parseHashKey(end); err != nil {
			return err
		}
		l.shards = append(l.shards, &shard)
		l.lastSequence = max(l.lastSequence, shard.StartSequence, shard.EndSequence)
	}
	return rows.Err()
}

// reshard applies change to the shards of a stream, all or nothing.
func (s *Store) reshard(name string, change func(l *streamShards, now time.Time) error) error {
	b := s.buffer
	b.mu.Lock()
	defer b.mu.Unlock()
	current, err := b.stream(name)
	if err != nil {
		return err
	}
	changed := *current
	changed.shards = make([]*Shard, len(current.shards))
	for i, shard := range current.shards {
		c := *shard
		changed.shards[i] = &c
	}
	if err := change(&changed, b.now()); err != nil {
		return err
	}
	if err := s.inTx(func(tx *sql.Tx) error { return saveShards(tx, name, &changed) }); err != nil {
		return err
	}
	b.streams[name] = &changed
	return nil
}
