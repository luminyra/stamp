package stamp

import (
	"bytes"
	"container/heap"
	"context"
	"sync"
	"time"
)

// Memory is a [Store] in the memory of one process, for tests, tools and
// services with a single instance that may forget its keys when it
// restarts. It removes records by itself once their retention ends. It is
// safe for concurrent use.
type Memory struct {
	mu      sync.Mutex
	limit   int
	records map[memoryKey]*memoryRecord
	expiry  memoryHeap
}

type memoryKey struct{ scope, key string }

type memoryRecord struct {
	Record
	id      memoryKey
	lease   time.Time // when the lease ends
	expires time.Time // when the retention ends
	index   int       // position in the heap
}

// NewMemory returns an empty store that holds at most limit live keys. A
// full store refuses new keys with [ErrFull] and does not forget old ones,
// since that would let their calls run twice. The results of all keys may
// take up to limit times Config.MaxResult bytes. A limit below 1 is
// [ErrInvalid].
func NewMemory(limit int) (*Memory, error) {
	if limit < 1 {
		return nil, invalid("memory store of %d keys", limit)
	}
	return &Memory{limit: limit, records: map[memoryKey]*memoryRecord{}}, nil
}

// Claim implements [Store]. It fails with [ErrFull] if req needs a new
// record and there is no room.
func (m *Memory) Claim(ctx context.Context, req Request, owner string, lease, ttl time.Duration) (Record, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	m.purge(now, len(m.records))
	id := memoryKey{req.Scope, req.Key}
	r := m.records[id]
	switch {
	case r == nil:
		if len(m.records) >= m.limit {
			return Record{}, ErrFull
		}
		r = &memoryRecord{id: id, expires: now.Add(ttl)}
		m.records[id] = r
		heap.Push(&m.expiry, r)
	case r.State != InProgress || r.Fingerprint != req.Fingerprint || now.Before(r.lease):
		rec := r.Record
		rec.Result = bytes.Clone(rec.Result)
		if rec.State == InProgress {
			rec.Lease = max(0, r.lease.Sub(now))
		}
		return rec, nil
	}
	r.Record = Record{Owner: owner, Fingerprint: req.Fingerprint, State: InProgress, Attempt: r.Attempt + 1, Lease: lease}
	r.lease = now.Add(lease)
	m.keep(r, now.Add(ttl))
	return r.Record, nil
}

// Complete implements [Store].
func (m *Memory) Complete(ctx context.Context, req Request, owner string, res Result, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	r := m.records[memoryKey{req.Scope, req.Key}]
	if r == nil || r.Owner != owner || !now.Before(r.expires) {
		return ErrLost
	}
	r.State, r.Result, r.Lease = res.state(), bytes.Clone(res.Data), 0
	m.keep(r, now.Add(ttl))
	return nil
}

// Release implements [Store].
func (m *Memory) Release(ctx context.Context, req Request, owner string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.records[memoryKey{req.Scope, req.Key}]
	switch {
	case r == nil || r.Owner != owner || r.State != InProgress:
	case r.Attempt == 1:
		m.remove(r)
	default:
		r.lease = time.Now()
	}
	return nil
}

// Purge implements [Store].
func (m *Memory) Purge(ctx context.Context, limit int) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.purge(time.Now(), limit), nil
}

func (m *Memory) purge(now time.Time, limit int) int {
	n := 0
	for n < limit && len(m.expiry) > 0 && !now.Before(m.expiry[0].expires) {
		m.remove(m.expiry[0])
		n++
	}
	return n
}

func (m *Memory) keep(r *memoryRecord, until time.Time) {
	r.expires = until
	heap.Fix(&m.expiry, r.index)
}

func (m *Memory) remove(r *memoryRecord) {
	heap.Remove(&m.expiry, r.index)
	delete(m.records, r.id)
}

// memoryHeap orders records by the end of their retention.
type memoryHeap []*memoryRecord

func (h memoryHeap) Len() int           { return len(h) }
func (h memoryHeap) Less(i, j int) bool { return h[i].expires.Before(h[j].expires) }
func (h memoryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}

func (h *memoryHeap) Push(x any) {
	r := x.(*memoryRecord)
	r.index = len(*h)
	*h = append(*h, r)
}

func (h *memoryHeap) Pop() any {
	last := len(*h) - 1
	r := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return r
}
