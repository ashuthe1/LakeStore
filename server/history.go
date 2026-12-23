package server

import (
	"sort"
	"sync"
	"time"

	"github.com/ashuthe1/LakeStore/raft"
)

const (
	maxTimelineEvents = 500
	progressRingSize  = 4096
)

type timelineEvent struct {
	ID    uint64 `json:"id"`
	TS    int64  `json:"ts"`
	Type  string `json:"type"`
	Term  uint64 `json:"term,omitempty"`
	Index uint64 `json:"index,omitempty"`
	Peer  uint64 `json:"peer,omitempty"`
	Note  string `json:"note,omitempty"`
}

// history remembers what happened on a node for the inspector. Notable events
// go to a timeline. Per-entry progress, which can come in thousands per
// second, only goes to a ring that write traces are put together from.
type history struct {
	mu       sync.Mutex
	lastID   uint64
	timeline []timelineEvent
	progress [progressRingSize]raft.Event
	seen     int
}

func (h *history) add(ev timelineEvent) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lastID++
	ev.ID = h.lastID
	if ev.TS == 0 {
		ev.TS = time.Now().UnixMilli()
	}
	h.timeline = append(h.timeline, ev)
	if len(h.timeline) > maxTimelineEvents {
		h.timeline = append([]timelineEvent(nil), h.timeline[len(h.timeline)-maxTimelineEvents/2:]...)
	}
}

func (h *history) record(typ string, index uint64, note string) {
	h.add(timelineEvent{Type: typ, Index: index, Note: note})
}

func (h *history) since(id uint64) []timelineEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	i := sort.Search(len(h.timeline), func(i int) bool { return h.timeline[i].ID > id })
	return append([]timelineEvent{}, h.timeline[i:]...)
}

func (h *history) progressSince(t time.Time) []raft.Event {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []raft.Event
	for i := max(0, h.seen-progressRingSize); i < h.seen; i++ {
		if ev := h.progress[i%progressRingSize]; !ev.Time.Before(t) {
			out = append(out, ev)
		}
	}
	return out
}

// observe runs with Raft's lock held, so it must neither block nor call Raft.
func (n *Node) observe(ev raft.Event) {
	switch ev.Type {
	case raft.EventAppended, raft.EventAcked, raft.EventCommit:
		h := &n.history
		h.mu.Lock()
		h.progress[h.seen%progressRingSize] = ev
		h.seen++
		h.mu.Unlock()
		return
	case raft.EventStepDown:
		go n.failWaiters(func(_ uint64, wg *waiterGroup) bool { return wg.term <= ev.Term })
	}
	n.history.add(timelineEvent{
		TS: ev.Time.UnixMilli(), Type: ev.Type, Term: ev.Term, Index: ev.Index, Peer: ev.Peer, Note: ev.Note,
	})
}

// opTrace collects timestamps along the path of one write. All methods accept
// a nil receiver, which is what untraced writes carry.
type opTrace struct {
	mu      sync.Mutex
	start   time.Time
	batched time.Time
	applied time.Time
	index   uint64
	term    uint64
	batch   int
}

func (t *opTrace) markPlaced(picked time.Time, index, term uint64, batch int) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.batched, t.index, t.term, t.batch = picked, index, term, batch
}

func (t *opTrace) markApplied() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.applied = time.Now()
}

type traceStep struct {
	Name string `json:"name"`
	Node uint64 `json:"node,omitempty"`
	Us   int64  `json:"us"`
}

type traceReport struct {
	Index uint64      `json:"index"`
	Term  uint64      `json:"term"`
	Batch int         `json:"batch"`
	Steps []traceStep `json:"steps"`
}

// report lines the write's own timestamps up with the replication progress
// seen meanwhile.
func (t *opTrace) report(progress []raft.Event) traceReport {
	t.mu.Lock()
	defer t.mu.Unlock()
	r := traceReport{Index: t.index, Term: t.term, Batch: t.batch}
	add := func(name string, node uint64, at time.Time) {
		if !at.IsZero() {
			r.Steps = append(r.Steps, traceStep{Name: name, Node: node, Us: at.Sub(t.start).Microseconds()})
		}
	}
	add("received", 0, t.start)
	add("batched", 0, t.batched)

	type key struct {
		typ  string
		peer uint64
	}
	seen := make(map[key]bool)
	for _, ev := range progress {
		k := key{ev.Type, ev.Peer}
		if ev.Index < t.index || seen[k] {
			continue
		}
		seen[k] = true
		add(ev.Type, ev.Peer, ev.Time)
	}
	add("applied", 0, t.applied)
	sort.SliceStable(r.Steps, func(i, j int) bool { return r.Steps[i].Us < r.Steps[j].Us })
	return r
}
