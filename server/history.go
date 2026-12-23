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

const eventApplied = "applied"

// history remembers what happened on a node for the inspector. Notable events
// go to a timeline. Per-entry progress, which can come in thousands per
// second, only goes to a ring that traces are put together from. A nil history
// records nothing.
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
	h.timeline = append(h.timeline, ev)
	if len(h.timeline) > maxTimelineEvents {
		h.timeline = append([]timelineEvent(nil), h.timeline[len(h.timeline)-maxTimelineEvents/2:]...)
	}
}

func (h *history) record(typ string, index uint64, note string) {
	if h != nil {
		h.add(timelineEvent{TS: time.Now().UnixMilli(), Type: typ, Index: index, Note: note})
	}
}

func (h *history) since(id uint64) []timelineEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	i := sort.Search(len(h.timeline), func(i int) bool { return h.timeline[i].ID > id })
	return append([]timelineEvent{}, h.timeline[i:]...)
}

func (h *history) addProgress(ev raft.Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.progress[h.seen%progressRingSize] = ev
	h.seen++
}

func (h *history) progressed(typ string, index uint64) {
	if h != nil {
		h.addProgress(raft.Event{Time: time.Now(), Type: typ, Index: index})
	}
}

// reached returns the first event of each type and peer that covers index, in
// the order they happened. Events from before term are about an entry that was
// replaced since.
func (h *history) reached(index, term uint64) []raft.Event {
	type key struct {
		typ  string
		peer uint64
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	seen := make(map[key]bool)
	var out []raft.Event
	for i := max(0, h.seen-progressRingSize); i < h.seen; i++ {
		ev := h.progress[i%progressRingSize]
		if ev.Index < index || (ev.Term != 0 && ev.Term < term) {
			continue
		}
		if k := (key{ev.Type, ev.Peer}); !seen[k] {
			seen[k] = true
			out = append(out, ev)
		}
	}
	return out
}

// observe is called by Raft with its lock held.
func (h *history) observe(ev raft.Event) {
	switch ev.Type {
	case raft.EventAppended, raft.EventAcked, raft.EventCommit:
		h.addProgress(ev)
	default:
		h.add(timelineEvent{
			TS: ev.Time.UnixMilli(), Type: ev.Type, Term: ev.Term, Index: ev.Index, Peer: ev.Peer, Note: ev.Note,
		})
	}
}

// opTrace remembers how one write from the inspector went. All methods accept a
// nil receiver, which is what every other write carries.
type opTrace struct {
	mu      sync.Mutex
	start   time.Time
	batched time.Time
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

// traceStep is a step on one node. At is wall clock time in microseconds, so
// that steps from several nodes on the same machine can be lined up.
type traceStep struct {
	Name string `json:"name"`
	Peer uint64 `json:"peer,omitempty"`
	At   int64  `json:"at"`
}

type traceReport struct {
	Index uint64      `json:"index,omitempty"`
	Term  uint64      `json:"term,omitempty"`
	Batch int         `json:"batch,omitempty"`
	Steps []traceStep `json:"steps"`
}

func (h *history) steps(index, term uint64) []traceStep {
	steps := []traceStep{}
	for _, ev := range h.reached(index, term) {
		steps = append(steps, traceStep{Name: ev.Type, Peer: ev.Peer, At: ev.Time.UnixMicro()})
	}
	return steps
}
