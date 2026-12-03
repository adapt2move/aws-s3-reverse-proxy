package peersync

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/peersync/peerpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// link is the outgoing side towards the peer: what is queued for it, and the
// loop that delivers it.
//
// Invalidations are queued per key, so a key written a thousand times while
// the peer is unreachable is one entry, and they always go first. Hints about
// copies fill what room a delivery has left. Neither queue ever blocks the
// caller: an invalidation that does not fit drops the queue and tells the peer
// it missed some; a hint that does not fit is simply not sent.
type link struct {
	s      *Syncer
	name   string
	conn   *grpc.ClientConn
	client peerpb.CacheSyncClient
	wake   chan struct{}

	mu    sync.Mutex
	invs  map[string]uint64
	purge uint64
	hints map[string]*pendingHint
	order []string
	nextN uint64

	lost   bool
	lostAt time.Time
	lostN  uint64

	// acked is the highest of this pod's sequence numbers the peer reported
	// applied.
	acked atomic.Uint64
	up    atomic.Bool
}

type pendingHint struct {
	ev event
	n  uint64
}

// delivery is what a batch took from the queues, to be removed once the peer
// has it.
type delivery struct {
	invs  map[string]uint64
	purge uint64
	hints map[string]uint64
	lost  bool
	lostN uint64
}

func newLink(s *Syncer, name, address string) (*link, error) {
	var transport credentials.TransportCredentials
	if s.opts.AllowPlaintext {
		transport = insecure.NewCredentials()
	} else {
		transport = credentials.NewTLS(s.opts.ClientTLS)
	}
	conn, err := grpc.NewClient("passthrough:///"+address,
		grpc.WithTransportCredentials(transport),
		grpc.WithPerRPCCredentials(peerIdentity{token: s.opts.Token, name: s.opts.Self, boot: s.boot, allowPlaintext: s.opts.AllowPlaintext}),
		grpc.WithDisableRetry(),
		grpc.WithNoProxy(),
	)
	if err != nil {
		return nil, err
	}
	return &link{
		s: s, name: name, conn: conn, client: peerpb.NewCacheSyncClient(conn),
		wake: make(chan struct{}, 1), invs: make(map[string]uint64), hints: make(map[string]*pendingHint),
	}, nil
}

type peerIdentity struct {
	token, name, boot string
	allowPlaintext    bool
}

func (p peerIdentity) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{headerToken: p.token, headerFrom: p.name, headerBoot: p.boot}, nil
}

func (p peerIdentity) RequireTransportSecurity() bool { return !p.allowPlaintext }

func (l *link) poke() {
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

func (l *link) addInvalidation(key string, seq uint64) {
	l.mu.Lock()
	l.invs[key] = seq
	if len(l.invs) > l.s.opts.QueueLimit {
		clear(l.invs)
		l.markLostLocked()
		l.s.stats.overflows.Add(1)
	}
	l.mu.Unlock()
}

func (l *link) addPurge(seq uint64) {
	l.mu.Lock()
	// A purge covers every invalidation queued before it.
	clear(l.invs)
	l.purge = seq
	l.mu.Unlock()
}

func (l *link) addHint(ev event) {
	k := ev.Op + "\x00" + ev.Key
	l.mu.Lock()
	l.nextN++
	if h := l.hints[k]; h != nil {
		h.ev, h.n = ev, l.nextN
		l.mu.Unlock()
		l.poke()
		return
	}
	if len(l.hints) >= l.s.opts.ReplicateQueue {
		l.mu.Unlock()
		l.s.stats.hintsDropped.Add(1)
		return
	}
	l.hints[k] = &pendingHint{ev: ev, n: l.nextN}
	l.order = append(l.order, k)
	l.mu.Unlock()
	l.poke()
}

func (l *link) markLost() {
	l.mu.Lock()
	l.markLostLocked()
	l.mu.Unlock()
}

func (l *link) markLostLocked() {
	l.lost = true
	l.lostAt = time.Now()
	l.lostN++
}

func (l *link) queued() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := len(l.invs) + len(l.hints)
	if l.purge > 0 {
		n++
	}
	return n
}

// take builds the next delivery: the purge and the invalidations in the order
// they were announced, then hints in the order they arrived.
func (l *link) take() (batch, delivery) {
	l.mu.Lock()
	defer l.mu.Unlock()
	d := delivery{invs: map[string]uint64{}, hints: map[string]uint64{}, lost: l.lost, lostN: l.lostN}
	var events []event
	if l.purge > 0 {
		events = append(events, event{Seq: l.purge, Op: opPurge})
		d.purge = l.purge
	}
	for key, seq := range l.invs {
		events = append(events, event{Seq: seq, Op: opInvalidate, Key: key})
	}
	sort.Slice(events, func(i, j int) bool { return events[i].Seq < events[j].Seq })
	if len(events) > maxBatchEvents {
		// The earliest go first. What is left behind all comes later, so
		// the peer's watermark after this delivery still covers everything
		// before it.
		events = events[:maxBatchEvents]
	}
	for _, e := range events {
		if e.Op == opInvalidate {
			d.invs[e.Key] = e.Seq
		}
	}
	if len(l.order) > 2*len(l.hints)+64 {
		kept := l.order[:0]
		seen := make(map[string]bool, len(l.hints))
		for _, k := range l.order {
			if l.hints[k] != nil && !seen[k] {
				seen[k] = true
				kept = append(kept, k)
			}
		}
		l.order = kept
	}
	for _, k := range l.order {
		if len(events) >= maxBatchEvents {
			break
		}
		h := l.hints[k]
		if h == nil {
			continue
		}
		if _, taken := d.hints[k]; taken {
			continue
		}
		events = append(events, h.ev)
		d.hints[k] = h.n
	}
	b := batch{Events: events, Lost: l.lost}
	if l.lost {
		b.LostAgoMs = time.Since(l.lostAt).Milliseconds()
	}
	return b, d
}

// done removes what a delivery carried, unless it was queued again since.
func (l *link) done(d delivery) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for key, seq := range d.invs {
		if l.invs[key] == seq {
			delete(l.invs, key)
		}
	}
	if d.purge > 0 && l.purge == d.purge {
		l.purge = 0
	}
	for k, n := range d.hints {
		if h := l.hints[k]; h != nil && h.n == n {
			delete(l.hints, k)
		}
	}
	if d.lost && l.lostN == d.lostN {
		l.lost = false
	}
	if len(l.hints) == 0 {
		l.order = l.order[:0]
	}
}

func (l *link) empty() bool { return l.queued() == 0 }

// run delivers until ctx ends: whenever something is queued, and an empty
// heartbeat when nothing has been for a while, so the peer learns about a
// restart without waiting for a write.
func (l *link) run(ctx context.Context) {
	tick := time.NewTicker(l.s.opts.Heartbeat)
	defer tick.Stop()
	var backoff time.Duration
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.wake:
		case <-tick.C:
		}
		for {
			b, d := l.take()
			if err := l.send(ctx, b); err != nil {
				l.up.Store(false)
				l.s.stats.sendFailures.Add(1)
				backoff = min(max(2*backoff, 100*time.Millisecond), 5*time.Second)
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				continue
			}
			backoff = 0
			l.up.Store(true)
			l.done(d)
			if l.empty() {
				break
			}
		}
	}
}

// flush delivers what is left within ctx, and with goodbye, says so once
// nothing is. It reports whether the peer was told.
func (l *link) flush(ctx context.Context, goodbye bool) bool {
	for ctx.Err() == nil {
		b, d := l.take()
		if len(b.Events) == 0 && !b.Lost {
			if !goodbye {
				return false
			}
			b.Final = true
			return l.send(ctx, b) == nil
		}
		if err := l.send(ctx, b); err != nil {
			return false
		}
		l.done(d)
	}
	return false
}

func (l *link) send(ctx context.Context, b batch) error {
	ctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	reply, err := l.client.Deliver(ctx, b.encode(), grpc.MaxCallSendMsgSize(maxBatchBody))
	if err != nil {
		return err
	}
	if reply.Applied > l.acked.Load() {
		l.acked.Store(reply.Applied)
	}
	l.s.stats.sent.Add(uint64(len(b.Events)))
	return nil
}
