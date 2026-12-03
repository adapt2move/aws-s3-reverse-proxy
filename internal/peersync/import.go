package peersync

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listcache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/peersync/peerpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// importer copies what the peer announced, in the background.
//
// Announcements from the peer's live traffic go first; the warm-up after a
// start fills in behind them. Both queues are bounded and deduplicated by key,
// and at most ReplicateConcurrency copies are fetched at once. A copy that
// cannot be stored — no room, the key is being written here, the cache is
// already holding it — is not retried: the next read stores it the ordinary
// way.
type importer struct {
	s    *Syncer
	live chan event
	warm chan event

	mu     sync.Mutex
	queued map[string]struct{}
}

func newImporter(s *Syncer) *importer {
	return &importer{
		s:      s,
		live:   make(chan event, s.opts.ReplicateQueue),
		warm:   make(chan event, s.opts.ReplicateConcurrency),
		queued: make(map[string]struct{}),
	}
}

func jobKey(e event) string { return e.Op + "\x00" + e.Key }

func (im *importer) claim(e event) bool {
	im.mu.Lock()
	defer im.mu.Unlock()
	if _, dup := im.queued[jobKey(e)]; dup {
		return false
	}
	im.queued[jobKey(e)] = struct{}{}
	return true
}

func (im *importer) release(e event) {
	im.mu.Lock()
	delete(im.queued, jobKey(e))
	im.mu.Unlock()
}

// offer queues a live announcement, or drops it if the queue is full.
func (im *importer) offer(e event) {
	if !im.claim(e) {
		return
	}
	select {
	case im.live <- e:
	default:
		im.release(e)
		im.s.stats.importsDropped.Add(1)
	}
}

// offerWarm queues a warm-up entry, waiting for room.
func (im *importer) offerWarm(ctx context.Context, e event) bool {
	if !im.claim(e) {
		return true
	}
	select {
	case im.warm <- e:
		return true
	case <-ctx.Done():
		im.release(e)
		return false
	}
}

func (im *importer) start(ctx context.Context, wg *sync.WaitGroup) {
	for range im.s.opts.ReplicateConcurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				var e event
				select {
				case e = <-im.live:
				default:
					select {
					case <-ctx.Done():
						return
					case e = <-im.live:
					case e = <-im.warm:
					}
				}
				im.run(ctx, e)
				im.release(e)
			}
		}()
	}
}

var (
	errNotThere = errors.New("the peer no longer holds it")
	errRejected = errors.New("the peer's copy may predate a change announced here")
	errSkipped  = errors.New("not stored")
)

func (im *importer) run(ctx context.Context, e event) {
	ctx, cancel := context.WithTimeout(ctx, importTimeout)
	defer cancel()
	var err error
	switch e.Op {
	case opObject:
		err = im.s.importObject(ctx, e.Key)
	case opListing:
		err = im.s.importListing(ctx, e.Key, e.Scope)
	}
	switch {
	case err == nil:
		im.s.stats.imported.Add(1)
	case errors.Is(err, errRejected):
		im.s.stats.rejected.Add(1)
	case errors.Is(err, errNotThere), errors.Is(err, errSkipped):
	default:
		im.s.stats.importFailures.Add(1)
		im.s.opts.Logf("peersync: copying %q from %s failed: %v", e.Key, im.s.peer.name, err)
	}
}

// importObject copies one object, with its headers and its age.
func (s *Syncer) importObject(ctx context.Context, key string) error {
	c := s.opts.Cache
	if c == nil || c.Has(key) {
		// Already fresh here. Anything older was dropped by the
		// invalidation the peer sent before announcing the copy.
		return errSkipped
	}
	// Before asking: anything that invalidates the key here from now on
	// keeps the copy out, however late it arrives.
	ticket := c.Watch(key)
	defer ticket.Release()

	stream, err := s.peer.client.GetObject(ctx, &peerpb.CopyRequest{Key: []byte(key)}, grpc.MaxCallRecvMsgSize(maxMeta+1024))
	if err != nil {
		return err
	}
	meta, err := receiveMetadata(stream)
	if err != nil {
		return err
	}
	if meta.Size < 0 || meta.Size > s.opts.ReplicateMaxObjectSize {
		return fmt.Errorf("a copy of %d bytes", meta.Size)
	}
	if !s.settledKey(key, meta.Applied) {
		return errRejected
	}
	w, err := c.Import(ticket, meta.Size, time.Duration(meta.AgeNs))
	if err != nil {
		return errSkipped
	}
	defer w.Abort()
	if err := receiveBody(stream, w, meta.Size); err != nil {
		return err
	}
	if ticket.Superseded() {
		s.stats.superseded.Add(1)
		return errSkipped
	}
	if err := w.Commit(decodeHeader(meta.Header)); err != nil {
		return err
	}
	// Commit throws a superseded copy away without an error; checked once
	// more for the count only.
	if ticket.Superseded() {
		s.stats.superseded.Add(1)
		return errSkipped
	}
	s.stats.importedBytes.Add(uint64(meta.Size))
	return nil
}

// importListing copies one remembered listing.
func (s *Syncer) importListing(ctx context.Context, key, scope string) error {
	l := s.opts.Listings
	if l == nil {
		return errSkipped
	}
	capture, ok := l.BeginImport(key, scope)
	if !ok {
		return errSkipped
	}
	defer capture.Abort()

	stream, err := s.peer.client.GetListing(ctx, &peerpb.CopyRequest{Key: []byte(key)}, grpc.MaxCallRecvMsgSize(maxMeta+1024))
	if err != nil {
		return err
	}
	meta, err := receiveMetadata(stream)
	if err != nil {
		return err
	}
	if string(meta.Scope) != scope || meta.Size < 0 || meta.Size > s.opts.MaxListingSize {
		return fmt.Errorf("an unexpected listing copy")
	}
	if !s.settledScope(scope, meta.Applied) {
		return errRejected
	}
	body := bytes.NewBuffer(make([]byte, 0, meta.Size))
	if err := receiveBody(stream, body, meta.Size); err != nil {
		return err
	}
	if !capture.CommitImported(listcache.Remembered{
		Scope:  scope,
		Origin: string(meta.Origin),
		Header: decodeHeader(meta.Header),
		Body:   body.Bytes(),
		Age:    time.Duration(meta.AgeNs),
	}) {
		s.stats.superseded.Add(1)
		return errSkipped
	}
	s.stats.importedBytes.Add(uint64(meta.Size))
	return nil
}

// warmup copies what the peer holds, once, after this pod starts. The peer
// may be starting too, so it keeps asking for a while.
func (s *Syncer) warmup(ctx context.Context) {
	deadline := time.Now().Add(warmupWindow)
	backoff := 500 * time.Millisecond
	for {
		idx, err := s.fetchIndex(ctx)
		if err == nil {
			s.opts.Logf("peersync: warming up from %s: %d objects, %d listings", s.peer.name, len(idx.Objects), len(idx.Listings))
			// Listings first: they are small, and an outage is when they
			// are served.
			for _, l := range idx.Listings {
				if !s.imports.offerWarm(ctx, event{Op: opListing, Key: string(l.Key), Scope: string(l.Scope)}) {
					return
				}
				s.stats.warmupEntries.Add(1)
			}
			for _, o := range idx.Objects {
				if !s.imports.offerWarm(ctx, event{Op: opObject, Key: string(o.Key)}) {
					return
				}
				s.stats.warmupEntries.Add(1)
			}
			return
		}
		if time.Now().After(deadline) {
			s.opts.Logf("peersync: gave up warming up from %s: %v", s.peer.name, err)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 10*time.Second)
	}
}

func (s *Syncer) fetchIndex(ctx context.Context) (*peerpb.IndexPage, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	limit := min(s.opts.WarmupMaxEntries, maxIndexEntries)
	stream, err := s.peer.client.GetIndex(ctx, &peerpb.IndexRequest{Limit: uint32(limit)})
	if err != nil {
		return nil, err
	}
	idx := &peerpb.IndexPage{}
	size := 0
	for {
		page, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return idx, nil
		}
		if err != nil {
			return nil, err
		}
		size += proto.Size(page)
		if size > maxIndexBody || len(idx.Objects)+len(page.Objects) > limit || len(idx.Listings)+len(page.Listings) > limit {
			return nil, errors.New("peer exceeded warm-up index limits")
		}
		idx.Objects = append(idx.Objects, page.Objects...)
		idx.Listings = append(idx.Listings, page.Listings...)
	}
}

func receiveMetadata(stream grpc.ServerStreamingClient[peerpb.CopyPart]) (*peerpb.CopyMetadata, error) {
	part, err := stream.Recv()
	if status.Code(err) == codes.NotFound {
		return nil, errNotThere
	}
	if err != nil {
		return nil, err
	}
	meta := part.GetMetadata()
	if meta == nil || proto.Size(meta) > maxMeta || meta.AgeNs < 0 {
		return nil, errors.New("invalid peer copy metadata")
	}
	return meta, nil
}

func receiveBody(stream grpc.ServerStreamingClient[peerpb.CopyPart], w io.Writer, remaining int64) error {
	for {
		part, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			if remaining == 0 {
				return nil
			}
			return io.ErrUnexpectedEOF
		}
		if err != nil {
			return err
		}
		chunk := part.GetData()
		if len(chunk) == 0 || len(chunk) > copyChunkSize || int64(len(chunk)) > remaining {
			return errors.New("invalid peer copy chunk")
		}
		if n, err := w.Write(chunk); err != nil {
			return err
		} else if n != len(chunk) {
			return io.ErrShortWrite
		}
		remaining -= int64(len(chunk))
	}
}
