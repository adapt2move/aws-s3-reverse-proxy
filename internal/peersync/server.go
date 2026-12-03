package peersync

import (
	"bytes"
	"context"
	"crypto/subtle"
	"io"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/cache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/peersync/peerpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const headerToken = "x-peer-token-bin"

// GRPCServer serves the cache on its dedicated peer listener.
func (s *Syncer) GRPCServer(options ...grpc.ServerOption) *grpc.Server {
	if !s.opts.AllowPlaintext {
		options = append(options, grpc.Creds(credentials.NewTLS(s.opts.ServerTLS)))
	}
	options = append(options,
		grpc.MaxRecvMsgSize(maxBatchBody),
		grpc.WaitForHandlers(true),
		grpc.MaxHeaderListSize(64<<10),
	)
	server := grpc.NewServer(options...)
	peerpb.RegisterCacheSyncServer(server, &peerServer{sync: s})
	return server
}

type peerServer struct {
	peerpb.UnimplementedCacheSyncServer
	sync *Syncer
}

func (p *peerServer) authenticate(ctx context.Context) (string, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	token := md.Get(headerToken)
	if len(token) != 1 || subtle.ConstantTimeCompare([]byte(token[0]), []byte(p.sync.opts.Token)) != 1 {
		return "", status.Error(codes.Unauthenticated, "a peer token is required")
	}
	from, boot := md.Get(headerFrom), md.Get(headerBoot)
	if len(from) != 1 || from[0] != p.sync.peer.name || len(boot) != 1 || boot[0] == "" {
		return "", status.Error(codes.PermissionDenied, "not a configured peer")
	}
	if p.sync.closed.Load() {
		return "", status.Error(codes.Unavailable, "shutting down")
	}
	return boot[0], nil
}

func (p *peerServer) Deliver(ctx context.Context, req *peerpb.Batch) (*peerpb.BatchReply, error) {
	boot, err := p.authenticate(ctx)
	if err != nil {
		return nil, err
	}
	if len(req.Events) > maxBatchEvents {
		return nil, status.Error(codes.ResourceExhausted, "too many events")
	}
	return &peerpb.BatchReply{Applied: p.sync.receive(boot, decodeBatch(req))}, nil
}

func (p *peerServer) GetObject(req *peerpb.CopyRequest, stream grpc.ServerStreamingServer[peerpb.CopyPart]) error {
	boot, err := p.authenticate(stream.Context())
	if err != nil {
		return err
	}
	s := p.sync
	missing := status.Error(codes.NotFound, "object unavailable")
	if s.opts.Cache == nil {
		return missing
	}
	// Take the watermark before opening the entry, after its invalidations
	// have already been applied.
	applied := s.senderFor(boot).applied.Load()
	entry, result := s.opts.Cache.Get(string(req.Key))
	if entry == nil {
		return missing
	}
	defer entry.Close()
	if result != cache.Hit || entry.Size > s.opts.ReplicateMaxObjectSize {
		return missing
	}
	return s.sendCopy(stream, &peerpb.CopyMetadata{
		Header: encodeHeader(entry.Header), Size: entry.Size, AgeNs: int64(entry.Age), Applied: applied,
	}, entry.Body())
}

func (p *peerServer) GetListing(req *peerpb.CopyRequest, stream grpc.ServerStreamingServer[peerpb.CopyPart]) error {
	boot, err := p.authenticate(stream.Context())
	if err != nil {
		return err
	}
	s := p.sync
	missing := status.Error(codes.NotFound, "listing unavailable")
	if s.opts.Listings == nil {
		return missing
	}
	applied := s.senderFor(boot).applied.Load()
	listing, ok := s.opts.Listings.Peek(string(req.Key))
	if !ok || int64(len(listing.Body)) > s.opts.MaxListingSize {
		return missing
	}
	return s.sendCopy(stream, &peerpb.CopyMetadata{
		Header: encodeHeader(listing.Header), Scope: []byte(listing.Scope), Origin: []byte(listing.Origin),
		Size: int64(len(listing.Body)), AgeNs: int64(listing.Age), Applied: applied,
	}, bytes.NewReader(listing.Body))
}

func (s *Syncer) sendCopy(stream grpc.ServerStreamingServer[peerpb.CopyPart], meta *peerpb.CopyMetadata, body io.Reader) error {
	if proto.Size(meta) > maxMeta {
		return status.Error(codes.ResourceExhausted, "copy metadata too large")
	}
	if err := stream.Send(&peerpb.CopyPart{Part: &peerpb.CopyPart_Metadata{Metadata: meta}}); err != nil {
		return err
	}
	for remaining := meta.Size; remaining > 0; {
		chunk := make([]byte, min(copyChunkSize, remaining))
		if _, err := io.ReadFull(body, chunk); err != nil {
			return status.Error(codes.Internal, "cached body ended early")
		}
		if err := stream.Send(&peerpb.CopyPart{Part: &peerpb.CopyPart_Data{Data: chunk}}); err != nil {
			return err
		}
		remaining -= int64(len(chunk))
	}
	s.stats.served.Add(1)
	return nil
}

func (p *peerServer) GetIndex(req *peerpb.IndexRequest, stream grpc.ServerStreamingServer[peerpb.IndexPage]) error {
	boot, err := p.authenticate(stream.Context())
	if err != nil {
		return err
	}
	s := p.sync
	limit := int(min(req.Limit, maxIndexEntries))
	// Treat this as contact, including when the sender just restarted.
	s.senderFor(boot)
	page := &peerpb.IndexPage{}
	bytesSent := 0
	flush := func() error {
		size := proto.Size(page)
		if size == 0 {
			return nil
		}
		bytesSent += size
		if size > maxBatchBody || bytesSent > maxIndexBody {
			return status.Error(codes.ResourceExhausted, "warm-up index too large")
		}
		err := stream.Send(page)
		page = &peerpb.IndexPage{}
		return err
	}
	if s.opts.Cache != nil && limit > 0 {
		for _, k := range s.opts.Cache.Keys(limit) {
			if k.Size <= s.opts.ReplicateMaxObjectSize {
				page.Objects = append(page.Objects, &peerpb.IndexObject{Key: []byte(k.Key)})
			}
			if len(page.Objects) == indexPageEntries {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	if s.opts.Listings != nil && limit > 0 {
		for _, k := range s.opts.Listings.Keys(limit) {
			page.Listings = append(page.Listings, &peerpb.IndexListing{Key: []byte(k.Key), Scope: []byte(k.Scope)})
			if len(page.Objects)+len(page.Listings) == indexPageEntries {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	return flush()
}
