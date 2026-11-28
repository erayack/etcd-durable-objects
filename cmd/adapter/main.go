package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type wireKV struct {
	Key            []byte `json:"key"`
	Value          []byte `json:"value"`
	CreateRevision int64  `json:"create_revision"`
	ModRevision    int64  `json:"mod_revision"`
	Version        int64  `json:"version"`
	Lease          string `json:"lease"`
}

func (k *wireKV) proto() *mvccpb.KeyValue {
	if k == nil {
		return nil
	}
	id, _ := strconv.ParseInt(k.Lease, 10, 64)
	return &mvccpb.KeyValue{Key: k.Key, Value: k.Value, CreateRevision: k.CreateRevision, ModRevision: k.ModRevision, Version: k.Version, Lease: id}
}

type wireEvent struct {
	Type     string  `json:"type"`
	KV       *wireKV `json:"kv"`
	Previous *wireKV `json:"prev_kv"`
}
type result struct {
	Revision    int64       `json:"revision"`
	KVs         []*wireKV   `json:"kvs"`
	Previous    *wireKV     `json:"prev_kv"`
	PreviousKVs []*wireKV   `json:"prev_kvs"`
	Count       int64       `json:"count"`
	Deleted     int64       `json:"deleted"`
	More        bool        `json:"more"`
	Events      []wireEvent `json:"events"`
	ID          string      `json:"id"`
	TTL         int64       `json:"ttl"`
	GrantedTTL  int64       `json:"granted_ttl"`
	Keys        [][]byte    `json:"keys"`
	Leases      []string    `json:"leases"`
	Error       *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}
type server struct {
	pb.UnimplementedKVServer
	pb.UnimplementedWatchServer
	pb.UnimplementedLeaseServer
	backend string
	http    *http.Client
}

const (
	syntheticClusterID uint64 = 1
	syntheticMemberID  uint64 = 1
)

func header(revision int64) *pb.ResponseHeader {
	return &pb.ResponseHeader{ClusterId: syntheticClusterID, MemberId: syntheticMemberID, Revision: revision}
}
func (s *server) call(ctx context.Context, args map[string]any) (*result, error) {
	data, err := json.Marshal(args)
	if err != nil {
		return nil, status.Error(codes.Internal, "encoding storage request")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.backend+"/rpc", bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := s.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return nil, status.Error(codes.Unavailable, "Durable Object backend unavailable")
	}
	defer response.Body.Close()
	var r result
	body, readErr := io.ReadAll(io.LimitReader(response.Body, (8<<20)+1))
	if readErr != nil || len(body) > 8<<20 {
		return nil, status.Error(codes.Unavailable, "Durable Object response exceeds its size limit")
	}
	if err = json.Unmarshal(body, &r); err != nil {
		return nil, status.Error(codes.Unavailable, "invalid Durable Object response")
	}
	if r.Error != nil {
		code := map[string]codes.Code{"invalid_argument": codes.InvalidArgument, "resource_exhausted": codes.ResourceExhausted, "not_found": codes.NotFound, "already_exists": codes.AlreadyExists, "unimplemented": codes.Unimplemented, "permission_denied": codes.PermissionDenied}[r.Error.Code]
		if code == codes.OK {
			code = codes.Internal
		}
		return nil, status.Error(code, r.Error.Message)
	}
	if response.StatusCode != http.StatusOK || r.Revision < 1 {
		return nil, status.Error(codes.Unavailable, "invalid Durable Object status or revision")
	}
	return &r, nil
}
func unsupported(what string) error {
	return status.Error(codes.Unimplemented, what+" is not supported")
}
func (s *server) Put(ctx context.Context, q *pb.PutRequest) (*pb.PutResponse, error) {
	if q.IgnoreValue || q.IgnoreLease {
		return nil, unsupported("ignore_value / ignore_lease")
	}
	r, err := s.call(ctx, map[string]any{"op": "put", "key": q.Key, "value": q.Value, "lease": strconv.FormatInt(q.Lease, 10), "prev_kv": q.PrevKv})
	if err != nil {
		return nil, err
	}
	return &pb.PutResponse{Header: header(r.Revision), PrevKv: r.Previous.proto()}, nil
}
func (s *server) Range(ctx context.Context, q *pb.RangeRequest) (*pb.RangeResponse, error) {
	if q.Revision != 0 || q.SortOrder != pb.RangeRequest_NONE || q.SortTarget != pb.RangeRequest_KEY || q.MinModRevision != 0 || q.MaxModRevision != 0 || q.MinCreateRevision != 0 || q.MaxCreateRevision != 0 {
		return nil, unsupported("historical / sorted / revision-filtered range")
	}
	r, err := s.call(ctx, map[string]any{"op": "range", "key": q.Key, "range_end": q.RangeEnd, "limit": q.Limit, "keys_only": q.KeysOnly, "count_only": q.CountOnly})
	if err != nil {
		return nil, err
	}
	out := &pb.RangeResponse{Header: header(r.Revision), Count: r.Count, More: r.More}
	for _, kv := range r.KVs {
		out.Kvs = append(out.Kvs, kv.proto())
	}
	return out, nil
}
func (s *server) DeleteRange(ctx context.Context, q *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) {
	r, err := s.call(ctx, map[string]any{"op": "delete", "key": q.Key, "range_end": q.RangeEnd, "prev_kv": q.PrevKv})
	if err != nil {
		return nil, err
	}
	out := &pb.DeleteRangeResponse{Header: header(r.Revision), Deleted: r.Deleted}
	for _, kv := range r.PreviousKVs {
		out.PrevKvs = append(out.PrevKvs, kv.proto())
	}
	return out, nil
}
func (s *server) LeaseGrant(ctx context.Context, q *pb.LeaseGrantRequest) (*pb.LeaseGrantResponse, error) {
	r, err := s.call(ctx, map[string]any{"op": "grant", "id": strconv.FormatInt(q.ID, 10), "ttl": q.TTL})
	if err != nil {
		return nil, err
	}
	id, _ := strconv.ParseInt(r.ID, 10, 64)
	return &pb.LeaseGrantResponse{Header: header(r.Revision), ID: id, TTL: r.TTL}, nil
}
func (s *server) LeaseRevoke(ctx context.Context, q *pb.LeaseRevokeRequest) (*pb.LeaseRevokeResponse, error) {
	r, err := s.call(ctx, map[string]any{"op": "revoke", "id": strconv.FormatInt(q.ID, 10)})
	if err != nil {
		return nil, err
	}
	return &pb.LeaseRevokeResponse{Header: header(r.Revision)}, nil
}
func (s *server) LeaseTimeToLive(ctx context.Context, q *pb.LeaseTimeToLiveRequest) (*pb.LeaseTimeToLiveResponse, error) {
	r, err := s.call(ctx, map[string]any{"op": "ttl", "id": strconv.FormatInt(q.ID, 10), "keys": q.Keys})
	if err != nil {
		return nil, err
	}
	return &pb.LeaseTimeToLiveResponse{Header: header(r.Revision), ID: q.ID, TTL: r.TTL, GrantedTTL: r.GrantedTTL, Keys: r.Keys}, nil
}
func (s *server) LeaseLeases(ctx context.Context, q *pb.LeaseLeasesRequest) (*pb.LeaseLeasesResponse, error) {
	r, err := s.call(ctx, map[string]any{"op": "leases"})
	if err != nil {
		return nil, err
	}
	out := &pb.LeaseLeasesResponse{Header: header(r.Revision)}
	for _, v := range r.Leases {
		id, _ := strconv.ParseInt(v, 10, 64)
		out.Leases = append(out.Leases, &pb.LeaseStatus{ID: id})
	}
	return out, nil
}
func (s *server) LeaseKeepAlive(stream pb.Lease_LeaseKeepAliveServer) error {
	for {
		q, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		r, err := s.call(stream.Context(), map[string]any{"op": "keepalive", "id": strconv.FormatInt(q.ID, 10)})
		if err != nil {
			return err
		}
		if err = stream.Send(&pb.LeaseKeepAliveResponse{Header: header(r.Revision), ID: q.ID, TTL: r.TTL}); err != nil {
			return err
		}
	}
}

type watching struct {
	id              int64
	cancel          context.CancelFunc
	cursor          int64
	prev            bool
	noPut, noDelete bool
	progress        bool
	lastProgress    time.Time
}
type notification struct {
	w   *watching
	r   *result
	err error
}

func (s *server) poll(ctx context.Context, w *watching, key, end []byte, after int64, ready chan<- notification) {
	timer := time.NewTicker(75 * time.Millisecond)
	defer timer.Stop()
	for {
		r, err := s.call(ctx, map[string]any{"op": "events", "key": key, "range_end": end, "after_revision": after})
		select {
		case ready <- notification{w: w, r: r, err: err}:
		case <-ctx.Done():
			return
		}
		if err != nil {
			return
		}
		if r.Revision > after {
			after = r.Revision
		}
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
	}
}
func (s *server) Watch(stream pb.Watch_WatchServer) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	type input struct {
		request *pb.WatchRequest
		err     error
	}
	requests := make(chan input, 8)
	ready := make(chan notification, 32)
	go func() {
		for {
			q, err := stream.Recv()
			select {
			case requests <- input{request: q, err: err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	watches := map[int64]*watching{}
	var sequence int64
	defer func() {
		for _, w := range watches {
			w.cancel()
		}
	}()
	send := func(r *pb.WatchResponse) error { return stream.Send(r) }
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case message := <-requests:
			if message.err != nil {
				if errors.Is(message.err, io.EOF) {
					requests = nil
					if len(watches) == 0 {
						return nil
					}
					continue
				}
				return message.err
			}
			q := message.request
			if create := q.GetCreateRequest(); create != nil {
				id := create.WatchId
				if id == 0 {
					for {
						sequence++
						if watches[sequence] == nil {
							id = sequence
							break
						}
					}
				}
				current, err := s.call(ctx, map[string]any{"op": "current"})
				if err != nil {
					return err
				}
				reason := ""
				if len(create.Key) == 0 {
					reason = "key is not provided"
				}
				if create.StartRevision < 0 || create.StartRevision > current.Revision+1 {
					reason = "start revision must be between 0 and current revision + 1"
				}
				if create.Fragment {
					reason = "watch fragmentation is not supported"
				}
				for _, filter := range create.Filters {
					if filter != pb.WatchCreateRequest_NOPUT && filter != pb.WatchCreateRequest_NODELETE {
						reason = "unknown watch filter"
					}
				}
				if watches[id] != nil {
					reason = "watch ID already exists"
				}
				if reason != "" {
					if err = send(&pb.WatchResponse{Header: header(current.Revision), WatchId: -1, Created: true, Canceled: true, CancelReason: reason}); err != nil {
						return err
					}
					continue
				}
				after := create.StartRevision - 1
				if create.StartRevision == 0 {
					after = current.Revision
				}
				watchCtx, stop := context.WithCancel(ctx)
				w := &watching{id: id, cancel: stop, cursor: after, prev: create.PrevKv, progress: create.ProgressNotify, lastProgress: time.Now()}
				for _, f := range create.Filters {
					if f == pb.WatchCreateRequest_NOPUT {
						w.noPut = true
					}
					if f == pb.WatchCreateRequest_NODELETE {
						w.noDelete = true
					}
				}
				watches[id] = w
				if err = send(&pb.WatchResponse{Header: header(current.Revision), WatchId: id, Created: true}); err != nil {
					return err
				}
				go s.poll(watchCtx, w, create.Key, create.RangeEnd, after, ready)
			} else if request := q.GetCancelRequest(); request != nil {
				revision := int64(1)
				if w := watches[request.WatchId]; w != nil {
					revision = w.cursor
					w.cancel()
					delete(watches, request.WatchId)
				}
				if err := send(&pb.WatchResponse{Header: header(revision), WatchId: request.WatchId, Canceled: true}); err != nil {
					return err
				}
			} else if q.GetProgressRequest() != nil {
				for _, w := range watches {
					if err := send(&pb.WatchResponse{Header: header(w.cursor), WatchId: w.id}); err != nil {
						return err
					}
				}
			}
		case n := <-ready:
			w := n.w
			if watches[w.id] != w {
				continue
			}
			if n.err != nil {
				w.cancel()
				delete(watches, w.id)
				if err := send(&pb.WatchResponse{Header: header(w.cursor), WatchId: w.id, Canceled: true, CancelReason: "Durable Object backend unavailable; reconnect with the last event revision + 1"}); err != nil {
					return err
				}
				if requests == nil && len(watches) == 0 {
					return nil
				}
				continue
			}
			if n.r.Revision > w.cursor {
				w.cursor = n.r.Revision
			}
			out := &pb.WatchResponse{Header: header(w.cursor), WatchId: w.id}
			for _, event := range n.r.Events {
				if event.Type == "PUT" && w.noPut || event.Type == "DELETE" && w.noDelete {
					continue
				}
				kind := mvccpb.PUT
				if event.Type == "DELETE" {
					kind = mvccpb.DELETE
				}
				e := &mvccpb.Event{Type: kind, Kv: event.KV.proto()}
				if w.prev {
					e.PrevKv = event.Previous.proto()
				}
				out.Events = append(out.Events, e)
			}
			progress := w.progress && time.Since(w.lastProgress) >= 5*time.Second
			if len(out.Events) > 0 || progress {
				if err := send(out); err != nil {
					return err
				}
				w.lastProgress = time.Now()
			}
		}
	}
}
func main() {
	listen := flag.String("listen", "127.0.0.1:23790", "loopback-only plaintext gRPC endpoint")
	backend := flag.String("backend", "http://127.0.0.1:18787", "local workerd Durable Object backend")
	flag.Parse()
	cert, key, clientCA := os.Getenv("ETCD_TLS_CERT"), os.Getenv("ETCD_TLS_KEY"), os.Getenv("ETCD_TLS_CLIENT_CA")
	tlsOptions, err := transportOptions(cert, key, clientCA)
	if err != nil {
		log.Fatal(err)
	}
	if err = validateEndpoints(*listen, *backend, len(tlsOptions) > 0); err != nil {
		log.Fatal(err)
	}
	l, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	s := &server{backend: *backend, http: backendHTTPClient()}
	g := grpc.NewServer(append(tlsOptions, grpc.MaxRecvMsgSize(1<<20))...)
	pb.RegisterKVServer(g, s)
	pb.RegisterWatchServer(g, s)
	pb.RegisterLeaseServer(g, s)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() { <-ctx.Done(); g.Stop() }()
	log.Printf("etcd gRPC %s -> Durable Object %s; unsupported: Raft, auth, transactions", *listen, *backend)
	if err = g.Serve(l); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		log.Fatal(fmt.Errorf("serve: %w", err))
	}
}
