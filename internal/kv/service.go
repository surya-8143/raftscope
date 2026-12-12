package kv

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/protoadapt"

	kvv1 "github.com/surya-8143/raftscope/gen/kv/v1"
	"github.com/surya-8143/raftscope/internal/raft"
)

// Errors a Backend returns.
var (
	// ErrNotLeader: this server is not the leader; see Backend.Leader.
	ErrNotLeader = errors.New("kv: not the leader")
	// ErrUnknownOutcome: the server lost track of a write (it stopped
	// being leader before the write committed, or the entry was replaced).
	// The write may or may not have executed; retrying it with the same
	// session is safe.
	ErrUnknownOutcome = errors.New("kv: write outcome unknown, retry")
	// ErrStopped: the server is shutting down.
	ErrStopped = errors.New("kv: server stopped")
	// ErrBusy: the leader is handing leadership over and takes no writes
	// for a moment. Nothing was executed; retry.
	ErrBusy = errors.New("kv: leadership transfer in progress, retry")
)

// Limits on request sizes.
const (
	MaxKeySize   = 1 << 10
	MaxValueSize = 512 << 10
)

// Header says which server answered and where in the log the operation
// took effect.
type Header struct {
	NodeID raft.NodeID
	Term   uint64
	Index  uint64
}

func (h Header) proto() *kvv1.ResponseHeader {
	return &kvv1.ResponseHeader{NodeId: uint64(h.NodeID), Term: h.Term, Index: h.Index}
}

// Backend is what the service needs from a Raft node.
type Backend interface {
	// Write proposes an encoded command and waits until it is applied.
	Write(ctx context.Context, cmd []byte) (Result, Header, error)
	// Read runs fn against the state machine, either after confirming
	// leadership with ReadIndex (linearizable) or right away on the local
	// state (stale). fn runs on the node's state machine goroutine and must
	// not keep references to it.
	Read(ctx context.Context, linearizable bool, fn func(*StateMachine)) (Header, error)
	// Leader returns the leader this server knows of, and its address.
	Leader() (raft.NodeID, string)
}

// Service implements kvv1.KVServiceServer on top of a Backend.
type Service struct {
	kvv1.UnimplementedKVServiceServer
	b Backend
}

// NewService returns the gRPC service for b.
func NewService(b Backend) *Service { return &Service{b: b} }

func checkKey(key string) error {
	switch {
	case key == "":
		return status.Error(codes.InvalidArgument, "empty key")
	case len(key) > MaxKeySize:
		return status.Errorf(codes.InvalidArgument, "key longer than %d bytes", MaxKeySize)
	}
	return nil
}

func checkValue(v []byte) error {
	if len(v) > MaxValueSize {
		return status.Errorf(codes.InvalidArgument, "value longer than %d bytes", MaxValueSize)
	}
	return nil
}

// toStatus maps backend errors to gRPC status errors.
func (s *Service) toStatus(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrNotLeader):
		id, addr := s.b.Leader()
		if id == raft.None {
			return status.Error(codes.Unavailable, "no leader known yet")
		}
		st := status.New(codes.FailedPrecondition, fmt.Sprintf("not the leader; the leader is %v at %s", id, addr))
		if d, derr := st.WithDetails(protoadapt.MessageV1Of(&kvv1.NotLeader{LeaderId: uint64(id), LeaderAddr: addr})); derr == nil {
			st = d
		}
		return st.Err()
	case errors.Is(err, ErrUnknownOutcome), errors.Is(err, ErrStopped), errors.Is(err, ErrBusy):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, ErrSessionExpired):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, ErrBadCommand):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Internal, err.Error())
}

func (s *Service) write(ctx context.Context, cmd *kvv1.Command) (Result, Header, error) {
	data, err := EncodeCommand(cmd)
	if err != nil {
		return Result{}, Header{}, status.Error(codes.InvalidArgument, err.Error())
	}
	r, h, err := s.b.Write(ctx, data)
	if err == nil {
		err = r.Err
	}
	return r, h, s.toStatus(err)
}

func (s *Service) Put(ctx context.Context, req *kvv1.PutRequest) (*kvv1.PutResponse, error) {
	if err := checkKey(req.GetKey()); err != nil {
		return nil, err
	}
	if err := checkValue(req.GetValue()); err != nil {
		return nil, err
	}
	_, h, err := s.write(ctx, &kvv1.Command{Op: &kvv1.Command_Put{Put: req}})
	if err != nil {
		return nil, err
	}
	return &kvv1.PutResponse{Header: h.proto()}, nil
}

func (s *Service) Delete(ctx context.Context, req *kvv1.DeleteRequest) (*kvv1.DeleteResponse, error) {
	if err := checkKey(req.GetKey()); err != nil {
		return nil, err
	}
	r, h, err := s.write(ctx, &kvv1.Command{Op: &kvv1.Command_Delete{Delete: req}})
	if err != nil {
		return nil, err
	}
	return &kvv1.DeleteResponse{Header: h.proto(), Deleted: r.Deleted}, nil
}

func (s *Service) CompareAndSwap(ctx context.Context, req *kvv1.CompareAndSwapRequest) (*kvv1.CompareAndSwapResponse, error) {
	if err := checkKey(req.GetKey()); err != nil {
		return nil, err
	}
	if err := checkValue(req.GetValue()); err != nil {
		return nil, err
	}
	r, h, err := s.write(ctx, &kvv1.Command{Op: &kvv1.Command_CompareAndSwap{CompareAndSwap: req}})
	if err != nil {
		return nil, err
	}
	return &kvv1.CompareAndSwapResponse{Header: h.proto(), Swapped: r.Swapped, Found: r.Found, Current: r.Current}, nil
}

func (s *Service) Get(ctx context.Context, req *kvv1.GetRequest) (*kvv1.GetResponse, error) {
	if err := checkKey(req.GetKey()); err != nil {
		return nil, err
	}
	resp := &kvv1.GetResponse{}
	linearizable := req.GetConsistency() != kvv1.Consistency_CONSISTENCY_STALE
	h, err := s.b.Read(ctx, linearizable, func(sm *StateMachine) {
		v, ok := sm.Get(req.GetKey())
		resp.Found, resp.Value = ok, v
	})
	if err != nil {
		return nil, s.toStatus(err)
	}
	resp.Header = h.proto()
	return resp, nil
}
