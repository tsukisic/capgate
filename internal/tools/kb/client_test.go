package kb

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/gateway/internal/delegation"
	pb "github.com/tsukisic/gateway/internal/gen/knowledge/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type captureKBServer struct {
	pb.UnimplementedKnowledgeServer
	mu          sync.Mutex
	searchAuth  []string
	searchDeleg []string
	uploadAuth  []string
	uploadDeleg []string
}

func (s *captureKBServer) Search(ctx context.Context, _ *pb.SearchRequest) (*pb.SearchResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.searchAuth = metadata.ValueFromIncomingContext(ctx, "authorization")
	s.searchDeleg = metadata.ValueFromIncomingContext(ctx, delegation.MetadataKey)
	return &pb.SearchResponse{}, nil
}

func (s *captureKBServer) CreateDocument(stream pb.Knowledge_CreateDocumentServer) error {
	ctx := stream.Context()
	s.mu.Lock()
	s.uploadAuth = metadata.ValueFromIncomingContext(ctx, "authorization")
	s.uploadDeleg = metadata.ValueFromIncomingContext(ctx, delegation.MetadataKey)
	s.mu.Unlock()
	for {
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	return stream.SendAndClose(&pb.CreateDocumentResponse{JobId: "job-1"})
}

func TestClientDelegationMetadataUnaryAndStream(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &captureKBServer{}
	rpc := grpc.NewServer()
	pb.RegisterKnowledgeServer(rpc, srv)
	go func() { _ = rpc.Serve(listener) }()
	t.Cleanup(rpc.Stop)

	client, err := New(listener.Addr().String(), "svc-secret", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	// Without delegation token (single_user compatibility): no x-delegation header sent.
	if _, err := client.Search(t.Context(), &pb.SearchRequest{Query: "q"}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(srv.searchAuth, []string{"Bearer svc-secret"}) || len(srv.searchDeleg) != 0 {
		t.Fatalf("unary without delegation: auth=%v deleg=%v", srv.searchAuth, srv.searchDeleg)
	}
	if _, err := client.Upload(t.Context(), &pb.CreateDocumentMetadata{Path: "a.md"}, strings.NewReader("hi")); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(srv.uploadAuth, []string{"Bearer svc-secret"}) || len(srv.uploadDeleg) != 0 {
		t.Fatalf("stream without delegation: auth=%v deleg=%v", srv.uploadAuth, srv.uploadDeleg)
	}

	// With delegation token: both unary and streaming Upload carry x-delegation.
	ctx := delegation.WithToken(t.Context(), "signed-jwt-token")
	if _, err := client.Search(ctx, &pb.SearchRequest{Query: "q"}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(srv.searchDeleg, []string{"signed-jwt-token"}) {
		t.Fatalf("unary x-delegation = %v", srv.searchDeleg)
	}
	if _, err := client.Upload(ctx, &pb.CreateDocumentMetadata{Path: "a.md"}, strings.NewReader("hi")); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(srv.uploadDeleg, []string{"signed-jwt-token"}) {
		t.Fatalf("stream x-delegation = %v", srv.uploadDeleg)
	}

	// DeadlineFor respects parent deadline when shorter than client timeout.
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	if got := client.DeadlineFor(t.Context(), now); !got.Equal(now.Add(2 * time.Second)) {
		t.Fatalf("default deadline = %v", got)
	}
	shortCtx, cancel := context.WithDeadline(t.Context(), now.Add(500*time.Millisecond))
	defer cancel()
	if got := client.DeadlineFor(shortCtx, now); !got.Equal(now.Add(500 * time.Millisecond)) {
		t.Fatalf("short parent deadline = %v", got)
	}
}
