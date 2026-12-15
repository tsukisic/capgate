package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/call"
	pb "github.com/tsukisic/capgate/internal/gen/knowledge/v1"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/tools/kb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	testKBPath = "notes/设计 + 100%.md"
	testKBJob  = "16ba84d9-e032-4190-a14f-11a32cb2d9b7"
)

type testKnowledge struct {
	pb.UnimplementedKnowledgeServer
	accounting *ledger.Ledger
	uploads    chan *pb.CreateDocumentMetadata
}

func checkKBContext(ctx context.Context) error {
	if !slices.Equal(metadata.ValueFromIncomingContext(ctx, "authorization"), []string{"Bearer internal-only"}) {
		return status.Error(codes.Unauthenticated, "missing knowledge token")
	}
	if _, ok := ctx.Deadline(); !ok {
		return status.Error(codes.Internal, "missing deadline")
	}
	return nil
}

func (s testKnowledge) List(ctx context.Context, req *pb.ListRequest) (*pb.ListResponse, error) {
	if err := checkKBContext(ctx); err != nil {
		return nil, err
	}
	switch req.GetPrefix() {
	case "slow":
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	case "unavailable":
		return nil, status.Error(codes.Unavailable, "internal server detail")
	case "..":
		return nil, status.Error(codes.InvalidArgument, "invalid knowledge path")
	case "empty/":
		return &pb.ListResponse{}, nil
	case "notes/":
		if !slices.Equal(req.Tags, []string{"architecture", "design"}) {
			return nil, status.Error(codes.InvalidArgument, "missing tags")
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "unexpected prefix")
	}
	return &pb.ListResponse{
		Directories: []string{"notes/sub/"},
		Documents: []*pb.Document{{
			Path: testKBPath, Title: "设计", Tags: []string{"architecture"},
			UpdatedAt:  timestamppb.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
			ChunkCount: 2, ActiveVersionStatus: "ready", ActiveVersionSeq: new(uint32(2)),
			LatestJobState: pb.JobState_JOB_STATE_FAILED, LatestVersionSeq: new(uint32(3)),
		}, {
			Path: "notes/new.md", Title: "new", UpdatedAt: timestamppb.New(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)),
			LatestJobState: pb.JobState_JOB_STATE_PENDING, LatestVersionSeq: new(uint32(1)),
		}},
	}, nil
}

func (s testKnowledge) CreateDocument(stream pb.Knowledge_CreateDocumentServer) error {
	ctx := stream.Context()
	if err := checkKBContext(ctx); err != nil {
		return err
	}
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	m := first.GetMetadata()
	if m == nil {
		return status.Error(codes.InvalidArgument, "missing metadata")
	}
	if m.Path == "bad" {
		return status.Error(codes.InvalidArgument, "unsupported file type")
	}
	if m.Path != testKBPath || !slices.Equal(m.Tags, []string{"architecture", "design"}) ||
		m.GetFilename() != "design.md" || m.GetContentType() != "application/octet-stream" {
		return status.Error(codes.InvalidArgument, "unexpected metadata")
	}
	project, consumer, err := s.accounting.Owner(ctx, m.ParentRequestId)
	if err != nil || project != "default" || consumer != m.GetConsumerId() || consumer != "me" {
		return status.Error(codes.Internal, "parent request was not committed before upload")
	}
	var uploaded bytes.Buffer
	frames := 0
	for {
		frame, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if len(frame.GetData()) == 0 || len(frame.GetData()) > 64*1024 {
			return status.Error(codes.InvalidArgument, "invalid frame")
		}
		uploaded.Write(frame.GetData())
		frames++
	}
	if frames < 2 || uploaded.String() != strings.Repeat("chunk content\n", 10000) {
		return status.Error(codes.InvalidArgument, "invalid uploaded file")
	}
	s.uploads <- m
	return stream.SendAndClose(&pb.CreateDocumentResponse{JobId: testKBJob})
}

func (s testKnowledge) GetJob(ctx context.Context, req *pb.GetJobRequest) (*pb.GetJobResponse, error) {
	if err := checkKBContext(ctx); err != nil {
		return nil, err
	}
	if req.JobId != testKBJob {
		return nil, status.Error(codes.NotFound, "job not found")
	}
	return &pb.GetJobResponse{JobId: req.JobId, State: pb.JobState_JOB_STATE_FAILED, Error: "document must be UTF-8", VersionSeq: 3}, nil
}

func (s testKnowledge) Read(ctx context.Context, req *pb.ReadRequest) (*pb.ReadResponse, error) {
	if err := checkKBContext(ctx); err != nil {
		return nil, err
	}
	if req.Uri != "kb://"+testKBPath || req.FromChunk == nil || *req.FromChunk != 1 {
		return nil, status.Error(codes.NotFound, "active document not found")
	}
	return &pb.ReadResponse{
		Chunks: []*pb.DocumentChunk{{
			Uri: req.Uri, HeadingPath: "第一章 > 注意事项", Text: "Chunk text",
			PageStart: new(uint32(2)), PageEnd: new(uint32(3)),
		}, {Uri: req.Uri, Text: "No page metadata"}},
		NextChunk: new(uint32(3)),
	}, nil
}

func (s testKnowledge) DeleteDocument(ctx context.Context, req *pb.DeleteDocumentRequest) (*pb.DeleteDocumentResponse, error) {
	if err := checkKBContext(ctx); err != nil {
		return nil, err
	}
	if req.Path != testKBPath {
		return nil, status.Error(codes.NotFound, "document not found")
	}
	return &pb.DeleteDocumentResponse{}, nil
}

func (s testKnowledge) UpdateTags(ctx context.Context, req *pb.UpdateTagsRequest) (*pb.UpdateTagsResponse, error) {
	if err := checkKBContext(ctx); err != nil {
		return nil, err
	}
	if req.Path != testKBPath || (len(req.Tags) != 0 && !slices.Equal(req.Tags, []string{"new, tag"})) {
		return nil, status.Error(codes.InvalidArgument, "unexpected update")
	}
	return &pb.UpdateTagsResponse{}, nil
}

func TestKBAPI(t *testing.T) {
	accounting := ledger.New(pgtest.Open(t))
	fake := testKnowledge{accounting: accounting, uploads: make(chan *pb.CreateDocumentMetadata, 1)}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rpc := grpc.NewServer()
	pb.RegisterKnowledgeServer(rpc, fake)
	go func() { _ = rpc.Serve(listener) }()
	t.Cleanup(rpc.Stop)
	client, err := kb.New(listener.Addr().String(), "internal-only", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	router := kbTestRouter(client, accounting)
	do := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, "/api/kb/"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer door")
		return serveKB(t, router, req, want)
	}
	docs := "documents"
	path := docs + "/notes/" + url.PathEscape(strings.TrimPrefix(testKBPath, "notes/"))
	job := "jobs/" + testKBJob

	for _, endpoint := range []struct{ method, path string }{
		{"GET", docs}, {"GET", job}, {"GET", path},
		{"POST", docs}, {"PATCH", path}, {"DELETE", path},
	} {
		req := httptest.NewRequest(endpoint.method, "/api/kb/"+endpoint.path, nil)
		req.Header.Set("Authorization", "Bearer internal-only")
		serveKB(t, router, req, 401)
	}
	var dir struct {
		Directories []string     `json:"directories"`
		Documents   []kbDocument `json:"documents"`
	}
	decode(t, do("GET", docs+"?prefix=notes%2F&tag=architecture&tag=design", "", 200).Body.Bytes(), &dir)
	if !slices.Equal(dir.Directories, []string{"notes/sub/"}) || len(dir.Documents) != 2 ||
		dir.Documents[0].Path != testKBPath || dir.Documents[0].Title != "设计" ||
		!slices.Equal(dir.Documents[0].Tags, []string{"architecture"}) ||
		dir.Documents[0].ChunkCount != 2 || dir.Documents[0].ActiveVersionStatus != "ready" ||
		dir.Documents[0].ActiveVersionSeq == nil || *dir.Documents[0].ActiveVersionSeq != 2 ||
		dir.Documents[0].LatestJobState != "failed" ||
		dir.Documents[0].LatestVersionSeq == nil || *dir.Documents[0].LatestVersionSeq != 3 ||
		dir.Documents[1].Path != "notes/new.md" || dir.Documents[1].LatestJobState != "pending" ||
		dir.Documents[1].ActiveVersionSeq != nil ||
		dir.Documents[1].LatestVersionSeq == nil || *dir.Documents[1].LatestVersionSeq != 1 {
		t.Fatalf("unexpected kb directory: %+v", dir)
	}
	if w := do("GET", docs+"?prefix=empty/", "", 200); w.Body.String() != `{"directories":[],"documents":[]}` {
		t.Fatal(w.Body.String())
	}
	var jobResp struct {
		JobID      string `json:"job_id"`
		State      string `json:"state"`
		VersionSeq uint32 `json:"version_seq"`
		Error      string `json:"error"`
	}
	decode(t, do("GET", job, "", 200).Body.Bytes(), &jobResp)
	if jobResp.JobID != testKBJob || jobResp.State != "failed" || jobResp.VersionSeq != 3 || jobResp.Error != "document must be UTF-8" {
		t.Fatalf("unexpected kb job: %+v", jobResp)
	}
	var preview struct {
		Chunks    []kbChunk `json:"chunks"`
		NextChunk *uint32   `json:"next_chunk"`
	}
	decode(t, do("GET", path+"?from_chunk=1", "", 200).Body.Bytes(), &preview)
	if len(preview.Chunks) != 2 || preview.Chunks[0].URI != "kb://"+testKBPath ||
		preview.Chunks[0].HeadingPath != "第一章 > 注意事项" || preview.Chunks[0].Text != "Chunk text" ||
		preview.Chunks[0].PageStart == nil || *preview.Chunks[0].PageStart != 2 ||
		preview.Chunks[0].PageEnd == nil || *preview.Chunks[0].PageEnd != 3 ||
		preview.Chunks[1].PageStart != nil || preview.Chunks[1].PageEnd != nil ||
		preview.NextChunk == nil || *preview.NextChunk != 3 {
		t.Fatalf("unexpected kb preview: %+v", preview)
	}
	do("PATCH", path, `{"tags":["new, tag"]}`, 204)
	do("PATCH", path, `{"tags":[]}`, 204)
	do("DELETE", path, "", 204)

	w := serveKB(t, router, kbMultipart(t, testKBPath, strings.Repeat("chunk content\n", 10000)), 202)
	var uploaded struct {
		JobID string `json:"job_id"`
	}
	decode(t, w.Body.Bytes(), &uploaded)
	if uploaded.JobID != testKBJob {
		t.Fatalf("unexpected kb upload: %+v", uploaded)
	}
	id := w.Header().Get("X-Request-Id")
	if m := <-fake.uploads; m.ParentRequestId != id {
		t.Fatalf("metadata request ID %q differs from HTTP request ID %q", m.ParentRequestId, id)
	}
	row, attempts, _, err := accounting.Request(t.Context(), id)
	if err != nil || row.Kind != "ingest" || row.Capability != "kb-ingest" || row.CallerID != "me" ||
		row.Status != call.RequestOK || row.FinishedAt == nil || row.ProtocolIn != nil || len(attempts) != 0 {
		t.Fatalf("unexpected upload ledger entry: %+v, %+v, %v", row, attempts, err)
	}

	do("GET", docs+"?prefix=..", "", 400)
	do("GET", docs+"?tag=%00", "", 400)
	do("GET", "jobs/%20", "", 400)
	do("GET", "jobs/missing", "", 404)
	do("GET", path+"?from_chunk=-1", "", 400)
	do("GET", path+"?from_chunk=1&from_chunk=2", "", 400)
	do("GET", path, "", 404)
	do("PATCH", path, `{"tags":null}`, 400)
	do("PATCH", path, `{"tags":[1]}`, 400)
	do("PATCH", path, `{"tags":[]} {}`, 400)
	do("DELETE", docs+"/", "", 400)
	do("DELETE", docs+"/missing", "", 404)
	do("POST", docs, "not multipart", 400)
	serveKB(t, router, kbMultipart(t, "", "file"), 400)
	serveKB(t, router, kbMultipart(t, testKBPath, strings.Repeat("x", kb.MaxUploadBytes+1)), 413)
	rejected := serveKB(t, router, kbMultipart(t, "bad", "file"), 400)
	row, _, _, err = accounting.Request(t.Context(), rejected.Header().Get("X-Request-Id"))
	if err != nil || row.Status != call.RequestRejected || row.FinishedAt == nil {
		t.Fatalf("unexpected rejected ledger entry: %+v, %v", row, err)
	}
	if w := do("GET", docs+"?prefix=unavailable", "", 503); !strings.Contains(w.Body.String(), "knowledge service unavailable") {
		t.Fatal(w.Body.String())
	}
	if w := do("GET", docs+"?prefix=slow", "", 504); !strings.Contains(w.Body.String(), "deadline exceeded") {
		t.Fatal(w.Body.String())
	}
}

func TestKBDisabled(t *testing.T) {
	req := httptest.NewRequest("GET", "/api/kb/documents", nil)
	req.Header.Set("Authorization", "Bearer door")
	serveKB(t, kbTestRouter(nil, nil), req, 503)
}

type sizeCountingKnowledge struct {
	pb.UnimplementedKnowledgeServer
	sizes chan int
}

func (s sizeCountingKnowledge) CreateDocument(stream pb.Knowledge_CreateDocumentServer) error {
	if err := checkKBContext(stream.Context()); err != nil {
		return err
	}
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	if first.GetMetadata() == nil {
		return status.Error(codes.InvalidArgument, "missing metadata")
	}
	total := 0
	for {
		frame, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		total += len(frame.GetData())
	}
	s.sizes <- total
	return stream.SendAndClose(&pb.CreateDocumentResponse{JobId: testKBJob})
}

func TestKBUploadAndSaveLimits(t *testing.T) {
	if kb.MaxUploadBytes != 30<<20 {
		t.Fatalf("MaxUploadBytes = %d, want 30 MiB", kb.MaxUploadBytes)
	}
	if kb.MaxMarkdownBytes != 10<<20 {
		t.Fatalf("MaxMarkdownBytes = %d, want 10 MiB", kb.MaxMarkdownBytes)
	}
	if maxPreviewRecvBytes != 11<<20 {
		t.Fatalf("maxPreviewRecvBytes = %d, want 11 MiB", maxPreviewRecvBytes)
	}

	accounting := ledger.New(pgtest.Open(t))
	fake := sizeCountingKnowledge{sizes: make(chan int, 2)}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rpc := grpc.NewServer()
	pb.RegisterKnowledgeServer(rpc, fake)
	go func() { _ = rpc.Serve(listener) }()
	t.Cleanup(rpc.Stop)
	client, err := kb.New(listener.Addr().String(), "internal-only", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	log := slog.New(slog.DiscardHandler)
	router := New(log, func(context.Context) error { return nil })
	auth := Authenticate(testStaticResolver{StaticToken: "door"})
	RegisterKB(router.Group("/api/kb", auth), client, accounting, log)
	registerMCP(router.Group("/mcp", auth), client, accounting, log, nil, nil, nil, nil)

	// HTTP upload: exactly 30 MiB succeeds; 30 MiB + 1 B returns 413.
	serveKB(t, router, kbMultipart(t, testKBPath, strings.Repeat("a", kb.MaxUploadBytes)), http.StatusAccepted)
	if got := <-fake.sizes; got != kb.MaxUploadBytes {
		t.Fatalf("uploaded size = %d, want %d", got, kb.MaxUploadBytes)
	}
	serveKB(t, router, kbMultipart(t, testKBPath, strings.Repeat("a", kb.MaxUploadBytes+1)), http.StatusRequestEntityTooLarge)

	// MCP save_knowledge: remains capped at 10 MiB.
	callSave := func(size int) string {
		t.Helper()
		body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"save_knowledge","arguments":{"path":"` +
			testKBPath + `","content":"` + strings.Repeat("b", size) + `"}}}`
		req := mcpPost(t.Context(), "/mcp", "2025-11-25", body)
		req.Header.Set("Authorization", "Bearer door")
		return serveKB(t, router, req, http.StatusOK).Body.String()
	}
	if resp := callSave(kb.MaxMarkdownBytes); !strings.Contains(resp, "searchable once indexing completes") {
		t.Fatalf("save_knowledge at 10 MiB failed: %s", resp)
	}
	if got := <-fake.sizes; got != kb.MaxMarkdownBytes {
		t.Fatalf("save_knowledge size = %d, want %d", got, kb.MaxMarkdownBytes)
	}
	if resp := callSave(kb.MaxMarkdownBytes + 1); !strings.Contains(resp, `"isError":true`) || !strings.Contains(resp, "10 MiB") {
		t.Fatalf("save_knowledge at 10 MiB + 1 B did not reject: %s", resp)
	}
}

func kbTestRouter(client *kb.Client, accounting *ledger.Ledger) *gin.Engine {
	log := slog.New(slog.DiscardHandler)
	router := New(log, func(context.Context) error { return nil })
	RegisterKB(router.Group("/api/kb", Authenticate(testStaticResolver{StaticToken: "door"})), client, accounting, log)
	return router
}

func serveKB(t *testing.T, router http.Handler, req *http.Request, want int) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	if w.Code != want {
		t.Fatalf("%s %s: want %d, got %d: %s", req.Method, req.URL, want, w.Code, w.Body.String())
	}
	return w
}

func kbMultipart(t *testing.T, path, content string) *http.Request {
	t.Helper()
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for _, field := range [][2]string{{"path", path}, {"tags", "architecture"}, {"tags", "design"}} {
		if err := writer.WriteField(field[0], field[1]); err != nil {
			t.Fatal(err)
		}
	}
	file, err := writer.CreateFormFile("file", "design.md")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(file, content); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/api/kb/documents", &body)
	req.Header.Set("Authorization", "Bearer door")
	req.Header.Set("Content-Type", writer.FormDataContentType())
	return req
}
