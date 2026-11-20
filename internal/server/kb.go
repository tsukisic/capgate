package server

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/call"
	knowledgev1 "github.com/tsukisic/gateway/internal/gen/knowledge/v1"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/requestid"
	"github.com/tsukisic/gateway/internal/tools/kb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type kbAPI struct {
	client     *kb.Client
	accounting *ledger.Ledger
	log        *slog.Logger
}

func RegisterKB(r *gin.RouterGroup, client *kb.Client, accounting *ledger.Ledger, log *slog.Logger) {
	api := kbAPI{client: client, accounting: accounting, log: log}
	if client == nil {
		r.Use(func(c *gin.Context) {
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "knowledge service is disabled"})
		})
	}
	r.GET("/documents", api.list)
	r.POST("/documents", api.upload)
	r.GET("/jobs/:id", api.job)
	r.GET("/documents/*path", api.preview)
	r.PATCH("/documents/*path", api.updateTags)
	r.DELETE("/documents/*path", api.delete)
}

type kbDocument struct {
	Path                string    `json:"path"`
	Title               string    `json:"title"`
	Tags                []string  `json:"tags"`
	UpdatedAt           time.Time `json:"updated_at"`
	ChunkCount          uint32    `json:"chunk_count"`
	ActiveVersionStatus string    `json:"active_version_status"`
	ActiveVersionSeq    *uint32   `json:"active_version_seq"`
	LatestJobState      string    `json:"latest_job_state"`
	LatestVersionSeq    *uint32   `json:"latest_version_seq"`
}

type kbChunk struct {
	URI         string  `json:"uri"`
	HeadingPath string  `json:"heading_path"`
	Text        string  `json:"text"`
	PageStart   *uint32 `json:"page_start"`
	PageEnd     *uint32 `json:"page_end"`
}

func projectKBChunk(chunk *knowledgev1.DocumentChunk) kbChunk {
	return kbChunk{
		URI: chunk.Uri, HeadingPath: chunk.HeadingPath, Text: chunk.Text,
		PageStart: chunk.PageStart, PageEnd: chunk.PageEnd,
	}
}

func projectKBDocument(doc *knowledgev1.Document) kbDocument {
	return kbDocument{
		Path: doc.Path, Title: doc.Title, Tags: append([]string{}, doc.Tags...),
		UpdatedAt: doc.UpdatedAt.AsTime(), ChunkCount: doc.ChunkCount,
		ActiveVersionStatus: doc.ActiveVersionStatus, ActiveVersionSeq: doc.ActiveVersionSeq,
		LatestJobState: kbJobState(doc.LatestJobState), LatestVersionSeq: doc.LatestVersionSeq,
	}
}

func kbJobState(state knowledgev1.JobState) string {
	switch state {
	case knowledgev1.JobState_JOB_STATE_PENDING:
		return "pending"
	case knowledgev1.JobState_JOB_STATE_RUNNING:
		return "running"
	case knowledgev1.JobState_JOB_STATE_DONE:
		return "done"
	case knowledgev1.JobState_JOB_STATE_FAILED:
		return "failed"
	default:
		return "unknown"
	}
}

func (api kbAPI) list(c *gin.Context) {
	query := &knowledgev1.ListRequest{Tags: c.QueryArray("tag")}
	if prefix, ok := c.GetQuery("prefix"); ok {
		query.Prefix = &prefix
	}
	if !utf8.ValidString(query.GetPrefix()) || slices.ContainsFunc(query.Tags, invalidKBText) {
		kbError(c, http.StatusBadRequest, "invalid prefix or tag")
		return
	}
	res, err := api.client.List(c.Request.Context(), query)
	if err != nil {
		api.rpcError(c, err)
		return
	}
	documents := make([]kbDocument, 0, len(res.Documents))
	for _, doc := range res.Documents {
		documents = append(documents, projectKBDocument(doc))
	}
	c.JSON(http.StatusOK, gin.H{
		"directories": append([]string{}, res.Directories...),
		"documents":   documents,
	})
}

func (api kbAPI) upload(c *gin.Context) {
	started := time.Now()
	req := c.Request
	req.Body = http.MaxBytesReader(c.Writer, req.Body, kb.MaxUploadBytes+1024*1024)
	if err := req.ParseMultipartForm(1024 * 1024); err != nil {
		kbBodyError(c, err, "expected multipart form with path and file")
		return
	}
	form := req.MultipartForm
	defer func() { _ = form.RemoveAll() }()
	paths, files := form.Value["path"], form.File["file"]
	tags := form.Value["tags"]
	if len(paths) != 1 || paths[0] == "" || invalidKBText(paths[0]) || len(files) != 1 || slices.ContainsFunc(tags, invalidKBText) {
		kbError(c, http.StatusBadRequest, "expected one path, one file and valid tags")
		return
	}
	header := files[0]
	if header.Size > kb.MaxUploadBytes {
		kbError(c, http.StatusRequestEntityTooLarge, "upload exceeds 10 MiB")
		return
	}
	file, err := header.Open()
	if err != nil {
		api.log.Error("open multipart upload", "request_id", requestid.FromContext(req.Context()), "error", err)
		kbError(c, http.StatusInternalServerError, "could not read uploaded file")
		return
	}
	defer func() { _ = file.Close() }()

	ctx := req.Context()
	principal := identity.FromContext(ctx)
	invocation := call.Call{ID: requestid.FromContext(ctx), Capability: "kb-ingest", StartedAt: started}
	if err := api.accounting.StartIngest(ctx, invocation, principal, c.GetHeader("X-Client"), c.GetHeader("X-Trace-Id")); err != nil {
		api.log.Error("ledger start", "request_id", invocation.ID, "error", err)
		kbError(c, http.StatusServiceUnavailable, "ledger unavailable")
		return
	}
	result, err := api.client.Upload(ctx, &knowledgev1.CreateDocumentMetadata{
		Path: paths[0], Tags: tags, Filename: &header.Filename,
		ContentType:     new(header.Header.Get("Content-Type")),
		ParentRequestId: invocation.ID, ConsumerId: &principal.ConsumerID,
	}, file)
	state := call.RequestOK
	switch status.Code(err) {
	case codes.OK:
	case codes.InvalidArgument, codes.ResourceExhausted:
		state = call.RequestRejected
	case codes.Canceled:
		state = call.RequestClientCanceled
	default:
		state = call.RequestUpstreamFailed
	}
	if finishErr := api.accounting.FinishWithoutAttempts(invocation, state, time.Now()); finishErr != nil {
		api.log.Error("ledger finish", "request_id", invocation.ID, "error", finishErr)
	}
	if err != nil {
		api.rpcError(c, err)
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"job_id": result.JobId})
}

func (api kbAPI) job(c *gin.Context) {
	id := c.Param("id")
	if strings.TrimSpace(id) == "" || invalidKBText(id) {
		kbError(c, http.StatusBadRequest, "invalid job ID")
		return
	}
	res, err := api.client.GetJob(c.Request.Context(), &knowledgev1.GetJobRequest{JobId: id})
	if err != nil {
		api.rpcError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"job_id": res.JobId, "state": kbJobState(res.State),
		"version_seq": res.VersionSeq, "error": res.Error,
	})
}

func (api kbAPI) preview(c *gin.Context) {
	path, ok := kbPath(c)
	if !ok {
		return
	}
	query := &knowledgev1.ReadRequest{Uri: "kb://" + path}
	if raw, present := c.Request.URL.Query()["from_chunk"]; present {
		offset, err := strconv.ParseUint(raw[0], 10, 32)
		if len(raw) != 1 || err != nil {
			kbError(c, http.StatusBadRequest, "from_chunk must be an unsigned chunk index")
			return
		}
		query.FromChunk = new(uint32(offset))
	}
	res, err := api.client.Read(c.Request.Context(), query, grpc.MaxCallRecvMsgSize(kb.MaxUploadBytes+1024*1024))
	if err != nil {
		api.rpcError(c, err)
		return
	}
	chunks := make([]kbChunk, 0, len(res.Chunks))
	for _, chunk := range res.Chunks {
		chunks = append(chunks, projectKBChunk(chunk))
	}
	c.JSON(http.StatusOK, gin.H{"chunks": chunks, "next_chunk": res.NextChunk})
}

func (api kbAPI) updateTags(c *gin.Context) {
	path, ok := kbPath(c)
	if !ok {
		return
	}
	var body struct {
		Tags []string `json:"tags"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 1024*1024))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil {
		kbBodyError(c, err, "expected a JSON object with a tags array")
		return
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		kbBodyError(c, err, "expected a single JSON object")
		return
	}
	if body.Tags == nil || slices.ContainsFunc(body.Tags, invalidKBText) {
		kbError(c, http.StatusBadRequest, "expected a tags array of strings")
		return
	}
	if _, err := api.client.UpdateTags(c.Request.Context(), &knowledgev1.UpdateTagsRequest{Path: path, Tags: body.Tags}); err != nil {
		api.rpcError(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func (api kbAPI) delete(c *gin.Context) {
	path, ok := kbPath(c)
	if !ok {
		return
	}
	if _, err := api.client.DeleteDocument(c.Request.Context(), &knowledgev1.DeleteDocumentRequest{Path: path}); err != nil {
		api.rpcError(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func kbPath(c *gin.Context) (string, bool) {
	// Gin matches the decoded URL.Path and includes the separator in a catch-all.
	path := strings.TrimPrefix(c.Param("path"), "/")
	if path == "" || invalidKBText(path) {
		kbError(c, http.StatusBadRequest, "invalid knowledge path")
		return "", false
	}
	return path, true
}

func invalidKBText(text string) bool {
	return !utf8.ValidString(text) || strings.ContainsRune(text, 0)
}

func kbBodyError(c *gin.Context, err error, message string) {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		kbError(c, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	kbError(c, http.StatusBadRequest, message)
}

func kbError(c *gin.Context, code int, message string) {
	c.JSON(code, gin.H{"error": message})
}

func (api kbAPI) rpcError(c *gin.Context, err error) {
	rpc := status.Convert(err)
	code, message := http.StatusBadGateway, "knowledge service failed"
	switch rpc.Code() {
	case codes.InvalidArgument:
		code, message = http.StatusBadRequest, rpc.Message()
	case codes.NotFound:
		code, message = http.StatusNotFound, rpc.Message()
	case codes.ResourceExhausted:
		if c.Request.Method == http.MethodPost {
			code, message = http.StatusRequestEntityTooLarge, "upload exceeds 10 MiB"
		}
	case codes.Unavailable:
		code, message = http.StatusServiceUnavailable, "knowledge service unavailable"
	case codes.DeadlineExceeded:
		code, message = http.StatusGatewayTimeout, "knowledge service deadline exceeded"
	case codes.Canceled:
		code, message = http.StatusServiceUnavailable, "knowledge request canceled"
	}
	if code >= 500 {
		api.log.Warn("knowledge RPC failed", "request_id", requestid.FromContext(c.Request.Context()), "grpc_code", rpc.Code().String())
	}
	kbError(c, code, message)
}
