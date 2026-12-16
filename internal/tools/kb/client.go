// Package kb connects the gateway to the internal Knowledge service.
package kb

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/tsukisic/capgate/internal/delegation"
	knowledgev1 "github.com/tsukisic/capgate/internal/gen/knowledge/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	DefaultTimeout   = 15 * time.Second
	MaxUploadBytes   = 30 * 1024 * 1024
	MaxMarkdownBytes = 10 * 1024 * 1024
	uploadFrame      = 64 * 1024
)

type Client struct {
	knowledgev1.KnowledgeClient
	conn    *grpc.ClientConn
	token   string
	timeout time.Duration
}

func New(address, token string, timeout time.Duration) (*Client, error) {
	client := &Client{token: token, timeout: timeout}
	conn, err := grpc.NewClient("dns:///"+address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(client.unary),
	)
	if err != nil {
		return nil, err
	}
	client.conn = conn
	client.KnowledgeClient = knowledgev1.NewKnowledgeClient(conn)
	return client, nil
}

func (c *Client) Close() error {
	return c.conn.Close()
}

// Timeout returns the configured per-RPC timeout, defaulting to DefaultTimeout.
func (c *Client) Timeout() time.Duration {
	if c != nil && c.timeout > 0 {
		return c.timeout
	}
	return DefaultTimeout
}

// DeadlineFor returns the effective gRPC deadline that rpcContext will apply to parent.
func (c *Client) DeadlineFor(parent context.Context, now time.Time) time.Time {
	effective := now.Add(c.Timeout())
	if deadline, ok := parent.Deadline(); ok && deadline.Before(effective) {
		return deadline
	}
	return effective
}

func (c *Client) rpcContext(parent context.Context) (context.Context, context.CancelFunc) {
	pairs := []string{"authorization", "Bearer " + c.token}
	if token, ok := delegation.TokenFromContext(parent); ok {
		pairs = append(pairs, delegation.MetadataKey, token)
	}
	ctx := metadata.AppendToOutgoingContext(parent, pairs...)
	return context.WithTimeout(ctx, c.timeout)
}

func (c *Client) unary(parent context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	ctx, cancel := c.rpcContext(parent)
	defer cancel()
	return invoke(ctx, method, req, reply, conn, opts...)
}

func (c *Client) Upload(parent context.Context, metadata *knowledgev1.CreateDocumentMetadata, file io.Reader) (*knowledgev1.CreateDocumentResponse, error) {
	ctx, cancel := c.rpcContext(parent)
	defer cancel()
	stream, err := c.CreateDocument(ctx)
	if err != nil {
		return nil, err
	}
	first := &knowledgev1.CreateDocumentRequest{
		Part: &knowledgev1.CreateDocumentRequest_Metadata{Metadata: metadata},
	}
	if err := stream.Send(first); err != nil {
		return uploadSendError(stream, err)
	}
	for {
		buf := make([]byte, uploadFrame)
		n, err := io.ReadFull(file, buf)
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, err
		}
		if n > 0 {
			frame := &knowledgev1.CreateDocumentRequest{
				Part: &knowledgev1.CreateDocumentRequest_Data{Data: buf[:n]},
			}
			if err := stream.Send(frame); err != nil {
				return uploadSendError(stream, err)
			}
		}
		if err != nil {
			return stream.CloseAndRecv()
		}
	}
}

func uploadSendError(stream knowledgev1.Knowledge_CreateDocumentClient, err error) (*knowledgev1.CreateDocumentResponse, error) {
	if errors.Is(err, io.EOF) {
		// The remote status is delivered on the receive side if the server stops reading.
		return stream.CloseAndRecv()
	}
	return nil, err
}
