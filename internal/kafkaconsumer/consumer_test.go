package kafkaconsumer

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type fakeClient struct {
	pollFn   func(ctx context.Context, maxPoll int) kgo.Fetches
	commitFn func(ctx context.Context, rs ...*kgo.Record) error

	paused           []map[string][]int32
	resumed          []map[string][]int32
	markedCommitRuns int
	closed           bool
}

func (f *fakeClient) PollRecords(ctx context.Context, maxPoll int) kgo.Fetches {
	if f.pollFn != nil {
		return f.pollFn(ctx, maxPoll)
	}
	return nil
}

func (f *fakeClient) CommitRecords(ctx context.Context, rs ...*kgo.Record) error {
	if f.commitFn != nil {
		return f.commitFn(ctx, rs...)
	}
	return nil
}

func (f *fakeClient) CommitMarkedOffsets(context.Context) error {
	f.markedCommitRuns++
	return nil
}

func (f *fakeClient) PauseFetchPartitions(tp map[string][]int32) map[string][]int32 {
	f.paused = append(f.paused, tp)
	return tp
}

func (f *fakeClient) ResumeFetchPartitions(tp map[string][]int32) {
	f.resumed = append(f.resumed, tp)
}

func (f *fakeClient) Close() { f.closed = true }

func makeFetch(topic string, partition int32, recs ...*kgo.Record) kgo.Fetches {
	return kgo.Fetches{
		{
			Topics: []kgo.FetchTopic{
				{
					Topic: topic,
					Partitions: []kgo.FetchPartition{
						{Partition: partition, Records: recs},
					},
				},
			},
		},
	}
}

func TestContiguousCompletedPrefix(t *testing.T) {
	r0 := &kgo.Record{Offset: 0}
	r1 := &kgo.Record{Offset: 1}
	r2 := &kgo.Record{Offset: 2}

	p, next := ContiguousCompletedPrefix([]*kgo.Record{r0, r1, r2}, []bool{true, false, true})
	if p != r0 || next != 1 {
		t.Fatalf("got (%v, %d), want (r0, 1)", p, next)
	}
	p, next = ContiguousCompletedPrefix([]*kgo.Record{r0, r1}, []bool{false, true})
	if p != nil || next != 0 {
		t.Fatalf("got (%v, %d), want (nil, 0)", p, next)
	}
	p, next = ContiguousCompletedPrefix([]*kgo.Record{r0, r1}, []bool{true, true})
	if p != r1 || next != 2 {
		t.Fatalf("got (%v, %d), want (r1, 2)", p, next)
	}
}

func TestPartitionConsumerPauseResumeAndBoundedPoll(t *testing.T) {
	r0 := &kgo.Record{Topic: "usage.v1", Partition: 0, Offset: 10}
	r1 := &kgo.Record{Topic: "usage.v1", Partition: 0, Offset: 11}

	var pollDeadlines []bool
	var committedOffsets []int64
	callNum := 0

	fc := &fakeClient{
		pollFn: func(ctx context.Context, _ int) kgo.Fetches {
			_, hasDeadline := ctx.Deadline()
			pollDeadlines = append(pollDeadlines, hasDeadline)
			if len(pollDeadlines) == 1 {
				return makeFetch("usage.v1", 0, r0, r1)
			}
			return nil
		},
		commitFn: func(_ context.Context, rs ...*kgo.Record) error {
			for _, r := range rs {
				committedOffsets = append(committedOffsets, r.Offset)
			}
			return nil
		},
	}

	c := &PartitionConsumer{
		client:  fc,
		cfg:     Config{Name: "test", BatchSize: 10, RetryBackoff: 50 * time.Millisecond, CommitTimeout: 100 * time.Millisecond},
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		pending: make(map[topicPartition][]*kgo.Record),
		process: func(_ context.Context, recs []*kgo.Record) (*kgo.Record, []*kgo.Record, error) {
			callNum++
			if callNum == 1 {
				// Complete r0, leave r1 pending.
				return recs[0], recs[1:], errors.New("transient")
			}
			// Retry succeeds for r1.
			return recs[len(recs)-1], nil, nil
		},
	}

	// First poll: no pending yet -> unbounded pollCtx, processes r0, pauses partition 0 with r1 pending.
	n, err := c.PollOnce(context.Background())
	if n != 1 || err == nil {
		t.Fatalf("first poll: n=%d err=%v, want n=1 err!=nil", n, err)
	}
	if len(fc.paused) != 1 || fc.paused[0]["usage.v1"][0] != 0 {
		t.Fatalf("expected partition 0 paused, got %v", fc.paused)
	}
	if pollDeadlines[0] {
		t.Fatal("first poll should not have RetryBackoff deadline when pending is empty")
	}

	// Inject a second poll where retry fails first so we verify bounded PollRecords when pending remains.
	callNum = 0
	c.process = func(_ context.Context, recs []*kgo.Record) (*kgo.Record, []*kgo.Record, error) {
		callNum++
		if callNum == 1 {
			return nil, recs, errors.New("still failing")
		}
		return recs[len(recs)-1], nil, nil
	}
	_, err = c.PollOnce(context.Background())
	if err == nil {
		t.Fatal("expected error while retry still fails")
	}
	if !pollDeadlines[1] {
		t.Fatal("pollCtx must be bounded by RetryBackoff while any partition is pending")
	}
	if len(fc.resumed) != 0 {
		t.Fatalf("partition must stay paused while pending remains, got %v", fc.resumed)
	}

	// Third poll: retry succeeds, clears pending, resumes partition 0, commits r1.
	n, err = c.PollOnce(context.Background())
	if n != 1 || err != nil {
		t.Fatalf("third poll: n=%d err=%v, want n=1 err=nil", n, err)
	}
	if len(fc.resumed) != 1 || fc.resumed[0]["usage.v1"][0] != 0 {
		t.Fatalf("expected partition 0 resumed, got %v", fc.resumed)
	}
	if len(committedOffsets) != 2 || committedOffsets[0] != 10 || committedOffsets[1] != 11 {
		t.Fatalf("committed offsets=%v, want [10 11]", committedOffsets)
	}
}

func TestPartitionConsumerRevokedAndLost(t *testing.T) {
	fc := &fakeClient{}
	c := &PartitionConsumer{
		client:  fc,
		cfg:     Config{Name: "test"}.withDefaults(),
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		pending: make(map[topicPartition][]*kgo.Record),
	}
	c.pending[topicPartition{topic: "usage.v1", partition: 0}] = []*kgo.Record{{Offset: 1}}
	c.pending[topicPartition{topic: "usage.v1", partition: 1}] = []*kgo.Record{{Offset: 2}}

	// Revoked drops pending for revoked partitions and commits marked offsets.
	c.handleRevoked(context.Background(), fc, map[string][]int32{"usage.v1": {0}})
	if fc.markedCommitRuns != 1 {
		t.Fatalf("revoked must commit marked offsets once, got %d", fc.markedCommitRuns)
	}
	if _, exists := c.pending[topicPartition{topic: "usage.v1", partition: 0}]; exists {
		t.Fatal("revoked partition 0 should be dropped from pending")
	}
	if _, exists := c.pending[topicPartition{topic: "usage.v1", partition: 1}]; !exists {
		t.Fatal("non-revoked partition 1 should remain pending")
	}

	// Lost only drops pending without committing marked offsets.
	c.onPartitionsLost(context.Background(), nil, map[string][]int32{"usage.v1": {1}})
	if fc.markedCommitRuns != 1 {
		t.Fatalf("lost must not commit marked offsets, got %d", fc.markedCommitRuns)
	}
	if c.hasPending() {
		t.Fatal("lost partition 1 should be dropped from pending")
	}
}

func TestPartitionConsumerContextSemantics(t *testing.T) {
	commitTimeout := 200 * time.Millisecond
	r0 := &kgo.Record{Topic: "usage.v1", Partition: 0, Offset: 5}
	r1 := &kgo.Record{Topic: "usage.v1", Partition: 0, Offset: 6}

	// Cancel caller ctx right before PollOnce returns a fetched batch:
	// 1. Fresh batch processing MUST be detached from caller cancel and have ~3*CommitTimeout deadline.
	// 2. Offset commit MUST be detached from caller cancel and have ~1*CommitTimeout deadline.
	callerCtx, callerCancel := context.WithCancel(context.Background())

	var batchCtxErr error
	var batchRem time.Duration
	var commitCtxErr error
	var commitRem time.Duration

	fc := &fakeClient{
		pollFn: func(_ context.Context, _ int) kgo.Fetches {
			callerCancel() // simulate SIGTERM arriving as PollRecords returns
			return makeFetch("usage.v1", 0, r0, r1)
		},
		commitFn: func(ctx context.Context, _ ...*kgo.Record) error {
			commitCtxErr = ctx.Err()
			if dl, ok := ctx.Deadline(); ok {
				commitRem = time.Until(dl)
			}
			return nil
		},
	}

	c := &PartitionConsumer{
		client:  fc,
		cfg:     Config{Name: "test", BatchSize: 10, RetryBackoff: 50 * time.Millisecond, CommitTimeout: commitTimeout},
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		pending: make(map[topicPartition][]*kgo.Record),
		process: func(ctx context.Context, recs []*kgo.Record) (*kgo.Record, []*kgo.Record, error) {
			batchCtxErr = ctx.Err()
			if dl, ok := ctx.Deadline(); ok {
				batchRem = time.Until(dl)
			}
			// Leave r1 pending for the retry check below.
			return recs[0], recs[1:], nil
		},
	}

	if _, err := c.PollOnce(callerCtx); err != nil {
		t.Fatalf("fresh batch PollOnce failed: %v", err)
	}
	if batchCtxErr != nil {
		t.Fatalf("fresh batch ctx must detach from caller cancel, got %v", batchCtxErr)
	}
	if batchRem < 2*commitTimeout || batchRem > 4*commitTimeout {
		t.Fatalf("fresh batch deadline remaining=%v, want ~3*%v", batchRem, commitTimeout)
	}
	if commitCtxErr != nil {
		t.Fatalf("commit ctx must detach from caller cancel, got %v", commitCtxErr)
	}
	if commitRem <= 0 || commitRem > 2*commitTimeout {
		t.Fatalf("commit deadline remaining=%v, want ~1*%v", commitRem, commitTimeout)
	}

	// 3. Pending retry processing MUST inherit caller ctx (already canceled here).
	var retryCtxErr error
	c.process = func(ctx context.Context, recs []*kgo.Record) (*kgo.Record, []*kgo.Record, error) {
		retryCtxErr = ctx.Err()
		return nil, recs, ctx.Err()
	}
	_, _ = c.retryPending(callerCtx)
	if !errors.Is(retryCtxErr, context.Canceled) {
		t.Fatalf("retryPending must inherit caller ctx cancellation, got %v", retryCtxErr)
	}
}
