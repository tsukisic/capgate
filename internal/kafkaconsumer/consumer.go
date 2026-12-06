// Package kafkaconsumer provides a partition-serial Kafka consumer loop with
// contiguous per-partition manual offset commits, pause/resume retry handling,
// and rebalance cleanup. It depends only on franz-go (kgo) and the standard library.
package kafkaconsumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Config configures a PartitionConsumer.
type Config struct {
	Name          string
	Brokers       []string
	ClientID      string
	Group         string
	Topic         string
	BatchSize     int
	RetryBackoff  time.Duration
	CommitTimeout time.Duration
}

func (c Config) withDefaults() Config {
	if c.Name == "" {
		c.Name = "consumer"
	}
	if c.BatchSize <= 0 {
		c.BatchSize = 200
	}
	if c.RetryBackoff <= 0 {
		c.RetryBackoff = 200 * time.Millisecond
	}
	if c.CommitTimeout <= 0 {
		c.CommitTimeout = 5 * time.Second
	}
	return c
}

// ProcessFunc processes one partition's ordered records and returns the last
// record in the contiguous completed prefix (or nil), any remaining records
// starting from the first failed record, and any transient error.
type ProcessFunc func(ctx context.Context, records []*kgo.Record) (prefix *kgo.Record, pending []*kgo.Record, err error)

// ContiguousCompletedPrefix returns the last record in the contiguous completed
// prefix starting from index 0, and the index of the first incomplete record
// (or len(records) when all records completed).
func ContiguousCompletedPrefix(records []*kgo.Record, completed []bool) (*kgo.Record, int) {
	var prefix *kgo.Record
	next := 0
	for i, rec := range records {
		if i >= len(completed) || !completed[i] {
			break
		}
		prefix = rec
		next = i + 1
	}
	return prefix, next
}

type topicPartition struct {
	topic     string
	partition int32
}

type kafkaClient interface {
	PollRecords(ctx context.Context, maxPollRecords int) kgo.Fetches
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	CommitMarkedOffsets(ctx context.Context) error
	PauseFetchPartitions(topicPartitions map[string][]int32) map[string][]int32
	ResumeFetchPartitions(topicPartitions map[string][]int32)
	Close()
}

// PartitionConsumer drives a partition-serial Kafka consumer with contiguous
// offset commits and per-partition pause/resume on transient failure.
type PartitionConsumer struct {
	client  kafkaClient
	process ProcessFunc
	cfg     Config
	log     *slog.Logger

	mu      sync.Mutex
	pending map[topicPartition][]*kgo.Record
}

// New creates a PartitionConsumer backed by a real kgo.Client.
func New(cfg Config, process ProcessFunc, log *slog.Logger) (*PartitionConsumer, error) {
	cfg = cfg.withDefaults()
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka.brokers: at least one broker is required")
	}
	if process == nil {
		return nil, errors.New("kafkaconsumer: process function is required")
	}

	c := &PartitionConsumer{
		process: process,
		cfg:     cfg,
		log:     log,
		pending: make(map[topicPartition][]*kgo.Record),
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
		kgo.OnPartitionsRevoked(c.onPartitionsRevoked),
		kgo.OnPartitionsLost(c.onPartitionsLost),
	)
	if err != nil {
		return nil, err
	}
	c.client = cl
	return c, nil
}

// Close closes the underlying Kafka client.
func (c *PartitionConsumer) Close() {
	if c.client != nil {
		c.client.Close()
	}
}

func (c *PartitionConsumer) onPartitionsRevoked(ctx context.Context, cl *kgo.Client, revoked map[string][]int32) {
	c.handleRevoked(ctx, cl, revoked)
}

func (c *PartitionConsumer) handleRevoked(ctx context.Context, committer interface{ CommitMarkedOffsets(context.Context) error }, revoked map[string][]int32) {
	c.dropPending(revoked)
	if committer != nil {
		if err := committer.CommitMarkedOffsets(ctx); err != nil {
			c.log.Warn(c.cfg.Name+" commit marked offsets on revoke failed", "error", err)
		}
	}
}

func (c *PartitionConsumer) onPartitionsLost(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	c.dropPending(lost)
}

func (c *PartitionConsumer) dropPending(partitions map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for topic, parts := range partitions {
		for _, p := range parts {
			delete(c.pending, topicPartition{topic: topic, partition: p})
		}
	}
}

func (c *PartitionConsumer) hasPending() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending) > 0
}

// PollOnce retries pending partitions and polls one batch of records from Kafka,
// committing only the contiguous completed prefix for each partition.
func (c *PartitionConsumer) PollOnce(ctx context.Context) (processed int, err error) {
	var errs []error
	if n, retryErr := c.retryPending(ctx); retryErr != nil {
		errs = append(errs, retryErr)
		processed += n
	} else {
		processed += n
	}

	// Bound PollRecords when any partition is paused awaiting retry so a topic
	// where all assigned partitions are paused cannot block retryPending forever.
	pollCtx := ctx
	if c.hasPending() {
		var pollCancel context.CancelFunc
		pollCtx, pollCancel = context.WithTimeout(ctx, c.cfg.RetryBackoff)
		defer pollCancel()
	}

	fetches := c.client.PollRecords(pollCtx, c.cfg.BatchSize)
	if fetches.IsClientClosed() {
		return processed, errors.Join(errs...)
	}
	fetches.EachError(func(topic string, partition int32, fetchErr error) {
		if !errors.Is(fetchErr, context.Canceled) && !errors.Is(fetchErr, context.DeadlineExceeded) {
			errs = append(errs, fmt.Errorf("fetch %s[%d]: %w", topic, partition, fetchErr))
		}
	})

	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		tp := topicPartition{topic: p.Topic, partition: p.Partition}
		// Detach batch execution from poll cancellation so a SIGTERM finishes
		// the already-polled batch and commits its contiguous prefix cleanly.
		batchCtx, batchCancel := context.WithTimeout(context.WithoutCancel(ctx), 3*c.cfg.CommitTimeout)
		prefix, pending, pErr := c.process(batchCtx, p.Records)
		batchCancel()
		if prefix != nil {
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cfg.CommitTimeout)
			if cErr := c.client.CommitRecords(commitCtx, prefix); cErr != nil {
				errs = append(errs, fmt.Errorf("commit %s[%d]@%d: %w", p.Topic, p.Partition, prefix.Offset+1, cErr))
			} else {
				processed++
			}
			cancel()
		}
		if len(pending) > 0 {
			c.mu.Lock()
			c.pending[tp] = pending
			c.mu.Unlock()
			c.client.PauseFetchPartitions(map[string][]int32{p.Topic: {p.Partition}})
		}
		if pErr != nil {
			errs = append(errs, pErr)
		}
	})
	return processed, errors.Join(errs...)
}

func (c *PartitionConsumer) retryPending(ctx context.Context) (int, error) {
	c.mu.Lock()
	if len(c.pending) == 0 {
		c.mu.Unlock()
		return 0, nil
	}
	snapshot := make(map[topicPartition][]*kgo.Record, len(c.pending))
	maps.Copy(snapshot, c.pending)
	c.mu.Unlock()

	var errs []error
	processed := 0
	for tp, recs := range snapshot {
		prefix, remaining, pErr := c.process(ctx, recs)
		if prefix != nil {
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cfg.CommitTimeout)
			if cErr := c.client.CommitRecords(commitCtx, prefix); cErr != nil {
				errs = append(errs, fmt.Errorf("commit retry %s[%d]@%d: %w", tp.topic, tp.partition, prefix.Offset+1, cErr))
			} else {
				processed++
			}
			cancel()
		}
		if len(remaining) == 0 {
			c.mu.Lock()
			delete(c.pending, tp)
			c.mu.Unlock()
			c.client.ResumeFetchPartitions(map[string][]int32{tp.topic: {tp.partition}})
		} else {
			c.mu.Lock()
			c.pending[tp] = remaining
			c.mu.Unlock()
		}
		if pErr != nil {
			errs = append(errs, pErr)
		}
	}
	return processed, errors.Join(errs...)
}

// Run loops PollOnce until ctx is canceled, backing off on transient errors.
func (c *PartitionConsumer) Run(ctx context.Context) {
	for ctx.Err() == nil {
		_, err := c.PollOnce(ctx)
		if err != nil && ctx.Err() == nil {
			c.log.Error(c.cfg.Name+" batch failed; will retry", "error", err)
			timer := time.NewTimer(c.cfg.RetryBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}
}
