// Package kafkatest starts a real single-node KRaft Kafka container for integration tests.
package kafkatest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const kafkaImage = "apache/kafka:3.9.1"

var (
	sharedOnce    sync.Once
	sharedBrokers []string
	sharedErr     error
	sharedLeaseMu sync.Mutex
)

// Restartable controls a single-node KRaft Kafka container whose broker process
// can be stopped and restarted cleanly while keeping the same host:port and KRaft log.
type Restartable struct {
	Brokers   []string
	container testcontainers.Container
	terminate func()
}

// StopBroker sends SIGTERM to the Kafka JVM inside the container and waits until
// port 9092 stops accepting connections, simulating a real broker outage while
// preserving on-disk KRaft logs and consumer group offsets.
func (r *Restartable) StopBroker(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	code, _, err := r.container.Exec(ctx, []string{"sh", "-c", "touch /tmp/kafka_paused"})
	if err != nil || code != 0 {
		t.Fatalf("pause kafka broker failed: code=%d err=%v", code, err)
	}
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		c, _, execErr := r.container.Exec(ctx, []string{"sh", "-c", "[ ! -f /tmp/kafka_running ]"})
		if execErr == nil && c == 0 {
			return
		}
		time.Sleep(150 * time.Millisecond)
	}
	t.Fatal("timed out waiting for kafka broker process to stop")
}

// StartBroker restarts the Kafka JVM inside the same container and waits until
// metadata queries succeed again on the original broker address.
func (r *Restartable) StartBroker(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	code, _, err := r.container.Exec(ctx, []string{"sh", "-c", "rm -f /tmp/kafka_paused"})
	if err != nil || code != 0 {
		t.Fatalf("resume kafka broker failed: code=%d err=%v", code, err)
	}
	deadline := time.Now().Add(55 * time.Second)
	for time.Now().Before(deadline) {
		cl, err := kgo.NewClient(kgo.SeedBrokers(r.Brokers...))
		if err == nil {
			metaCtx, metaCancel := context.WithTimeout(ctx, 2*time.Second)
			meta, mErr := kadm.NewClient(cl).Metadata(metaCtx)
			metaCancel()
			cl.Close()
			if mErr == nil && len(meta.Brokers) > 0 {
				return
			}
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatal("timed out waiting for kafka broker to restart and serve metadata")
}

// Terminate stops and removes the underlying container.
func (r *Restartable) Terminate() {
	if r.terminate != nil {
		r.terminate()
	}
}

// Start returns a clean single-node KRaft Kafka broker backed by a shared
// per-package container. Cleanup deletes all user topics and consumer groups
// after each test finishes so tests stay isolated without paying repeated JVM
// cold-start costs.
func Start(t *testing.T) []string {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping Kafka container integration test in -short mode")
	}
	brokers := getSharedKafka(t)
	sharedLeaseMu.Lock()
	t.Cleanup(func() {
		defer sharedLeaseMu.Unlock()
		if err := resetBrokerState(t, brokers); err != nil {
			t.Errorf("reset shared kafka state: %v", err)
		}
	})
	if err := resetBrokerState(t, brokers); err != nil {
		t.Fatalf("prepare clean shared kafka state: %v", err)
	}
	return append([]string(nil), brokers...)
}

func getSharedKafka(t *testing.T) []string {
	t.Helper()
	sharedOnce.Do(func() {
		ctx := context.Background()
		container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
			Image:        kafkaImage,
			ExposedPorts: []string{"9092/tcp"},
			Entrypoint:   []string{"sh"},
			Cmd:          []string{"-c", "while [ ! -s /tmp/testcontainers_start.sh ]; do sleep 0.1; done; exec sh /tmp/testcontainers_start.sh"},
			Env: map[string]string{
				"KAFKA_NODE_ID":                                  "1",
				"KAFKA_PROCESS_ROLES":                            "broker,controller",
				"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9093",
				"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
				"KAFKA_LISTENERS":                                "PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093",
				"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
				"KAFKA_INTER_BROKER_LISTENER_NAME":               "PLAINTEXT",
				"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
				"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
				"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
				"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
				"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
				"CLUSTER_ID":                                     "MkU3OEVBNTcwNTJENDM2Qk",
			},
			LifecycleHooks: []testcontainers.ContainerLifecycleHooks{{
				PostStarts: []testcontainers.ContainerHook{
					func(ctx context.Context, c testcontainers.Container) error {
						host, err := c.Host(ctx)
						if err != nil {
							return err
						}
						port, err := c.MappedPort(ctx, "9092/tcp")
						if err != nil {
							return err
						}
						script := fmt.Sprintf("#!/bin/sh\nexport KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://%s:%s\nexec /etc/kafka/docker/run\n", host, port.Port())
						return c.CopyToContainer(ctx, []byte(script), "/tmp/testcontainers_start.sh", 0o755)
					},
				},
			}},
			WaitingFor: wait.ForLog("Kafka Server started").WithStartupTimeout(60 * time.Second),
			Started:    true,
		})
		if err != nil {
			sharedErr = fmt.Errorf("start shared kafka container: %w", err)
			return
		}
		// Ryuk automatically terminates this shared per-package container when the test binary exits.
		host, err := container.Host(ctx)
		if err != nil {
			sharedErr = fmt.Errorf("read shared kafka host: %w", err)
			return
		}
		port, err := container.MappedPort(ctx, "9092/tcp")
		if err != nil {
			sharedErr = fmt.Errorf("read shared kafka port: %w", err)
			return
		}
		broker := fmt.Sprintf("%s:%s", host, port.Port())
		if strings.TrimSpace(broker) == "" {
			sharedErr = errors.New("empty shared kafka broker address")
			return
		}
		sharedBrokers = []string{broker}
	})
	if sharedErr != nil {
		t.Fatal(sharedErr)
	}
	return sharedBrokers
}

func filterUserTopics(details kadm.TopicDetails) []string {
	var names []string
	for name, detail := range details {
		if detail.IsInternal || strings.HasPrefix(name, "__") {
			continue
		}
		names = append(names, name)
	}
	return names
}

func deleteBrokerGroups(t *testing.T, ctx context.Context, adm *kadm.Client, names []string) error {
	t.Helper()
	pending := names
	deadline := time.Now().Add(2 * time.Second)
	for len(pending) > 0 {
		responses, err := adm.DeleteGroups(ctx, pending...)
		if err != nil {
			return fmt.Errorf("delete kafka consumer groups: %w", err)
		}
		var retry []string
		for _, name := range pending {
			response, ok := responses[name]
			if !ok {
				return fmt.Errorf("delete kafka consumer group %q: missing response", name)
			}
			switch {
			case response.Err == nil, errors.Is(response.Err, kerr.GroupIDNotFound):
			case errors.Is(response.Err, kerr.NonEmptyGroup):
				retry = append(retry, name)
			default:
				return fmt.Errorf("delete kafka consumer group %q: %w", name, response.Err)
			}
		}
		if len(retry) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			// Static-membership groups remain non-empty until their broker
			// session timeout; report instead of failing shared cleanup.
			t.Logf("kafkatest: consumer groups still active after retries: %v", retry)
			return nil
		}
		pending = retry
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return nil
}

func resetBrokerState(t *testing.T, brokers []string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)

	// Delete consumer groups first so no stale offsets survive across tests.
	groups, err := adm.ListGroups(ctx)
	if err != nil {
		return fmt.Errorf("list kafka consumer groups: %w", err)
	}
	if err := deleteBrokerGroups(t, ctx, adm, groups.Groups()); err != nil {
		return err
	}

	details, err := adm.ListTopics(ctx)
	if err != nil {
		return err
	}
	userTopics := filterUserTopics(details)
	if len(userTopics) == 0 {
		return nil
	}
	if _, err := adm.DeleteTopics(ctx, userTopics...); err != nil {
		return err
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		remaining, err := adm.ListTopics(ctx)
		if err == nil && len(filterUserTopics(remaining)) == 0 {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for deleted kafka topics %v to disappear", userTopics)
}

// StartControllable launches a single-node KRaft Kafka container and returns its broker
// addresses along with an explicit stop function for fault-injection tests.
func StartControllable(t *testing.T) ([]string, func()) {
	t.Helper()
	r := StartRestartable(t)
	return r.Brokers, r.Terminate
}

// StartRestartable launches a single-node KRaft Kafka container with broker-level
// StopBroker / StartBroker controls for outage recovery tests.
func StartRestartable(t *testing.T) *Restartable {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping Kafka container integration test in -short mode")
	}
	ctx := context.Background()

	supervisor := strings.Join([]string{
		"while [ ! -f /tmp/testcontainers_start.sh ]; do sleep 0.1; done",
		"while true; do",
		"  if [ -f /tmp/kafka_paused ]; then rm -f /tmp/kafka_running; sleep 0.2; continue; fi",
		"  touch /tmp/kafka_running",
		"  sh /tmp/testcontainers_start.sh &",
		"  pid=$!",
		"  while kill -0 \"$pid\" 2>/dev/null; do",
		"    if [ -f /tmp/kafka_paused ]; then",
		"      kill -TERM \"$pid\" 2>/dev/null || true",
		"      wait \"$pid\" 2>/dev/null || true",
		"      break",
		"    fi",
		"    sleep 0.2",
		"  done",
		"  wait \"$pid\" 2>/dev/null || true",
		"  rm -f /tmp/kafka_running",
		"  sleep 0.2",
		"done",
	}, "\n")

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:        kafkaImage,
		ExposedPorts: []string{"9092/tcp"},
		Entrypoint:   []string{"sh"},
		Cmd:          []string{"-c", supervisor},
		Env: map[string]string{
			"KAFKA_NODE_ID":                                  "1",
			"KAFKA_PROCESS_ROLES":                            "broker,controller",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9093",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
			"KAFKA_LISTENERS":                                "PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
			"KAFKA_INTER_BROKER_LISTENER_NAME":               "PLAINTEXT",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
			"CLUSTER_ID":                                     "MkU3OEVBNTcwNTJENDM2Qk",
		},
		LifecycleHooks: []testcontainers.ContainerLifecycleHooks{{
			PostStarts: []testcontainers.ContainerHook{
				func(ctx context.Context, c testcontainers.Container) error {
					host, err := c.Host(ctx)
					if err != nil {
						return err
					}
					port, err := c.MappedPort(ctx, "9092/tcp")
					if err != nil {
						return err
					}
					script := fmt.Sprintf("#!/bin/sh\nexport KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://%s:%s\nexec /etc/kafka/docker/run\n", host, port.Port())
					return c.CopyToContainer(ctx, []byte(script), "/tmp/testcontainers_start.sh", 0o755)
				},
			},
		}},
		WaitingFor: wait.ForLog("Kafka Server started").WithStartupTimeout(60 * time.Second),
		Started:    true,
	})
	if err != nil {
		t.Fatal(err)
	}

	stopped := false
	terminate := func() {
		if stopped {
			return
		}
		stopped = true
		if err := container.Terminate(ctx); err != nil {
			t.Logf("terminate kafka container: %v", err)
		}
	}
	t.Cleanup(terminate)

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := container.MappedPort(ctx, "9092/tcp")
	if err != nil {
		t.Fatal(err)
	}
	broker := fmt.Sprintf("%s:%s", host, port.Port())
	if strings.TrimSpace(broker) == "" {
		t.Fatal("empty kafka broker address")
	}
	return &Restartable{
		Brokers:   []string{broker},
		container: container,
		terminate: terminate,
	}
}

// NewVolume generates a unique Docker named volume name for Kafka persistence
// tests and registers cleanup to remove it after all containers using it have
// been terminated. Call NewVolume before StartWithVolume so t.Cleanup LIFO
// removes containers before deleting the volume.
func NewVolume(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping Kafka container integration test in -short mode")
	}
	name := fmt.Sprintf("capgate-kafkatest-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		provider, err := testcontainers.NewDockerProvider()
		if err != nil {
			t.Errorf("open docker provider for volume cleanup %s: %v", name, err)
			return
		}
		defer func() { _ = provider.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if _, err := provider.Client().VolumeRemove(ctx, name, client.VolumeRemoveOptions{Force: true}); err != nil &&
			!strings.Contains(strings.ToLower(err.Error()), "no such volume") {
			t.Errorf("remove kafka test volume %s: %v", name, err)
		}
	})
	return name
}

// StartWithVolume launches a single-node KRaft Kafka container backed by the
// given Docker named volume mounted at /var/lib/kafka/data (mirroring
// deploy/docker-compose.yml's KAFKA_LOG_DIRS + kafkadata setup). The returned
// stopAndRemove callback gracefully stops (SIGTERM) and removes the container
// while preserving the named volume so a fresh container can mount it next.
func StartWithVolume(t *testing.T, volumeName string) ([]string, func()) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping Kafka container integration test in -short mode")
	}
	ctx := context.Background()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:        kafkaImage,
		ExposedPorts: []string{"9092/tcp"},
		Entrypoint:   []string{"sh"},
		Cmd:          []string{"-c", "while [ ! -s /tmp/testcontainers_start.sh ]; do sleep 0.1; done; exec sh /tmp/testcontainers_start.sh"},
		Mounts: testcontainers.Mounts(
			testcontainers.VolumeMount(volumeName, "/var/lib/kafka/data"),
		),
		Env: map[string]string{
			"KAFKA_NODE_ID":                                  "1",
			"KAFKA_PROCESS_ROLES":                            "broker,controller",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9093",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
			"KAFKA_LISTENERS":                                "PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
			"KAFKA_INTER_BROKER_LISTENER_NAME":               "PLAINTEXT",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
			"KAFKA_LOG_DIRS":                                 "/var/lib/kafka/data",
			"CLUSTER_ID":                                     "MkU3OEVBNTcwNTJENDM2Qk",
		},
		LifecycleHooks: []testcontainers.ContainerLifecycleHooks{{
			PostStarts: []testcontainers.ContainerHook{
				func(ctx context.Context, c testcontainers.Container) error {
					host, err := c.Host(ctx)
					if err != nil {
						return err
					}
					port, err := c.MappedPort(ctx, "9092/tcp")
					if err != nil {
						return err
					}
					script := fmt.Sprintf("#!/bin/sh\nexport KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://%s:%s\nexec /etc/kafka/docker/run\n", host, port.Port())
					return c.CopyToContainer(ctx, []byte(script), "/tmp/testcontainers_start.sh", 0o755)
				},
			},
		}},
		WaitingFor: wait.ForLog("Kafka Server started").WithStartupTimeout(60 * time.Second),
		Started:    true,
	})
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	removed := false
	teardown := func() error {
		mu.Lock()
		defer mu.Unlock()
		if removed {
			return nil
		}
		stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		grace := 15 * time.Second
		stopErr := container.Stop(stopCtx, &grace)
		termErr := container.Terminate(stopCtx)
		if termErr == nil {
			removed = true
		}
		return errors.Join(stopErr, termErr)
	}
	stopAndRemove := func() {
		t.Helper()
		if err := teardown(); err != nil {
			t.Fatalf("stop and remove kafka container: %v", err)
		}
	}
	t.Cleanup(func() {
		if err := teardown(); err != nil {
			t.Errorf("cleanup kafka container: %v", err)
		}
	})

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := container.MappedPort(ctx, "9092/tcp")
	if err != nil {
		t.Fatal(err)
	}
	broker := fmt.Sprintf("%s:%s", host, port.Port())
	if strings.TrimSpace(broker) == "" {
		t.Fatal("empty kafka broker address")
	}
	return []string{broker}, stopAndRemove
}

// EnsureTopics creates topics with the given partition counts on the test broker.
func EnsureTopics(t *testing.T, brokers []string, topics map[string]int32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := outbox.EnsureTopics(ctx, brokers, topics); err != nil {
		t.Fatal(err)
	}
}
