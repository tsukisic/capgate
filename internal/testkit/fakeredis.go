// Package testkit provides in-process fakes for deterministic unit tests that
// must run without Docker containers.
package testkit

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// FakeRedisWrite records a successful write performed by a supported Lua script.
type FakeRedisWrite struct {
	Script string
	Key    string
	Value  string
	TTL    time.Duration
	Epoch  int64
}

type fakeRedisEntry struct {
	value     string
	expiresAt time.Time
}

// FakeRedis is an in-memory subset of Redis exposed through a go-redis Hook.
type FakeRedis struct {
	mu       sync.Mutex
	data     map[string]fakeRedisEntry
	writes   []FakeRedisWrite
	failAll  error
	now      func() time.Time
	commands int
}

// NewFakeRedis returns an empty in-process Redis fake.
func NewFakeRedis() *FakeRedis {
	return &FakeRedis{
		data: make(map[string]fakeRedisEntry),
		now:  time.Now,
	}
}

// Client returns a go-redis client backed only by this fake.
func (f *FakeRedis) Client() *redis.Client {
	c := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	c.AddHook(f)
	return c
}

// FailAll makes every subsequent command and pipeline return err.
func (f *FakeRedis) FailAll(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failAll = err
}

// Writes returns a copy of the script writes recorded so far.
func (f *FakeRedis) Writes() []FakeRedisWrite {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]FakeRedisWrite, len(f.writes))
	copy(out, f.writes)
	return out
}

// ValueError returns the live stored value for key.
func (f *FakeRedis) Value(key string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry, ok := f.lookupLocked(key)
	if !ok {
		return "", false
	}
	return entry.value, true
}

// CommandCount reports the number of processed commands (for retry assertions).
func (f *FakeRedis) CommandCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.commands
}

// DialHook implements redis.Hook without opening network connections.
func (f *FakeRedis) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

// ProcessHook implements redis.Hook for single commands.
func (f *FakeRedis) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.processLocked(cmd)
		return nil
	}
}

// ProcessPipelineHook implements redis.Hook for pipelined commands.
func (f *FakeRedis) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, cmds []redis.Cmder) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		for _, cmd := range cmds {
			f.processLocked(cmd)
		}
		return nil
	}
}

func (f *FakeRedis) processLocked(cmd redis.Cmder) {
	f.commands++
	if f.failAll != nil {
		cmd.SetErr(f.failAll)
		return
	}
	args := cmd.Args()
	switch cmd.Name() {
	case "get":
		entry, ok := f.lookupLocked(argString(args, 1))
		if !ok {
			cmd.SetErr(redis.Nil)
			return
		}
		cmd.(*redis.StringCmd).SetVal(entry.value)
	case "set":
		key := argString(args, 1)
		value := argString(args, 2)
		ttl := parseSetTTL(args[3:])
		f.storeLocked(key, value, ttl)
		cmd.(*redis.StatusCmd).SetVal("OK")
	case "pttl":
		entry, ok := f.lookupLocked(argString(args, 1))
		if !ok {
			cmd.(*redis.DurationCmd).SetVal(-2 * time.Millisecond)
			return
		}
		cmd.(*redis.DurationCmd).SetVal(entry.expiresAt.Sub(f.now()))
	case "pexpire":
		key := argString(args, 1)
		ms, _ := toInt64(args[2])
		entry, ok := f.lookupLocked(key)
		if !ok {
			cmd.(*redis.IntCmd).SetVal(0)
			return
		}
		entry.expiresAt = f.now().Add(time.Duration(ms) * time.Millisecond)
		f.data[key] = entry
		cmd.(*redis.IntCmd).SetVal(1)
	case "exists":
		_, ok := f.lookupLocked(argString(args, 1))
		if ok {
			cmd.(*redis.IntCmd).SetVal(1)
		} else {
			cmd.(*redis.IntCmd).SetVal(0)
		}
	case "del":
		deleted := int64(0)
		for _, arg := range args[1:] {
			key := fmt.Sprint(arg)
			if _, ok := f.data[key]; ok {
				delete(f.data, key)
				deleted++
			}
		}
		cmd.(*redis.IntCmd).SetVal(deleted)
	case "zrem":
		cmd.(*redis.IntCmd).SetVal(0)
	case "evalsha", "eval":
		f.evalLocked(cmd)
	default:
		cmd.SetErr(fmt.Errorf("fakeredis: unsupported command %q", cmd.Name()))
	}
}

func (f *FakeRedis) evalLocked(cmd redis.Cmder) {
	args := cmd.Args()
	numKeys, ok := toInt64(args[2])
	if !ok || numKeys < 1 || len(args) < int(3+numKeys+3) {
		cmd.SetErr(fmt.Errorf("fakeredis: malformed eval arguments"))
		return
	}
	keys := args[3 : 3+numKeys]
	scriptArgs := args[3+numKeys:]
	if argString(keys, 0) == "key:neg:lru" {
		targetKey := argString(keys, 1)
		ttlMs, _ := toInt64(scriptArgs[1])
		ttl := time.Duration(ttlMs) * time.Millisecond
		f.storeLocked(targetKey, "none", ttl)
		f.writes = append(f.writes, FakeRedisWrite{
			Script: "neg_key_set",
			Key:    targetKey,
			Value:  "none",
			TTL:    ttl,
		})
		cmd.(*redis.Cmd).SetVal(int64(1))
		return
	}

	targetKey := argString(keys, 0)
	payload := argString(scriptArgs, 0)
	ttlMs, _ := toInt64(scriptArgs[1])
	epoch, _ := toInt64(scriptArgs[2])
	for i := 1; i < len(keys); i++ {
		entry, ok := f.lookupLocked(fmt.Sprint(keys[i]))
		if !ok {
			continue
		}
		wm, err := strconv.ParseInt(entry.value, 10, 64)
		if err == nil && wm > epoch {
			cmd.(*redis.Cmd).SetVal(int64(0))
			return
		}
	}
	ttl := time.Duration(ttlMs) * time.Millisecond
	f.storeLocked(targetKey, payload, ttl)
	f.writes = append(f.writes, FakeRedisWrite{
		Script: "cache_set_if_fresh",
		Key:    targetKey,
		Value:  payload,
		TTL:    ttl,
		Epoch:  epoch,
	})
	cmd.(*redis.Cmd).SetVal(int64(1))
}

func (f *FakeRedis) storeLocked(key, value string, ttl time.Duration) {
	f.data[key] = fakeRedisEntry{value: value, expiresAt: f.now().Add(ttl)}
}

func (f *FakeRedis) lookupLocked(key string) (fakeRedisEntry, bool) {
	entry, ok := f.data[key]
	if !ok {
		return fakeRedisEntry{}, false
	}
	if !f.now().Before(entry.expiresAt) {
		delete(f.data, key)
		return fakeRedisEntry{}, false
	}
	return entry, true
}

func parseSetTTL(args []any) time.Duration {
	for i := 0; i+1 < len(args); i++ {
		switch fmt.Sprint(args[i]) {
		case "px":
			ms, _ := toInt64(args[i+1])
			return time.Duration(ms) * time.Millisecond
		case "ex":
			sec, _ := toInt64(args[i+1])
			return time.Duration(sec) * time.Second
		}
	}
	return 0
}

func argString(args []any, i int) string {
	if i < 0 || i >= len(args) {
		return ""
	}
	switch v := args[i].(type) {
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return fmt.Sprint(v)
	}
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case string:
		parsed, err := strconv.ParseInt(n, 10, 64)
		return parsed, err == nil
	default:
		return 0, false
	}
}
