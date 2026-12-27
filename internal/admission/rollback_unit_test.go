package admission_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/testkit"
)

func TestAdmitDelegatedRollbackSettleFailureLogsWarn(t *testing.T) {
	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()

	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	cfg := config.RedisConfig{
		LeaseTTL:     time.Second,
		WriteTimeout: time.Second,
	}
	adm := admission.New(rdb, nil, cfg, metrics.New(), log)

	res, lease, err := adm.Admit(context.Background(), admission.Request{
		RequestID:     "req-delegated-rollback",
		ConsumerID:    "alice",
		SlotKey:       "svc:kb",
		SlotLimit:     2,
		Delegated:     true,
		TPM:           100,
		EstTokens:     10,
		ReserveAmount: 300,
	})
	if !errors.Is(err, admission.ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
	if res.Allowed || lease != nil {
		t.Fatalf("result=%+v lease=%v, want denied", res, lease)
	}

	output := logs.String()
	for _, want := range []string{
		`"level":"WARN"`,
		`"msg":"rollback delegated settle failed"`,
		`"consumer_id":"alice"`,
		`"request_id":"req-delegated-rollback"`,
		`"error":"`,
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("warn log missing %q:\n%s", want, output)
		}
	}
}
