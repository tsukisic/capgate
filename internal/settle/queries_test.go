package settle

import (
	"context"
	"regexp"
	"testing"

	"github.com/tsukisic/capgate/internal/outbox"
)

func TestBatchSettleCTELocksWalletsInDeterministicOrder(t *testing.T) {
	lockedCTE := regexp.MustCompile(`(?s)locked AS \(\s*SELECT w\.consumer_id\s+FROM capgate\.wallets w\s+JOIN agg ON agg\.consumer_id = w\.consumer_id\s+ORDER BY w\.consumer_id\s+FOR UPDATE OF w\s*\)`)
	if !lockedCTE.MatchString(batchSettleCTESQL) {
		t.Fatalf("batch settle CTE must lock wallets ordered by consumer_id before update:\n%s", batchSettleCTESQL)
	}

	updCTE := regexp.MustCompile(`(?s)upd AS \(\s*UPDATE capgate\.wallets w\s+SET balance = w\.balance \+ agg\.total,\s*version = w\.version \+ 1,\s*updated_at = now\(\)\s+FROM agg\s+JOIN locked ON locked\.consumer_id = agg\.consumer_id\s+WHERE w\.consumer_id = agg\.consumer_id\s+RETURNING w\.consumer_id, w\.balance, w\.version\s*\)`)
	if !updCTE.MatchString(batchSettleCTESQL) {
		t.Fatalf("batch settle update CTE must consume the locked wallets CTE:\n%s", batchSettleCTESQL)
	}
}

func TestApplyBatchCTEEmptyBatchReturnsZeroWithoutDB(t *testing.T) {
	result, err := ApplyBatchCTE(context.Background(), nil, []outbox.UsageEvent{
		{EventID: "e1", RequestID: "r1", ConsumerID: "alice", Cost: 0},
	})
	if err != nil || result != (BatchResult{}) {
		t.Fatalf("ApplyBatchCTE empty batch = (%+v, %v), want zero result and nil error", result, err)
	}
}
