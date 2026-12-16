package entitlement

import (
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestNewSubscriberStaticMembershipAndLookbackOffset(t *testing.T) {
	if DefaultLookbackDuration != 15*time.Minute {
		t.Fatalf("DefaultLookbackDuration = %v, want 15m", DefaultLookbackDuration)
	}

	sub, err := NewSubscriber(nil, nil, nil, nil, SubscriberConfig{
		Brokers:    []string{"127.0.0.1:9092"},
		InstanceID: "gw-a",
	}, nil)
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}
	defer sub.Close()

	const wantGroup = "capgate-gw-a"
	if got := sub.Group(); got != wantGroup {
		t.Fatalf("Group() = %q, want %q", got, wantGroup)
	}
	if got := sub.client.OptValue(kgo.ConsumerGroup); got != wantGroup {
		t.Fatalf("ConsumerGroup opt = %v, want %q", got, wantGroup)
	}

	instVals := sub.client.OptValues(kgo.InstanceID)
	if len(instVals) != 2 || instVals[0] != wantGroup || instVals[1] != true {
		t.Fatalf("InstanceID opt = %#v, want [%q, true]", instVals, wantGroup)
	}

	wantOffset := kgo.LookbackOffset(DefaultLookbackDuration)
	if got := sub.client.OptValue(kgo.ConsumeStartOffset); got != wantOffset {
		t.Fatalf("ConsumeStartOffset = %#v, want %#v", got, wantOffset)
	}
	if got := sub.client.OptValue(kgo.ConsumeResetOffset); got != wantOffset {
		t.Fatalf("ConsumeResetOffset = %#v, want %#v", got, wantOffset)
	}
}

func TestSubscriberMarkReadyIdempotent(t *testing.T) {
	sub, err := NewSubscriber(nil, nil, nil, nil, SubscriberConfig{
		Brokers:    []string{"127.0.0.1:9092"},
		InstanceID: "gw-ready",
	}, nil)
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}
	defer sub.Close()

	select {
	case <-sub.Ready():
		t.Fatal("Ready() closed before partition assignment")
	default:
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(sub.markReady)
	}
	wg.Wait()

	select {
	case <-sub.Ready():
	default:
		t.Fatal("Ready() should be closed after markReady")
	}
}
