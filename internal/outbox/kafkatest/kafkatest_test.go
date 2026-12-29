package kafkatest

import (
	"slices"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
)

func TestFilterUserTopicsExcludesInternal(t *testing.T) {
	t.Parallel()
	details := kadm.TopicDetails{
		"__consumer_offsets": {Topic: "__consumer_offsets", IsInternal: true},
		"__cluster_metadata": {Topic: "__cluster_metadata"},
		"usage.v1":           {Topic: "usage.v1"},
		"entitlement.v1":     {Topic: "entitlement.v1"},
	}
	got := filterUserTopics(details)
	slices.Sort(got)
	want := []string{"entitlement.v1", "usage.v1"}
	if !slices.Equal(got, want) {
		t.Fatalf("filterUserTopics = %v, want %v", got, want)
	}
}
