package redistest

import "testing"

func TestWithDBIndex(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		raw     string
		db      int
		want    string
		wantErr bool
	}{
		{name: "replace db", raw: "redis://127.0.0.1:6379/0", db: 7, want: "redis://127.0.0.1:6379/7"},
		{name: "append db", raw: "redis://127.0.0.1:6379", db: 3, want: "redis://127.0.0.1:6379/3"},
		{name: "preserve auth and query", raw: "redis://:secret@127.0.0.1:6379/2?dial_timeout=2s", db: 11, want: "redis://:secret@127.0.0.1:6379/11?dial_timeout=2s"},
		{name: "negative db rejected", raw: "redis://127.0.0.1:6379/0", db: -1, wantErr: true},
		{name: "missing host rejected", raw: "not-a-url", db: 1, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := withDBIndex(tc.raw, tc.db)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("withDBIndex(%q, %d) = %q, want error", tc.raw, tc.db, got)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("withDBIndex(%q, %d) = (%q, %v), want %q", tc.raw, tc.db, got, err, tc.want)
			}
		})
	}
}
