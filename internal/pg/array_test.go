package pg_test

import (
	"testing"

	"github.com/tsukisic/gateway/internal/pg"
)

func TestArrayEncoding(t *testing.T) {
	gotText, err := pg.NewTextArray([]string{"plain", `a"b\c`, "x,y", "NULL", ""}).Value()
	if err != nil {
		t.Fatal(err)
	}
	wantText := `{"plain","a\"b\\c","x,y","NULL",""}`
	if gotText != wantText {
		t.Fatalf("TextArray: got %q, want %q", gotText, wantText)
	}

	gotEmptyText, err := pg.NewTextArray(nil).Value()
	if err != nil || gotEmptyText != "{}" {
		t.Fatalf("empty TextArray: got %q, err=%v", gotEmptyText, err)
	}

	gotInt, err := pg.NewInt64Array([]int64{1, -42, 9007199254740991}).Value()
	if err != nil {
		t.Fatal(err)
	}
	if gotInt != "{1,-42,9007199254740991}" {
		t.Fatalf("Int64Array: got %q", gotInt)
	}

	gotEmptyInt, err := pg.NewInt64Array(nil).Value()
	if err != nil || gotEmptyInt != "{}" {
		t.Fatalf("empty Int64Array: got %q, err=%v", gotEmptyInt, err)
	}
}
