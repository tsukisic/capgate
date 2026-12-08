package sse_test

import (
	"bufio"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/tsukisic/capgate/internal/protocol/sse"
)

func TestFrames(t *testing.T) {
	reader := sse.NewReader(strings.NewReader(": heartbeat\r\nevent: ignored\r\n\r\nevent: response.delta\r\ndata: first\r\ndata: second\r\n\r\ndata: tail\n\ndata: incomplete\n"))
	first, err := reader.Next()
	if err != nil || first.Event != "response.delta" || string(first.Data) != "first\nsecond" {
		t.Fatalf("first: %+v %v", first, err)
	}
	second, err := reader.Next()
	if err != nil || second.Event != "" || string(second.Data) != "tail" {
		t.Fatalf("second: %+v %v", second, err)
	}
	if _, err = reader.Next(); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
}

func TestFrameLimit(t *testing.T) {
	line := "data: " + strings.Repeat("x", 1024*1024) + "\n"
	exact := strings.Repeat(line, sse.MaxFrameBytes/(1024*1024)) + "\n"
	frame, err := sse.NewReader(strings.NewReader(exact)).Next()
	if err != nil || len(frame.Data) != sse.MaxFrameBytes+sse.MaxFrameBytes/(1024*1024)-1 {
		t.Fatalf("boundary: %d %v", len(frame.Data), err)
	}
	over := strings.Repeat(line, sse.MaxFrameBytes/(1024*1024)+1)
	if _, err = sse.NewReader(strings.NewReader(over)).Next(); !errors.Is(err, sse.ErrFrameTooLarge) {
		t.Fatalf("expected frame limit, got %v", err)
	}
}

func TestLineLimit(t *testing.T) {
	for _, ending := range []string{"\n", "\r\n"} {
		for _, extra := range []int{0, 1} {
			body := "data: " + strings.Repeat("x", sse.MaxLineBytes-len("data: ")+extra) + ending + ending
			frame, err := sse.NewReader(strings.NewReader(body)).Next()
			if extra == 1 {
				if !errors.Is(err, bufio.ErrTooLong) {
					t.Fatalf("expected line limit, got %v", err)
				}
				continue
			}
			if err != nil || len(frame.Data) != sse.MaxLineBytes-len("data: ") {
				t.Fatalf("boundary: %d %v", len(frame.Data), err)
			}
		}
	}
}

func TestUnterminatedTailDiscarded(t *testing.T) {
	lines := sse.NewLineReader(strings.NewReader("data: whole\n\ndata: trunc"), nil)
	var got []string
	for {
		line, err := lines.Next()
		if err != nil {
			break
		}
		got = append(got, string(line))
	}
	if strings.Join(got, "|") != "data: whole\n|\n" {
		t.Fatalf("%q", got)
	}
}
