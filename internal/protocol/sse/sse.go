// Package sse reads bounded SSE lines and assembles event frames.
package sse

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
)

const (
	MaxLineBytes = 8 * 1024 * 1024
	// MaxFrameBytes bounds the data a frame accumulates across its data lines,
	// because an upstream that never sends the blank delimiter would otherwise grow the frame without limit.
	MaxFrameBytes = 8 * 1024 * 1024
)

// ErrFrameTooLarge reports a frame whose data lines together exceed MaxFrameBytes.
var ErrFrameTooLarge = errors.New("SSE frame too large")

// Frame contains the last event field and the data fields joined with newlines.
type Frame struct {
	Event string
	Data  []byte
}

// Framer consumes lines including their original delimiters. The zero value is ready to use.
// It can accompany a raw-byte forwarding loop without owning its reader.
type Framer struct {
	event     string
	data      [][]byte
	dataBytes int
}

// AddLine returns the completed frame when raw is the blank line ending a frame with data.
func (f *Framer) AddLine(raw []byte) (Frame, bool, error) {
	line := bytes.TrimSuffix(bytes.TrimSuffix(raw, []byte("\n")), []byte("\r"))
	if len(line) == 0 {
		frame := Frame{Event: f.event, Data: bytes.Join(f.data, []byte("\n"))}
		hasData := len(f.data) > 0
		f.event = ""
		f.data = nil
		f.dataBytes = 0
		return frame, hasData, nil
	}
	field, value, _ := bytes.Cut(line, []byte(":"))
	value = bytes.TrimPrefix(value, []byte(" "))
	switch string(field) {
	case "event":
		f.event = string(value)
	case "data":
		f.dataBytes += len(value)
		if f.dataBytes > MaxFrameBytes {
			return Frame{}, false, ErrFrameTooLarge
		}
		f.data = append(f.data, bytes.Clone(value))
	}
	return Frame{}, false, nil
}

type Reader struct {
	scanner *bufio.Scanner
	framer  Framer
}

func NewReader(r io.Reader) *Reader {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), MaxLineBytes+3)
	scanner.Split(ScanLine)
	return &Reader{scanner: scanner}
}

// Next returns io.EOF when no complete data frame remains.
func (r *Reader) Next() (Frame, error) {
	for r.scanner.Scan() {
		raw := r.scanner.Bytes()
		line := bytes.TrimSuffix(bytes.TrimSuffix(raw, []byte("\n")), []byte("\r"))
		if len(line) > MaxLineBytes {
			return Frame{}, fmt.Errorf("SSE line: %w", bufio.ErrTooLong)
		}
		frame, complete, err := r.framer.AddLine(raw)
		if err != nil {
			return Frame{}, err
		}
		if complete {
			return frame, nil
		}
	}
	if err := r.scanner.Err(); err != nil {
		return Frame{}, err
	}
	return Frame{}, io.EOF
}

// ScanLine retains delimiters so CRLF and LF forwarding preserves upstream bytes.
func ScanLine(data []byte, atEOF bool) (int, []byte, error) {
	if i := bytes.IndexByte(data, '\n'); i >= 0 {
		return i + 1, data[:i+1], nil
	}
	if atEOF && len(data) > 0 {
		return len(data), data, nil
	}
	return 0, nil, nil
}
