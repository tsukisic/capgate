// Package sse reads bounded SSE lines and assembles event frames.
package sse

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
)

const MaxLineBytes = 8 * 1024 * 1024

// Frame contains the last event field and the data fields joined with newlines.
type Frame struct {
	Event string
	Data  []byte
}

// Framer consumes lines including their original delimiters. The zero value is ready to use.
// It can accompany a raw-byte forwarding loop without owning its reader.
type Framer struct {
	event string
	data  [][]byte
}

func (f *Framer) AddLine(raw []byte) (Frame, bool) {
	line := bytes.TrimSuffix(bytes.TrimSuffix(raw, []byte("\n")), []byte("\r"))
	if len(line) == 0 {
		frame := Frame{Event: f.event, Data: bytes.Join(f.data, []byte("\n"))}
		hasData := len(f.data) > 0
		f.event = ""
		f.data = nil
		return frame, hasData
	}
	field, value, _ := bytes.Cut(line, []byte(":"))
	value = bytes.TrimPrefix(value, []byte(" "))
	switch string(field) {
	case "event":
		f.event = string(value)
	case "data":
		f.data = append(f.data, bytes.Clone(value))
	}
	return Frame{}, false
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
		if frame, ok := r.framer.AddLine(raw); ok {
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
