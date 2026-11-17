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

// Pending returns the data lines received since the last blank line, for a stream that
// ended before the frame's delimiter. The framer state is unchanged.
func (f *Framer) Pending() (Frame, bool) {
	if len(f.data) == 0 {
		return Frame{}, false
	}
	return Frame{Event: f.event, Data: bytes.Join(f.data, []byte("\n"))}, true
}

// LineReader preserves original delimiters and enforces the shared line bound.
type LineReader struct {
	scanner *bufio.Scanner
	onLine  func()
}

func NewLineReader(r io.Reader, onLine func()) *LineReader {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), MaxLineBytes+3)
	scanner.Split(ScanLine)
	return &LineReader{scanner: scanner, onLine: onLine}
}

func (r *LineReader) Next() ([]byte, error) {
	if !r.scanner.Scan() {
		if err := r.scanner.Err(); err != nil {
			return nil, err
		}
		return nil, io.EOF
	}
	if r.onLine != nil {
		r.onLine()
	}
	raw := r.scanner.Bytes()
	line := bytes.TrimSuffix(bytes.TrimSuffix(raw, []byte("\n")), []byte("\r"))
	if len(line) > MaxLineBytes {
		return nil, fmt.Errorf("SSE line: %w", bufio.ErrTooLong)
	}
	return raw, nil
}

type Reader struct {
	lines  *LineReader
	framer Framer
}

func NewReader(r io.Reader) *Reader { return NewReaderFromLines(NewLineReader(r, nil)) }

func NewReaderFromLines(lines *LineReader) *Reader { return &Reader{lines: lines} }

// Next returns io.EOF when no complete data frame remains.
func (r *Reader) Next() (Frame, error) {
	for {
		raw, err := r.lines.Next()
		if err != nil {
			return Frame{}, err
		}
		frame, complete, err := r.framer.AddLine(raw)
		if err != nil {
			return Frame{}, err
		}
		if complete {
			return frame, nil
		}
	}
}

// ScanLine retains delimiters so CRLF and LF forwarding preserves upstream bytes.
// An unterminated tail at the end of input is discarded, as the SSE format requires: it is
// also what bufio.Scanner hands over after a read error, so forwarding it would send the
// client a truncated line.
func ScanLine(data []byte, atEOF bool) (int, []byte, error) {
	if i := bytes.IndexByte(data, '\n'); i >= 0 {
		return i + 1, data[:i+1], nil
	}
	if atEOF {
		return len(data), nil, nil
	}
	return 0, nil, nil
}
