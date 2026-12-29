// Package sse reads bounded SSE lines and assembles event frames.
package sse

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"
)

const (
	MaxLineBytes   = 8 * 1024 * 1024
	initScannerBuf = 64 * 1024
	// MaxFrameBytes bounds the data a frame accumulates across its data lines,
	// because an upstream that never sends the blank delimiter would otherwise grow the frame without limit.
	MaxFrameBytes = 8 * 1024 * 1024
)

var (
	sseLineLF     = []byte("\n")
	sseLineCR     = []byte("\r")
	sseColon      = []byte(":")
	sseSpace      = []byte(" ")
	sseFieldEvent = []byte("event")
	sseFieldData  = []byte("data")

	scannerBufPool = sync.Pool{
		New: func() any {
			buf := make([]byte, initScannerBuf)
			return &buf
		},
	}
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
	line := bytes.TrimSuffix(bytes.TrimSuffix(raw, sseLineLF), sseLineCR)
	if len(line) == 0 {
		hasData := len(f.data) > 0
		var data []byte
		switch len(f.data) {
		case 0:
		case 1:
			// Fast path (99.9% of SSE frames): f.data[0] is already an owned clone,
			// so avoid bytes.Join's unconditional second allocation and copy.
			data = f.data[0]
		default:
			data = bytes.Join(f.data, sseLineLF)
		}
		frame := Frame{Event: f.event, Data: data}
		f.event = ""
		clear(f.data)
		f.data = f.data[:0]
		f.dataBytes = 0
		return frame, hasData, nil
	}
	field, value, _ := bytes.Cut(line, sseColon)
	value = bytes.TrimPrefix(value, sseSpace)
	switch {
	case bytes.Equal(field, sseFieldEvent):
		f.event = string(value)
	case bytes.Equal(field, sseFieldData):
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
	if len(f.data) == 1 {
		return Frame{Event: f.event, Data: f.data[0]}, true
	}
	return Frame{Event: f.event, Data: bytes.Join(f.data, sseLineLF)}, true
}

// LineReader preserves original delimiters and enforces the shared line bound.
type LineReader struct {
	scanner *bufio.Scanner
	onLine  func()
	bufPtr  *[]byte
}

func NewLineReader(r io.Reader, onLine func()) *LineReader {
	scanner := bufio.NewScanner(r)
	bufPtr := scannerBufPool.Get().(*[]byte)
	scanner.Buffer(*bufPtr, MaxLineBytes+3)
	scanner.Split(ScanLine)
	return &LineReader{scanner: scanner, onLine: onLine, bufPtr: bufPtr}
}

// Release returns the initial 64 KiB scanner buffer to the pool once reading finishes.
// Safe to call multiple times; also called automatically on EOF/error inside Next.
func (r *LineReader) Release() {
	if r == nil || r.bufPtr == nil {
		return
	}
	bufPtr := r.bufPtr
	r.bufPtr = nil
	r.scanner = nil
	if cap(*bufPtr) == initScannerBuf {
		*bufPtr = (*bufPtr)[:initScannerBuf]
		scannerBufPool.Put(bufPtr)
	}
}

func (r *LineReader) Next() ([]byte, error) {
	if r == nil || r.scanner == nil {
		return nil, io.EOF
	}
	if !r.scanner.Scan() {
		err := r.scanner.Err()
		r.Release()
		if err != nil {
			return nil, err
		}
		return nil, io.EOF
	}
	if r.onLine != nil {
		r.onLine()
	}
	raw := r.scanner.Bytes()
	line := bytes.TrimSuffix(bytes.TrimSuffix(raw, sseLineLF), sseLineCR)
	if len(line) > MaxLineBytes {
		r.Release()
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

// Release returns the underlying LineReader scanner buffer to the pool.
func (r *Reader) Release() {
	if r != nil && r.lines != nil {
		r.lines.Release()
	}
}

// Next returns io.EOF when no complete data frame remains.
func (r *Reader) Next() (Frame, error) {
	for {
		raw, err := r.lines.Next()
		if err != nil {
			return Frame{}, err
		}
		frame, complete, err := r.framer.AddLine(raw)
		if err != nil {
			r.Release()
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
