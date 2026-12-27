package observe

import (
	"bytes"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/tsukisic/capgate/internal/protocol/ir"
)

const (
	kbScheme = "kb://"
	// kbSchemeCarry is the maximum prefix of kbScheme that can remain unmatched
	// at the end of buf when kbScheme itself is absent (len("kb://") - 1 = 4).
	kbSchemeCarry = len(kbScheme) - 1
	// maxCitationWindow bounds the buffered answer tail. A legal knowledge path
	// is at most 1024 bytes, so the window holds at most one pending reference;
	// the answer body itself is never retained.
	maxCitationWindow = 1024 + 64
	maxPathBytes      = 1024
	chunkPrefix       = "chunk-"
)

// parse states of one candidate reference.
const (
	parseComplete = iota
	parseIncomplete
)

// CitationExtractor collects kb:// references from delivered answer text.
//
// It consumes only ir.EventTextDelta, so reasoning text and tool arguments never
// contribute. Deltas may split a reference anywhere: the pending tail is
// buffered (bounded by maxCitationWindow) until the reference completes.
type CitationExtractor struct {
	buf   []byte
	out   []Citation
	seen  map[string]struct{}
	final bool
}

// NewCitationExtractor returns an extractor for one upstream candidate. A
// failing candidate's extractor is discarded together with its output.
func NewCitationExtractor() *CitationExtractor {
	return &CitationExtractor{seen: make(map[string]struct{})}
}

// Observe feeds one decoded upstream event.
func (e *CitationExtractor) Observe(ev ir.Event) {
	if e == nil || e.final || ev.Kind != ir.EventTextDelta || ev.Text == "" {
		return
	}
	e.buf = append(e.buf, ev.Text...)
	e.scan(false)
}

// Citations returns the deduplicated references in emission order, resolving a
// reference the last delta left open.
func (e *CitationExtractor) Citations() []Citation {
	if e == nil {
		return nil
	}
	if !e.final {
		e.final = true
		e.scan(true)
	}
	return outOrEmpty(e.out)
}

// outOrEmpty keeps the JSON shape stable for an observation without citations.
func outOrEmpty(citations []Citation) []Citation {
	if len(citations) == 0 {
		return []Citation{}
	}
	return append([]Citation(nil), citations...)
}

var kbSchemeBytes = []byte(kbScheme)

func (e *CitationExtractor) scan(final bool) {
	for {
		index := bytes.Index(e.buf, kbSchemeBytes)
		if index < 0 {
			e.trimNoScheme(final)
			return
		}
		if index > 0 {
			e.shift(index)
		}
		ref, consumed, state := parseCitation(e.buf, final)
		if state == parseIncomplete {
			if len(e.buf) > maxCitationWindow {
				// No legal path or fragment is this long, so the candidate is not a reference.
				e.shift(len(kbScheme))
				continue
			}
			return
		}
		e.record(ref)
		e.shift(consumed)
	}
}

func (e *CitationExtractor) shift(n int) {
	if n <= 0 {
		return
	}
	if n >= len(e.buf) {
		e.buf = e.buf[:0]
		return
	}
	rem := copy(e.buf, e.buf[n:])
	e.buf = e.buf[:rem]
}

// trimNoScheme compacts buf to at most kbSchemeCarry (4) trailing bytes when no
// "kb://" exists in buf, preventing both repeated backing-array growth and
// O(maxCitationWindow) rescans on every streamed token.
func (e *CitationExtractor) trimNoScheme(final bool) {
	if final {
		e.buf = e.buf[:0]
		return
	}
	if len(e.buf) > kbSchemeCarry {
		rem := copy(e.buf, e.buf[len(e.buf)-kbSchemeCarry:])
		e.buf = e.buf[:rem]
	}
}

func (e *CitationExtractor) record(ref Citation) {
	if ref.URI == "" {
		return
	}
	key := ref.URI
	if ref.Chunk != nil {
		key += "#" + strconv.FormatUint(uint64(*ref.Chunk), 10)
	}
	if _, exists := e.seen[key]; exists {
		return
	}
	e.seen[key] = struct{}{}
	e.out = append(e.out, ref)
}

// parseCitation parses one reference at the start of buf, which begins with the
// kb:// scheme. It returns the number of bytes consumed and whether more text is
// needed before the reference can be decided.
func parseCitation(buf []byte, final bool) (ref Citation, consumed int, state int) {
	rest := buf[len(kbScheme):]
	rawPathEnd, pathState := scanPath(rest, final)
	if pathState == parseIncomplete {
		return Citation{}, 0, parseIncomplete
	}
	pathEnd := trimPathEnd(rest[:rawPathEnd])
	if pathEnd == 0 {
		return Citation{}, len(kbScheme) + rawPathEnd, parseComplete
	}
	ref.URI = kbScheme + string(rest[:pathEnd])
	consumed = len(kbScheme) + rawPathEnd
	if rawPathEnd < len(rest) && rest[rawPathEnd] == '#' && pathEnd == rawPathEnd {
		chunk, fragmentEnd, fragmentState := parseChunk(rest[rawPathEnd:], final)
		if fragmentState == parseIncomplete {
			return Citation{}, 0, parseIncomplete
		}
		ref.Chunk = chunk
		consumed = len(kbScheme) + rawPathEnd + 1 + fragmentEnd
	}
	return ref, consumed, parseComplete
}

// scanPath returns the end offset of the path inside rest. A path allows spaces
// and any rune that is not a control character, an illegal path byte or a
// common punctuation character that ends an inline reference.
func scanPath(rest []byte, final bool) (end int, state int) {
	for i := 0; i < len(rest); {
		r, size := utf8.DecodeRune(rest[i:])
		if r == utf8.RuneError && size == 1 {
			// An incomplete trailing rune may continue in the next delta.
			if utf8.RuneStart(rest[i]) && !final && !utf8.FullRune(rest[i:]) {
				return i, parseIncomplete
			}
			return i, parseComplete
		}
		if isPathTerminator(r) || i >= maxPathBytes {
			return i, parseComplete
		}
		if r == ' ' {
			// A path may contain spaces, but a run of spaces followed by another
			// kb:// reference ends this one.
			next := i
			for next < len(rest) && rest[next] == ' ' {
				next++
			}
			if next == len(rest) {
				if final {
					return i, parseComplete
				}
				return i, parseIncomplete
			}
			if bytes.HasPrefix(rest[next:], []byte(kbScheme)) || hasDocumentExtension(rest[:i]) {
				return i, parseComplete
			}
			if !final && len(rest)-next < len(kbScheme) && strings.HasPrefix(kbScheme, string(rest[next:])) {
				return i, parseIncomplete
			}
		}
		i += size
	}
	if final {
		return len(rest), parseComplete
	}
	return len(rest), parseIncomplete
}

// parseChunk parses the fragment starting with '#'. end counts the bytes after
// the '#' that belong to the fragment.
func parseChunk(rest []byte, final bool) (chunk *uint32, end int, state int) {
	available := rest[1:]
	matched := min(len(available), len(chunkPrefix))
	if string(available[:matched]) != chunkPrefix[:matched] {
		return nil, 0, parseComplete
	}
	if len(available) < len(chunkPrefix) {
		if final {
			return nil, 0, parseComplete
		}
		return nil, 0, parseIncomplete
	}
	digits := available[len(chunkPrefix):]
	length := 0
	for length < len(digits) && digits[length] >= '0' && digits[length] <= '9' {
		length++
	}
	if length == 0 {
		if len(digits) == 0 && !final {
			return nil, 0, parseIncomplete
		}
		return nil, 0, parseComplete
	}
	if length == len(digits) && !final {
		return nil, 0, parseIncomplete
	}
	value, err := strconv.ParseUint(string(digits[:length]), 10, 32)
	if err != nil {
		return nil, 0, parseComplete
	}
	return new(uint32(value)), len(chunkPrefix) + length, parseComplete
}

// documentExtensions end a path that is followed by a space and prose, such as
// "see kb://notes/a.md for details". Spaces before the extension, as in
// "kb://runbooks/deploy plan.md", stay part of the path.
var documentExtensions = []string{".md", ".markdown", ".txt", ".pdf", ".html", ".htm"}

func hasDocumentExtension(path []byte) bool {
	lower := strings.ToLower(string(path))
	return slices.ContainsFunc(documentExtensions, func(extension string) bool {
		return strings.HasSuffix(lower, extension)
	})
}

// trimPathEnd drops trailing punctuation and spaces that belong to the prose
// around an inline reference instead of its path. Paths keep interior spaces,
// dots, dashes and percent escapes.
func trimPathEnd(path []byte) int {
	end := len(path)
	for end > 0 {
		r, size := utf8.DecodeLastRune(path[:end])
		if r == utf8.RuneError && size == 1 {
			end -= size
			continue
		}
		if r == ' ' || r == '/' || isTrailingPunctuation(r) {
			end -= size
			continue
		}
		break
	}
	return end
}

// isPathTerminator reports runes that end a kb:// reference inside prose.
func isPathTerminator(r rune) bool {
	if r < 0x20 || r == 0x7f {
		return true
	}
	switch r {
	case '#', '\\', '`', '(', ')', '[', ']', '{', '}', '<', '>', '|', '"', '\'',
		',', ';', ':', '!', '?', '*',
		'。', '，', '、', '；', '：', '！', '？', '…', '·',
		'“', '”', '‘', '’', '「', '」', '『', '』', '《', '》', '〈', '〉', '【', '】':
		return true
	}
	return false
}

func isTrailingPunctuation(r rune) bool {
	switch r {
	case '.', ',', ';', ':', '!', '?', '。', '，', '、', '；', '：', '！', '？', '…', '·':
		return true
	}
	return false
}

// joinCitationText is used by tests and callers that need a canonical reference.
func joinCitationText(citation Citation) string {
	text := citation.URI
	if citation.Chunk != nil {
		text += "#" + chunkPrefix + strconv.FormatUint(uint64(*citation.Chunk), 10)
	}
	return strings.TrimSpace(text)
}
