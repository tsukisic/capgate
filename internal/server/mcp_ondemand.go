package server

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/capgate/internal/mcproxy"
)

const (
	findToolsName = "find_tools"
	callToolName  = "call_tool"

	mcpExposureHeader = "X-MCP-Exposure"
	exposureDeferred  = "deferred"
	exposureFull      = "full"

	findFullLimit           = 5
	findMoreLimit           = 15
	findDescriptionMaxRunes = 1200
	firstSentenceMaxRunes   = 160
)

func parseExposureMode(raw string) (string, bool) {
	mode := strings.ToLower(strings.TrimSpace(raw))
	switch mode {
	case "", exposureDeferred, exposureFull:
		return mode, true
	default:
		return "", false
	}
}

func useDeferredExposure(mode string, threshold, authorizedCount int) bool {
	if authorizedCount == 0 {
		return false
	}
	switch mode {
	case exposureFull:
		return false
	case exposureDeferred:
		return true
	default:
		return threshold > 0 && authorizedCount > threshold
	}
}

func buildMCPInstructions(authorizedCount int, deferred bool) string {
	if authorizedCount == 0 {
		return mcpServerInstructions
	}
	if deferred {
		return mcpServerInstructions +
			" Additional remote MCP tools (<upstream_id>__<tool>) are exposed on demand: " +
			"call find_tools to discover matching tools and their inputSchema, then call call_tool " +
			"(or invoke <upstream_id>__<tool> directly) to run them."
	}
	return mcpServerInstructions +
		" Additional remote MCP tools are aggregated under <upstream_id>__<tool> names."
}

func findToolsSpec(authorized []mcproxy.ToolSpec) *mcp.Tool {
	falseHint := false
	return &mcp.Tool{
		Name:        findToolsName,
		Description: buildFindToolsDescription(authorized),
		InputSchema: json.RawMessage(`{"type":"object","properties":{"query":{"type":"string","description":"Keywords describing what you want done or a tool name; leave empty to list all authorized remote tools."},"upstream":{"type":"string","description":"Optional upstream ID filter."}}}`),
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			DestructiveHint: &falseHint,
			IdempotentHint:  true,
			OpenWorldHint:   &falseHint,
		},
	}
}

func callToolSpec() *mcp.Tool {
	return &mcp.Tool{
		Name:        callToolName,
		Description: "Invoke an authorized remote MCP tool by its qualified name (<upstream_id>__<tool>) returned by find_tools, with arguments matching its inputSchema.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"name":{"type":"string","description":"Qualified remote tool name (<upstream_id>__<tool>)."},"arguments":{"type":"object","description":"Arguments object matching the target tool inputSchema."}},"required":["name"]}`),
	}
}

func buildFindToolsDescription(authorized []mcproxy.ToolSpec) string {
	const how = "Searches your authorized remote MCP tools by name and description, returning top matches with inputSchema. Run a tool with call_tool. An empty query lists all authorized remote tools."
	if len(authorized) == 0 {
		return how
	}

	type group struct {
		upstream string
		tools    []string
	}
	groups := make([]group, 0)
	byUpstream := make(map[string]int)
	for _, spec := range authorized {
		idx, ok := byUpstream[spec.UpstreamID]
		if !ok {
			idx = len(groups)
			byUpstream[spec.UpstreamID] = idx
			groups = append(groups, group{upstream: spec.UpstreamID})
		}
		groups[idx].tools = append(groups[idx].tools, spec.RemoteName)
	}

	headerParts := make([]string, 0, len(groups))
	for _, g := range groups {
		headerParts = append(headerParts, fmt.Sprintf("%s (%d)", g.upstream, len(g.tools)))
	}
	header := "Authorized remote upstreams: " + strings.Join(headerParts, ", ") + "."

	var b strings.Builder
	b.WriteString(header)
	b.WriteByte('\n')
	b.WriteString(how)

	for _, g := range groups {
		line := fmt.Sprintf("\n- %s: %s", g.upstream, strings.Join(g.tools, ", "))
		if utf8.RuneCountInString(b.String())+utf8.RuneCountInString(line) <= findDescriptionMaxRunes {
			b.WriteString(line)
			continue
		}
		// Fit prefix of tools within remaining rune budget.
		prefix := fmt.Sprintf("\n- %s: ", g.upstream)
		rem := findDescriptionMaxRunes - utf8.RuneCountInString(b.String()) - utf8.RuneCountInString(prefix)
		if rem <= 16 {
			break
		}
		var fitted []string
		used := 0
		for i, name := range g.tools {
			sep := 0
			if len(fitted) > 0 {
				sep = 2
			}
			tailReserve := len(fmt.Sprintf(", and %d more", len(g.tools)-i))
			if used+sep+utf8.RuneCountInString(name)+tailReserve > rem {
				break
			}
			fitted = append(fitted, name)
			used += sep + utf8.RuneCountInString(name)
		}
		if len(fitted) == 0 {
			break
		}
		b.WriteString(prefix)
		b.WriteString(strings.Join(fitted, ", "))
		if omitted := len(g.tools) - len(fitted); omitted > 0 {
			fmt.Fprintf(&b, ", and %d more", omitted)
		}
		break
	}

	out := b.String()
	if utf8.RuneCountInString(out) > findDescriptionMaxRunes {
		out = truncateRunes(out, findDescriptionMaxRunes-3) + "..."
	}
	return out
}

func handleFindTools(authorized []mcproxy.ToolSpec, rawArgs json.RawMessage) *mcp.CallToolResult {
	var params struct {
		Query    string `json:"query"`
		Upstream string `json:"upstream"`
	}
	trimmed := bytes.TrimSpace(rawArgs)
	if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
		if err := json.Unmarshal(trimmed, &params); err != nil {
			return toolRejection("invalid find_tools arguments: " + err.Error())
		}
	}

	filtered := filterByUpstream(authorized, params.Upstream)
	if len(filtered) == 0 {
		if up := strings.TrimSpace(params.Upstream); up != "" {
			return toolRejection(fmt.Sprintf("No authorized remote MCP tools found for upstream %q. Call %s without upstream to list all authorized tools.", up, findToolsName))
		}
		return toolRejection("No remote MCP tools are currently available.")
	}

	query := strings.TrimSpace(params.Query)
	if query == "" {
		return textToolResult("Authorized remote MCP tools (call "+findToolsName+" with a tool name or keywords for full inputSchema):\n"+formatToolSummaries(filtered), false)
	}

	matches := matchRemoteTools(filtered, query)
	if len(matches) == 0 {
		return textToolResult(fmt.Sprintf("No remote tools match %q. Authorized remote MCP tools:\n%s", query, formatToolSummaries(filtered)), false)
	}

	fullCount := min(len(matches), findFullLimit)
	type fullSpec struct {
		Name        string `json:"name"`
		Description string `json:"description,omitempty"`
		InputSchema any    `json:"inputSchema"`
	}
	specs := make([]fullSpec, 0, fullCount)
	for _, spec := range matches[:fullCount] {
		specs = append(specs, fullSpec{
			Name:        spec.QualifiedName,
			Description: spec.Tool.Description,
			InputSchema: spec.Tool.InputSchema,
		})
	}
	encoded, _ := json.MarshalIndent(specs, "", "  ")
	out := "Invoke a matching tool with " + callToolName + " using its name and arguments matching inputSchema.\n" + string(encoded)
	if moreEnd := min(len(matches), findFullLimit+findMoreLimit); moreEnd > fullCount {
		out += "\nAlso matching (call " + findToolsName + " with a specific name for its inputSchema):\n" + formatToolSummaries(matches[fullCount:moreEnd])
	}
	return textToolResult(out, false)
}

func filterByUpstream(specs []mcproxy.ToolSpec, upstream string) []mcproxy.ToolSpec {
	upstream = strings.TrimSpace(upstream)
	if upstream == "" {
		return specs
	}
	out := make([]mcproxy.ToolSpec, 0, len(specs))
	for _, s := range specs {
		if strings.EqualFold(s.UpstreamID, upstream) {
			out = append(out, s)
		}
	}
	return out
}

func splitQueryWords(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

func scoreRemoteTool(spec mcproxy.ToolSpec, query string, words []string) int {
	name := strings.ToLower(spec.QualifiedName)
	desc := strings.ToLower(spec.Tool.Description)
	score := 0
	for _, w := range words {
		switch {
		case strings.Contains(name, w):
			score += 3
		case strings.Contains(desc, w):
			score++
		}
	}
	q := strings.ToLower(strings.TrimSpace(query))
	if q != "" && score > 0 && (strings.Contains(name, q) || strings.EqualFold(spec.RemoteName, q)) {
		score += 5
	}
	return score
}

func matchRemoteTools(specs []mcproxy.ToolSpec, query string) []mcproxy.ToolSpec {
	words := splitQueryWords(query)
	type scored struct {
		spec  mcproxy.ToolSpec
		score int
	}
	out := make([]scored, 0, len(specs))
	for _, s := range specs {
		if n := scoreRemoteTool(s, query, words); n > 0 {
			out = append(out, scored{spec: s, score: n})
		}
	}
	slices.SortStableFunc(out, func(a, b scored) int {
		if c := cmp.Compare(b.score, a.score); c != 0 {
			return c
		}
		return cmp.Compare(a.spec.QualifiedName, b.spec.QualifiedName)
	})
	matches := make([]mcproxy.ToolSpec, len(out))
	for i, s := range out {
		matches[i] = s.spec
	}
	return matches
}

func formatToolSummaries(specs []mcproxy.ToolSpec) string {
	var b strings.Builder
	for _, s := range specs {
		b.WriteString("- ")
		b.WriteString(s.QualifiedName)
		if summary := firstSentence(s.Tool.Description); summary != "" {
			b.WriteString(": ")
			b.WriteString(summary)
		}
		b.WriteByte('\n')
	}
	return strings.TrimRight(b.String(), "\n")
}

func firstSentence(desc string) string {
	cleaned := strings.TrimSpace(desc)
	if cleaned == "" {
		return ""
	}
	if idx := strings.IndexAny(cleaned, "\r\n"); idx >= 0 {
		cleaned = strings.TrimSpace(cleaned[:idx])
	}
	cleaned = strings.Join(strings.Fields(cleaned), " ")
	for i, r := range cleaned {
		switch r {
		case '。', '！', '？':
			cleaned = strings.TrimSpace(cleaned[:i+utf8.RuneLen(r)])
			goto capLen
		case '.', '!', '?':
			next := i + 1
			if next == len(cleaned) || cleaned[next] == ' ' {
				cleaned = strings.TrimSpace(cleaned[:next])
				goto capLen
			}
		}
	}
capLen:
	if utf8.RuneCountInString(cleaned) > firstSentenceMaxRunes {
		return truncateRunes(cleaned, firstSentenceMaxRunes-3) + "..."
	}
	return cleaned
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	return s
}

func parseCallToolInput(rawArgs json.RawMessage) (name string, args json.RawMessage, err error) {
	trimmed := bytes.TrimSpace(rawArgs)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", nil, errors.New("call_tool requires {\"name\": \"<upstream_id>__<tool>\", \"arguments\": {...}}")
	}
	var params struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if err := json.Unmarshal(trimmed, &params); err != nil {
		return "", nil, fmt.Errorf("invalid call_tool arguments: %w", err)
	}
	name = strings.TrimSpace(params.Name)
	if name == "" {
		return "", nil, errors.New("call_tool requires a non-empty tool name")
	}
	if isBuiltinKBTool(name) || name == findToolsName || name == callToolName {
		return "", nil, errors.New("call_tool only invokes remote MCP tools (<upstream_id>__<tool>)")
	}
	if _, _, ok := mcproxy.SplitQualifiedName(name); !ok {
		return "", nil, errors.New("invalid remote tool name; expected <upstream_id>__<tool>")
	}

	inner, err := normalizeObjectArguments(params.Arguments, true)
	if err != nil {
		return "", nil, err
	}
	return name, inner, nil
}

func normalizeObjectArguments(raw json.RawMessage, allowJSONString bool) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return json.RawMessage(`{}`), nil
	}
	if allowJSONString && trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, fmt.Errorf("arguments: %w", err)
		}
		s = strings.TrimSpace(s)
		if s == "" {
			return json.RawMessage(`{}`), nil
		}
		trimmed = []byte(s)
	}
	if !isJSONObject(trimmed) {
		return nil, errors.New("arguments must be a JSON object")
	}
	return json.RawMessage(trimmed), nil
}

func isJSONObject(raw []byte) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return false
	}
	var obj map[string]json.RawMessage
	return json.Unmarshal(trimmed, &obj) == nil && obj != nil
}

func textToolResult(text string, isError bool) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: text}},
		IsError: isError,
	}
}
