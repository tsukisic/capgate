package responses

import "encoding/json"

var customToolParameters = json.RawMessage(`{"type":"object","properties":{"input":{"type":"string"}},"required":["input"],"additionalProperties":false}`)

type customArguments struct {
	Input string `json:"input"`
}

// encodeCustomInput wraps a Responses free-form custom tool input into the
// JSON {"input": ...} representation used by IR and Chat function arguments.
func encodeCustomInput(input string) json.RawMessage {
	raw, _ := json.Marshal(customArguments{Input: input})
	return raw
}

// decodeCustomInput extracts the free-form input string from JSON function
// arguments. ok is false when the payload is not a complete JSON object.
func decodeCustomInput(raw string) (string, bool) {
	var args customArguments
	if err := json.Unmarshal([]byte(raw), &args); err != nil {
		return "", false
	}
	return args.Input, true
}

// adaptCustomTool normalizes a Responses "custom" tool definition into an
// IR-compatible function schema with format guidance appended to description.
func adaptCustomTool(t *tool) {
	t.Parameters = customToolParameters
	t.Description += "\nPass the complete free-form tool input in the input string."
	if len(t.Format) > 0 {
		t.Description += "\nInput format: " + string(t.Format)
	}
}

func toolKind(name string, custom map[string]bool) itemKind {
	if custom[name] {
		return itemCustom
	}
	return itemFunction
}
