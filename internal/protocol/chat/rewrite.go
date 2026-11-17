package chat

import "encoding/json"

// Rewrite preserves validated wire fields and creates a fresh body per candidate.
func Rewrite(data []byte, model string) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	fields["model"], _ = json.Marshal(model)
	var stream bool
	_ = json.Unmarshal(fields["stream"], &stream)
	if stream {
		options := map[string]json.RawMessage{}
		if raw := fields["stream_options"]; len(raw) > 0 && string(raw) != "null" {
			_ = json.Unmarshal(raw, &options)
		}
		options["include_usage"] = json.RawMessage("true")
		fields["stream_options"], _ = json.Marshal(options)
	}
	return json.Marshal(fields)
}
