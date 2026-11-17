package responses

import "encoding/json"

// Rewrite preserves validated wire fields and enforces stateless storage.
func Rewrite(data []byte, model string) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	fields["model"], _ = json.Marshal(model)
	fields["store"] = json.RawMessage("false")
	return json.Marshal(fields)
}
