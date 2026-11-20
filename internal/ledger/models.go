package ledger

type requestRow struct {
	Request
	ProjectID string
	CallerID  string
	Kind      string
}

func (requestRow) TableName() string { return "gw.requests" }

type attemptRow struct {
	Attempt
	RequestID string
}

func (attemptRow) TableName() string { return "gw.attempts" }
