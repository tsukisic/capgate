package ledger

type requestRow struct {
	Request
	RejectReason    *string
	ReservedAmount  int64
	Cost            *int64
	CachedTokens    *int64
	ReasoningTokens *int64
}

func (requestRow) TableName() string { return "gw.requests" }

type attemptRow struct {
	Attempt
	RequestID string
}

func (attemptRow) TableName() string { return "gw.attempts" }
