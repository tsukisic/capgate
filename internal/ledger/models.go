package ledger

type requestRow struct {
	Request
	ReservedAmount int64
}

func (requestRow) TableName() string { return "capgate.requests" }

type attemptRow struct {
	Attempt
	RequestID string
}

func (attemptRow) TableName() string { return "capgate.attempts" }
