package txn

// KeyDB transaction states matching the state machine specification.
const (
	StateReserved        = "RESERVED"
	StateDebitSent       = "DEBIT_SENT"
	StateDebited         = "DEBITED"
	StateDebitDeclined   = "DEBIT_DECLINED"
	StateDebitUncertain  = "DEBIT_UNCERTAIN"
	StateCreditSent      = "CREDIT_SENT"
	StateSuccess         = "SUCCESS"
	StateReverseSent     = "REVERSE_SENT"
	StateReversed        = "REVERSED"
	StateCreditUncertain = "CREDIT_UNCERTAIN"
)

// API response status values.
const (
	APIStatusSuccess  = "SUCCESS"
	APIStatusDeclined = "DECLINED"
	APIStatusFailed   = "FAILED"
	APIStatusPending  = "PENDING"
)

// API response code values.
const (
	CodeOK                   = "OK"
	CodeLimitExceeded        = "LIMIT_EXCEEDED"
	CodeDebitDeclined        = "DEBIT_DECLINED"
	CodeInvalidRequest       = "INVALID_REQUEST"
	CodeCreditFailedReversed = "CREDIT_FAILED_REVERSED"
	CodeFenced               = "FENCED"
	CodeNotOwner             = "NOT_OWNER"
	CodeInternalError        = "INTERNAL_ERROR"
	CodeInProgress           = "IN_PROGRESS"
	CodeDebitUncertain       = "DEBIT_UNCERTAIN"
	CodeCreditUncertain      = "CREDIT_UNCERTAIN"
)

// IsTerminal reports whether a KeyDB transaction state is final.
func IsTerminal(state string) bool {
	switch state {
	case StateSuccess, StateDebitDeclined, StateReversed:
		return true
	default:
		return false
	}
}

// MapStateToAPI converts a persisted KeyDB transaction state into API status and code.
func MapStateToAPI(state string) (status string, code string) {
	switch state {
	case StateSuccess:
		return APIStatusSuccess, CodeOK
	case StateDebitDeclined:
		return APIStatusDeclined, CodeDebitDeclined
	case StateReversed:
		return APIStatusFailed, CodeCreditFailedReversed
	case StateDebitUncertain:
		return APIStatusPending, CodeDebitUncertain
	case StateCreditUncertain:
		return APIStatusPending, CodeCreditUncertain
	default:
		return APIStatusPending, CodeInProgress
	}
}

// AllStates lists every persisted transaction state (used for metric scraping).
var AllStates = []string{
	StateReserved,
	StateDebitSent,
	StateDebited,
	StateDebitDeclined,
	StateDebitUncertain,
	StateCreditSent,
	StateSuccess,
	StateReverseSent,
	StateReversed,
	StateCreditUncertain,
}
