package stamp

import (
	"fmt"
	"net/http"
	"time"
)

// Errors that callers can match with errors.Is. [ErrInProgress],
// [ErrMismatch] and [ErrNoResult] also have an HTTPStatus() int method with
// the status that [Stamper.Middleware] answers. No error of this package
// contains a key, a scope or a stored result.
var (
	// ErrInvalid reports an unusable argument: an empty scope or key, a
	// missing fingerprint, or an invalid configuration.
	ErrInvalid error = &sentinel{msg: "stamp: invalid argument"}

	// ErrInProgress reports that another call holds the key and has not
	// finished. The function did not run. The error is an
	// [*InProgressError], which says when to try again.
	ErrInProgress error = &sentinel{"stamp: a call with this key is in progress", http.StatusConflict}

	// ErrMismatch reports that the key was used before with different
	// parameters. The function did not run, and trying again will not help.
	ErrMismatch error = &sentinel{"stamp: key was used with different parameters", http.StatusUnprocessableEntity}

	// ErrNoResult reports that the call completed before, but that its result
	// cannot be replayed: it was larger than Config.MaxResult, or does not
	// decode as the type asked for. The function did not run again.
	ErrNoResult error = &sentinel{"stamp: the call completed, but its result cannot be replayed", http.StatusGone}

	// ErrLost reports that a claim's lease expired and that another call took
	// the key over, or that the record is gone.
	ErrLost error = &sentinel{msg: "stamp: claim was lost"}

	// ErrUnrecorded reports that the function succeeded but that its result
	// was not recorded, so a later call with the key may run it again. The
	// value returned with the error is the function's. The error also matches
	// its cause, such as [ErrLost].
	ErrUnrecorded error = &sentinel{msg: "stamp: the call succeeded but was not recorded"}

	// ErrUncertain is for the functions passed to [Stamper.Do]. Wrap it in
	// the returned error when it is unknown whether the work happened, as
	// after a timeout: the key then stays claimed until its lease expires, as
	// after a crash, and [Recovered] reports true to the next call.
	ErrUncertain error = &sentinel{msg: "stamp: outcome is uncertain"}

	// ErrFull reports that a [Memory] store holds as many live keys as it
	// may. The function did not run.
	ErrFull error = &sentinel{msg: "stamp: memory store is full"}
)

type sentinel struct {
	msg    string
	status int
}

func (e *sentinel) Error() string   { return e.msg }
func (e *sentinel) HTTPStatus() int { return e.status }

// InProgressError is the error of a call whose key another call holds. It
// matches [ErrInProgress].
type InProgressError struct {
	// RetryAfter is a hint for how long to wait before trying again. The
	// other call may finish sooner or later.
	RetryAfter time.Duration
}

// Error implements error.
func (e *InProgressError) Error() string { return ErrInProgress.Error() }

// Unwrap returns [ErrInProgress].
func (e *InProgressError) Unwrap() error { return ErrInProgress }

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalid}, args...)...)
}
