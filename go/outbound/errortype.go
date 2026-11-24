package outbound

import "fmt"

const (
	// maxErrorDepth limits how far errorType follows an error chain, so a
	// cyclic chain does not loop forever.
	maxErrorDepth = 32
)

// errorType returns the type of the innermost error in the chain of err, for
// logs. SDKs wrap errors with fmt.Errorf, so the type of err itself is often
// only *fmt.wrapError. For an error that wraps several errors, it follows the
// last one.
func errorType(err error) string {
	for range maxErrorDepth {
		var next error
		switch e := err.(type) {
		case interface{ Unwrap() error }:
			next = e.Unwrap()
		case interface{ Unwrap() []error }:
			if errs := e.Unwrap(); len(errs) > 0 {
				next = errs[len(errs)-1]
			}
		}
		if next == nil {
			break
		}
		err = next
	}
	return fmt.Sprintf("%T", err)
}
