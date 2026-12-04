package outbound

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

type testError struct{}

func (*testError) Error() string { return "test" }

func TestErrorTypeIsTheInnermostError(t *testing.T) {
	t.Parallel()

	require.Equal(t, "*errors.errorString", errorType(errors.New("plain")))
	require.Equal(t, "*outbound.testError", errorType(fmt.Errorf("calling: %w", &testError{})))
	require.Equal(t, "*outbound.testError", errorType(fmt.Errorf("%w: %w", errors.New("rejected"), &testError{})))
}
