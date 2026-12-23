//go:build e2e

package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"

	"github.com/temporalio/nexus-connector-mcp/e2e_tests/contract"
	"github.com/temporalio/nexus-connector-mcp/e2e_tests/harness"
)

// workflowCallers are the callers that run NexusMCPClient in a Workflow.
var workflowCallers = []string{"python", "typescript"}

// scheduled are the timeouts of one NexusOperationScheduled event. A zero
// value is an unset timeout.
type scheduled struct {
	Operation       string
	ScheduleToClose time.Duration
	ScheduleToStart time.Duration
	StartToClose    time.Duration
}

// TestNexusOperationOptions calls a tool from each Workflow caller with Nexus
// operation options, then reads the timeouts of each operation from the caller
// Workflow history. The callers list the tools again after the call, which
// starts no operation. The callers start the Workflow without an execution
// timeout, so the server does not cap the operation timeouts.
func TestNexusOperationOptions(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		client *harness.OperationTimeouts
		call   *harness.OperationTimeouts
		want   []scheduled
	}{
		{
			name: "default",
			want: []scheduled{
				{Operation: "list_tools", ScheduleToClose: time.Minute},
				{Operation: contract.SyncEcho, ScheduleToClose: time.Minute},
			},
		},
		{
			name:   "call options override client options by key",
			client: &harness.OperationTimeouts{ScheduleToClose: 5 * time.Minute, ScheduleToStart: time.Minute},
			call:   &harness.OperationTimeouts{ScheduleToStart: 2 * time.Minute},
			want: []scheduled{
				{Operation: "list_tools", ScheduleToClose: 5 * time.Minute, ScheduleToStart: time.Minute},
				{Operation: contract.SyncEcho, ScheduleToClose: 5 * time.Minute, ScheduleToStart: 2 * time.Minute},
			},
		},
		{
			name: "start-to-close turns off the default",
			call: &harness.OperationTimeouts{StartToClose: 3 * time.Minute},
			want: []scheduled{
				{Operation: "list_tools", ScheduleToClose: time.Minute},
				{Operation: contract.SyncEcho, StartToClose: 3 * time.Minute},
			},
		},
	}
	for _, caller := range workflowCallers {
		for _, tc := range cases {
			t.Run(caller+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				endpoint, err := env.Handler("go")
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
				defer cancel()

				result, err := env.CallFromWorkflow(ctx, caller, harness.WorkflowCall{
					Endpoint:      endpoint,
					Service:       contract.Service,
					Tool:          contract.SyncEcho,
					Arguments:     contract.Input{Message: "options"},
					ClientOptions: tc.client,
					CallOptions:   tc.call,
				})
				require.NoError(t, err)
				require.False(t, result.IsError, "tool error: %s", result.Text)
				require.Equal(t, tc.want, scheduledOperations(ctx, t, result.WorkflowID))
			})
		}
	}
}

// TestNexusOperationTimeout calls a tool that runs for an hour with a short
// schedule-to-close timeout. The operation times out, and the tool call
// returns a tool error.
func TestNexusOperationTimeout(t *testing.T) {
	t.Parallel()

	for _, caller := range workflowCallers {
		t.Run(caller, func(t *testing.T) {
			t.Parallel()
			endpoint, err := env.Handler("go")
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
			defer cancel()

			result, err := env.CallFromWorkflow(ctx, caller, harness.WorkflowCall{
				Endpoint:    endpoint,
				Service:     contract.Service,
				Tool:        contract.Slow,
				Arguments:   contract.Input{Message: "timeout-" + caller + "-" + uuid.NewString()},
				CallOptions: &harness.OperationTimeouts{ScheduleToClose: 2 * time.Second},
			})
			require.NoError(t, err)
			require.True(t, result.IsError)
			require.True(t, hasEvent(ctx, t, result.WorkflowID, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT))
		})
	}
}

// scheduledOperations returns the timeouts of each Nexus operation that the
// Workflow scheduled, in order.
func scheduledOperations(ctx context.Context, t *testing.T, workflowID string) []scheduled {
	t.Helper()
	var out []scheduled
	iter := env.Client.GetWorkflowHistory(ctx, workflowID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		event, err := iter.Next()
		require.NoError(t, err)
		attrs := event.GetNexusOperationScheduledEventAttributes()
		if attrs == nil {
			continue
		}
		out = append(out, scheduled{
			Operation:       attrs.GetOperation(),
			ScheduleToClose: attrs.GetScheduleToCloseTimeout().AsDuration(),
			ScheduleToStart: attrs.GetScheduleToStartTimeout().AsDuration(),
			StartToClose:    attrs.GetStartToCloseTimeout().AsDuration(),
		})
	}
	return out
}

// hasEvent reports whether the Workflow history has an event of eventType.
func hasEvent(ctx context.Context, t *testing.T, workflowID string, eventType enumspb.EventType) bool {
	t.Helper()
	iter := env.Client.GetWorkflowHistory(ctx, workflowID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		event, err := iter.Next()
		require.NoError(t, err)
		if event.GetEventType() == eventType {
			return true
		}
	}
	return false
}
