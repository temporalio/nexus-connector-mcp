package inbound

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.temporal.io/nexus-mcp/internal/wire"
)

func TestWaitSeparatesReadErrorsFromOperationFailures(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		err     error
		failure bool
	}{
		{serviceerror.NewUnavailable("retry read"), false},
		{status.Error(codes.PermissionDenied, "read denied"), false},
		{temporal.NewApplicationError("tool failed", "ToolError"), true},
	} {
		fake := newFakeClient()
		fake.readError = test.err
		out, err := wait(t.Context(), &fakeHandle{parent: fake, operation: "lookup"}, 0)
		if test.failure {
			require.NoError(t, err)
			require.ErrorIs(t, out.failure, test.err)
		} else {
			require.ErrorIs(t, err, test.err)
		}
	}
}

// pollDeadlineHandle ends two reads on an RPC deadline and then returns a
// result. An SDK poll RPC can end this way while the caller still waits.
type pollDeadlineHandle struct {
	client.NexusOperationHandle

	reads int
}

func (h *pollDeadlineHandle) Get(_ context.Context, out any) error {
	h.reads++
	if h.reads < 3 {
		return status.Error(codes.DeadlineExceeded, "poll deadline")
	}
	return json.Unmarshal([]byte(`"done"`), out)
}

func TestWaitReadsAgainAfterRPCDeadline(t *testing.T) {
	t.Parallel()

	out, err := wait(t.Context(), &pollDeadlineHandle{}, 0)
	require.NoError(t, err)
	require.JSONEq(t, `"done"`, string(out.value))
}

func TestBackingRunIsTheRunThatTheOperationStarted(t *testing.T) {
	t.Parallel()

	link := func(event *commonpb.Link_WorkflowEvent) *commonpb.Link {
		event.WorkflowId, event.RunId = "wf", "run"
		return &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{WorkflowEvent: event}}
	}
	eventRef := func(eventType enumspb.EventType) *commonpb.Link {
		return link(&commonpb.Link_WorkflowEvent{Reference: &commonpb.Link_WorkflowEvent_EventRef{EventRef: &commonpb.Link_WorkflowEvent_EventReference{EventType: eventType}}})
	}
	started := eventRef(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED)
	update := eventRef(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED)
	// An operation that attaches to a running Workflow gets this link.
	attached := link(&commonpb.Link_WorkflowEvent{Reference: &commonpb.Link_WorkflowEvent_RequestIdRef{RequestIdRef: &commonpb.Link_WorkflowEvent_RequestIdReference{
		RequestId: "request", EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
	}}})
	run := &wire.WorkflowRun{WorkflowID: "wf", RunID: "run"}
	require.Equal(t, run, backingRun([]*commonpb.Link{started}))
	require.Equal(t, run, backingRun([]*commonpb.Link{update, started}))
	require.Nil(t, backingRun([]*commonpb.Link{update, attached, {}}))
	require.Nil(t, backingRun(nil))
}
