package inbound

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.temporal.io/nexus-mcp/internal/wire"
)

const (
	// cancelTimeout limits a cancel request.
	cancelTimeout = 10 * time.Second
)

// errOperationNotFound reports an operation ID that Temporal does not know.
var errOperationNotFound = errors.New("operation not found")

// opStatus is the status of an operation, without Temporal types.
type opStatus int

const (
	// opRunning: the operation runs.
	opRunning opStatus = iota
	// opClosed: the operation completed or failed. read returns its result.
	opClosed
	// opCancelled: the operation was cancelled.
	opCancelled
	// opTimedOut: the operation timed out. It has no result.
	opTimedOut
	// opTerminated: the operation was terminated. It has no result.
	opTerminated
)

// opState describes an operation.
type opState struct {
	status    opStatus
	scheduled time.Time
	// closed is zero while the operation runs.
	closed time.Time
	// run is the Workflow run that the operation started, or nil. Only such
	// an operation can ask the client for input.
	run *wire.WorkflowRun
	// service, endpoint, and operation name the Nexus operation.
	service, endpoint, operation string
}

// nexusClient starts standalone Nexus operations on one Nexus service and
// endpoint. It does not use MCP types.
type nexusClient struct {
	nexus client.NexusClient
}

func newNexusClient(c client.Client, endpoint, service string) (*nexusClient, error) {
	nc, err := c.NewNexusClient(client.NexusClientOptions{Endpoint: endpoint, Service: service})
	if err != nil {
		return nil, err
	}
	return &nexusClient{nexus: nc}, nil
}

// operations reads, describes, and cancels standalone Nexus operations by ID.
// An operation ID finds the operation without its service, so one value
// serves all services. It does not use MCP types.
type operations struct {
	client client.Client
}

// handle returns the handle of the operation with the operation ID id.
func (o operations) handle(id string) client.NexusOperationHandle {
	return o.client.GetNexusOperationHandle(client.GetNexusOperationHandleOptions{OperationID: id})
}

// describe returns the state of the operation with the operation ID id.
func (o operations) describe(ctx context.Context, id string) (opState, error) {
	d, err := o.handle(id).Describe(ctx, client.DescribeNexusOperationOptions{})
	if err != nil {
		return opState{}, notFound(err)
	}
	state := opState{
		scheduled: d.ScheduledTime,
		closed:    d.CloseTime,
		run:       backingRun(d.RawInfo.GetLinks()),
		service:   d.Service,
		endpoint:  d.Endpoint,
		operation: d.Operation,
	}
	switch d.Status {
	case enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING:
		state.status = opRunning
	case enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_FAILED:
		state.status = opClosed
	case enumspb.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED:
		state.status = opCancelled
	case enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TIMED_OUT:
		state.status = opTimedOut
	case enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED:
		state.status = opTerminated
	default:
		return opState{}, fmt.Errorf("unknown operation status %s", d.Status)
	}
	return state, nil
}

// backingRun returns the Workflow run that the operation started, or nil. The
// handler SDK links the operation to the event that started the run. Links to
// other events are for an operation that shares a Workflow run with other
// operations, such as an Update of a running Workflow. That operation cannot
// ask for input, because its caller could then see and answer the requests of
// the other callers.
func backingRun(links []*commonpb.Link) *wire.WorkflowRun {
	for _, link := range links {
		event := link.GetWorkflowEvent()
		if event.GetEventRef().GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
			return &wire.WorkflowRun{WorkflowID: event.GetWorkflowId(), RunID: event.GetRunId()}
		}
	}
	return nil
}

// read reads the result of the operation with the operation ID id. See wait.
func (o operations) read(ctx context.Context, id string, budget time.Duration) (outcome, error) {
	return wait(ctx, o.handle(id), budget)
}

// cancel asks Nexus to cancel the operation with the operation ID id.
func (o operations) cancel(ctx context.Context, id, reason string) error {
	return notFound(cancelOperation(ctx, o.handle(id), reason))
}

// notFound returns errOperationNotFound for a Temporal not-found error, and
// err otherwise.
func notFound(err error) error {
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return errOperationNotFound
	}
	return err
}

// start starts operation with the operation ID id. A timeout of zero means no
// schedule-to-close timeout.
func (n *nexusClient) start(ctx context.Context, id, operation string, input any, timeout time.Duration) (client.NexusOperationHandle, error) {
	return n.nexus.ExecuteOperation(ctx, operation, input, client.StartNexusOperationOptions{
		ID:                     id,
		IDReusePolicy:          enumspb.NEXUS_OPERATION_ID_REUSE_POLICY_REJECT_DUPLICATE,
		Summary:                operation,
		ScheduleToCloseTimeout: timeout,
	})
}

// cancelOperation asks Nexus to cancel the operation of h. It uses its own
// context, because the caller context has usually ended.
func cancelOperation(ctx context.Context, h client.NexusOperationHandle, reason string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cancelTimeout)
	defer cancel()
	return h.Cancel(ctx, client.CancelNexusOperationOptions{Reason: reason})
}

// outcome is the state of one result read.
type outcome struct {
	// running is set when the read budget ended before the operation closed.
	running bool
	// value is the raw operation result.
	value json.RawMessage
	// failure is set when the operation failed.
	failure error
}

// wait reads the result until the operation closes or ctx ends. If budget is
// positive, it also stops after budget and returns outcome.running. It
// returns a failed read as err, and a failed operation as outcome.failure.
func wait(ctx context.Context, h client.NexusOperationHandle, budget time.Duration) (outcome, error) {
	readCtx := ctx
	if budget > 0 {
		var cancel context.CancelFunc
		readCtx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	for {
		var raw json.RawMessage
		err := h.Get(readCtx, &raw)
		switch {
		case err == nil:
			return outcome{value: raw}, nil
		case ctx.Err() != nil:
			return outcome{}, ctx.Err()
		case readCtx.Err() != nil:
			// The budget ended. The operation keeps running.
			return outcome{running: true}, nil
		case isRPCDeadline(err):
			// One poll RPC ended on its own deadline. The caller still waits,
			// so read again.
		case isReadError(err):
			return outcome{}, err
		default:
			return outcome{failure: err}, nil
		}
	}
}

// isRPCDeadline reports whether err is the end of one poll RPC. The SDK can
// report it as a context error, a gRPC status, or a Temporal service error.
func isRPCDeadline(err error) bool {
	var deadlineErr *serviceerror.DeadlineExceeded
	var canceledErr *serviceerror.Canceled
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		errors.As(err, &deadlineErr) || errors.As(err, &canceledErr) {
		return true
	}
	code := status.Code(err)
	return code == codes.DeadlineExceeded || code == codes.Canceled
}

// isReadError reports whether err is a failed read. Service and gRPC errors
// describe the read. Operation failures are Temporal failure errors.
func isReadError(err error) bool {
	var apiError interface{ Status() *status.Status }
	if errors.As(err, &apiError) {
		return true
	}
	_, ok := status.FromError(err)
	return ok
}
