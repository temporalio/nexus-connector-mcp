// Package contract defines the e2e contract service. The Go, Python, and
// TypeScript handlers implement it with the same service name, operation
// names, and input and output types. Each operation is backed by a different
// kind of Nexus operation.
//
// TODO(long-nt-tran): add a test for signal-with-start when we support a
// Nexus-fronted signal-with-start operation.
//
// TODO(long-nt-tran): add a test for update-with-start when we support a
// Nexus-fronted update-with-start operation.
package contract

import "fmt"

const (
	// Service is the Nexus service name of the contract service.
	Service = "contract"

	// LargeService is the Nexus service name of the large service. Each handler
	// serves LargeTools as sync operations. Each tool has a description of
	// LargeDescriptionBytes, so the list is larger than one Temporal payload.
	LargeService = "large"
	// LargeDescriptionBytes is the length of each tool description of
	// LargeService.
	LargeDescriptionBytes = 1000

	// Operations that echo their input. Each one uses a different kind of
	// Nexus operation.
	SyncEcho      = "sync_echo"
	WorkflowRun   = "workflow_run"
	StartWorkflow = "start_workflow"
	StartActivity = "start_activity"
	StartUpdate   = "start_update"
	// TemporalSync is a Temporal operation that returns its result at once.
	TemporalSync = "temporal_sync"
	// RenamedEcho runs a Workflow. Its operation name differs from the name
	// of the handler method or key, and the tool name is the operation name.
	RenamedEcho = "renamed_echo"

	// CustomAsync is a custom operation handler that starts async and does not
	// complete. Tests use it to check that the connector returns a task.
	CustomAsync = "custom_async"

	// Fail fails the operation.
	Fail = "fail"
	// Slow starts a Workflow that runs for an hour, with the ID
	// SlowWorkflowID. Tests use it for tasks and cancellation.
	Slow = "slow"

	// Names of the Temporal primitives that back the operations. The output
	// kind reports which one ran.
	KindSync     = "sync"
	KindWorkflow = "workflow"
	KindActivity = "activity"
	KindUpdate   = "update"

	// Names that every language registers.
	EchoWorkflowName   = "EchoWorkflow"
	KeeperWorkflowName = "KeeperWorkflow"
	SlowWorkflowName   = "SlowWorkflow"
	EchoActivityName   = "echo_activity"
	EchoUpdateName     = "echo"
)

// Input is the input of every operation.
type Input struct {
	Message string `json:"message" jsonschema:"the message to echo"`
}

// Output is the output of every echo operation.
type Output struct {
	Message string `json:"message"`
	// Kind is the Temporal primitive that produced the output.
	Kind string `json:"kind"`
}

// EchoOperations are the operations that echo their input, in matrix order.
var EchoOperations = []string{SyncEcho, WorkflowRun, StartWorkflow, StartActivity, StartUpdate, TemporalSync, RenamedEcho}

// Tools are the tool names that list_tools returns, in sorted order.
var Tools = []string{CustomAsync, Fail, RenamedEcho, Slow, StartActivity, StartUpdate, StartWorkflow, SyncEcho, TemporalSync, WorkflowRun}

// LargeTools are the tools of LargeService, in sorted order.
var LargeTools = largeTools()

func largeTools() []string {
	names := make([]string, 3000)
	for i := range names {
		names[i] = fmt.Sprintf("tool_%04d", i)
	}
	return names
}

// kinds maps an echo operation to the primitive that backs it.
var kinds = map[string]string{
	SyncEcho:      KindSync,
	WorkflowRun:   KindWorkflow,
	StartWorkflow: KindWorkflow,
	StartActivity: KindActivity,
	StartUpdate:   KindUpdate,
	TemporalSync:  KindSync,
	RenamedEcho:   KindWorkflow,
}

// SlowWorkflowID returns the ID of the SlowWorkflow that the slow operation
// starts for message. Tests read the Workflow by this ID.
func SlowWorkflowID(message string) string {
	return "slow-" + message
}

// Expected returns the output of an echo operation for message.
func Expected(operation, message string) Output {
	return Output{Message: message, Kind: kinds[operation]}
}
