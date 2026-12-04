// Package gofixtures holds the Go fixtures. The e2e tests run them in the test
// process: the contract handler Worker, the outbound proxy Worker, and the
// upstream MCP server.
package gofixtures

import (
	"context"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-mcp/go/nexusmcp"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/nexus-connector-mcp/e2e_tests/contract"
)

const (
	// ElicitService is a Nexus service of the Go handler with one tool,
	// ElicitTool. Only the Go handler has it, so the contract service stays
	// the same in every language.
	ElicitService = "elicit"
	// ElicitTool runs ElicitWorkflow. It asks the MCP client for an answer,
	// then returns the answer.
	ElicitTool = "ask"
	// ElicitWorkflowName is the name of ElicitWorkflow.
	ElicitWorkflowName = "ElicitWorkflow"
	// DuplicateToolsService is a Nexus service whose list_tools returns the
	// same tool name twice.
	DuplicateToolsService = "duplicate_tools"
	// DuplicateTool is the tool name that DuplicateToolsService lists twice.
	DuplicateTool = "twice"
	// listToolsOperation is the operation that NexusMCPClient calls to list
	// the tools.
	listToolsOperation = "list_tools"
)

// ElicitOutput is the output of ElicitTool: the elicitation result.
type ElicitOutput struct {
	Action  string         `json:"action"`
	Content map[string]any `json:"content,omitempty"`
}

// ElicitWorkflow asks the MCP client for an answer to in.Message, then returns
// the result.
func ElicitWorkflow(ctx workflow.Context, in contract.Input) (ElicitOutput, error) {
	elicitor, err := nexusmcp.NewElicitor(ctx)
	if err != nil {
		return ElicitOutput{}, err
	}
	result, err := elicitor.Elicit(ctx, &mcp.ElicitParams{
		Message: in.Message,
		RequestedSchema: map[string]any{
			"type":       "object",
			"properties": map[string]any{"answer": map[string]any{"type": "string"}},
			"required":   []string{"answer"},
		},
	})
	if err != nil {
		return ElicitOutput{}, err
	}
	return ElicitOutput{Action: result.Action, Content: result.Content}, nil
}

// newElicitService returns ElicitService.
func newElicitService() (*nexus.Service, error) {
	ask := temporalnexus.NewWorkflowRunOperation(ElicitTool, ElicitWorkflow,
		func(_ context.Context, _ contract.Input, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: opts.RequestID}, nil
		})
	service := nexus.NewService(ElicitService)
	err := nexusmcp.Register(service, nexusmcp.Tool(ask, nexusmcp.ToolOptions{Description: "Ask the MCP client for an answer."}))
	return service, err
}

// newDuplicateToolsService returns DuplicateToolsService. Its list_tools is a
// plain sync operation, so it can return a duplicate name.
func newDuplicateToolsService() (*nexus.Service, error) {
	tool := map[string]any{"name": DuplicateTool, "inputSchema": map[string]any{"type": "object"}}
	listTools := nexus.NewSyncOperation(listToolsOperation, func(context.Context, nexus.NoValue, nexus.StartOperationOptions) (map[string]any, error) {
		return map[string]any{"tools": []any{tool, tool}}, nil
	})
	service := nexus.NewService(DuplicateToolsService)
	return service, service.Register(listTools)
}

// EchoWorkflow echoes its input.
func EchoWorkflow(_ workflow.Context, in contract.Input) (contract.Output, error) {
	return contract.Output{Message: in.Message, Kind: contract.KindWorkflow}, nil
}

// KeeperWorkflow runs until it is cancelled. Its update echoes the input.
func KeeperWorkflow(ctx workflow.Context) error {
	err := workflow.SetUpdateHandler(ctx, contract.EchoUpdateName, func(_ workflow.Context, in contract.Input) (contract.Output, error) {
		return contract.Output{Message: in.Message, Kind: contract.KindUpdate}, nil
	})
	if err != nil {
		return err
	}
	return workflow.Await(ctx, func() bool { return false })
}

// SlowWorkflow runs for an hour.
func SlowWorkflow(ctx workflow.Context, _ contract.Input) (contract.Output, error) {
	err := workflow.Sleep(ctx, time.Hour)
	return contract.Output{}, err
}

// EchoActivity echoes its input.
func EchoActivity(_ context.Context, in contract.Input) (contract.Output, error) {
	return contract.Output{Message: in.Message, Kind: contract.KindActivity}, nil
}

// keeperID returns the ID of the KeeperWorkflow that the update operation
// targets.
func keeperID(taskQueue string) string {
	return "contract-keeper-" + taskQueue
}

func newTemporalOperation(name string, start func(context.Context, temporalnexus.NexusClient, contract.Input, temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[contract.Output], error)) nexus.Operation[contract.Input, contract.Output] {
	return temporalnexus.MustNewTemporalOperation(temporalnexus.TemporalOperationOptions[contract.Input, contract.Output]{Name: name, Start: start})
}

// newContractService returns the contract service. The update operation
// targets the KeeperWorkflow of taskQueue.
func newContractService(taskQueue string) (*nexus.Service, error) {
	syncEcho := nexus.NewSyncOperation(contract.SyncEcho, func(_ context.Context, in contract.Input, _ nexus.StartOperationOptions) (contract.Output, error) {
		return contract.Output{Message: in.Message, Kind: contract.KindSync}, nil
	})
	workflowRun := temporalnexus.NewWorkflowRunOperation(contract.WorkflowRun, EchoWorkflow,
		func(_ context.Context, _ contract.Input, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: opts.RequestID}, nil
		})
	startWorkflow := newTemporalOperation(contract.StartWorkflow,
		func(ctx context.Context, nc temporalnexus.NexusClient, in contract.Input, opts temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[contract.Output], error) {
			return temporalnexus.StartWorkflow(ctx, nc, client.StartWorkflowOptions{ID: opts.RequestID}, EchoWorkflow, in)
		})
	startActivity := newTemporalOperation(contract.StartActivity,
		func(ctx context.Context, nc temporalnexus.NexusClient, in contract.Input, opts temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[contract.Output], error) {
			return temporalnexus.StartActivity(ctx, nc, client.StartActivityOptions{ID: opts.RequestID, StartToCloseTimeout: time.Minute}, EchoActivity, in)
		})
	startUpdate := newTemporalOperation(contract.StartUpdate,
		func(ctx context.Context, nc temporalnexus.NexusClient, in contract.Input, _ temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[contract.Output], error) {
			return temporalnexus.StartUpdateWorkflow[contract.Output](ctx, nc, client.UpdateWorkflowOptions{
				WorkflowID:   keeperID(taskQueue),
				UpdateName:   contract.EchoUpdateName,
				Args:         []any{in},
				WaitForStage: client.WorkflowUpdateStageAccepted,
			})
		})
	temporalSync := newTemporalOperation(contract.TemporalSync,
		func(_ context.Context, _ temporalnexus.NexusClient, in contract.Input, _ temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[contract.Output], error) {
			return temporalnexus.NewSyncResult(contract.Output{Message: in.Message, Kind: contract.KindSync}), nil
		})
	fail := nexus.NewSyncOperation(contract.Fail, func(_ context.Context, in contract.Input, _ nexus.StartOperationOptions) (contract.Output, error) {
		return contract.Output{}, nexus.NewOperationFailedErrorf("failed: %s", in.Message)
	})
	slow := temporalnexus.NewWorkflowRunOperation(contract.Slow, SlowWorkflow,
		func(_ context.Context, in contract.Input, _ nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: contract.SlowWorkflowID(in.Message)}, nil
		})

	service := nexus.NewService(contract.Service)
	err := nexusmcp.Register(service,
		nexusmcp.Tool(syncEcho, nexusmcp.ToolOptions{Description: "Echo the message in a sync operation."}),
		nexusmcp.Tool(workflowRun, nexusmcp.ToolOptions{Description: "Echo the message in a Workflow run."}),
		nexusmcp.Tool(startWorkflow, nexusmcp.ToolOptions{Description: "Echo the message in a started Workflow."}),
		nexusmcp.Tool(startActivity, nexusmcp.ToolOptions{Description: "Echo the message in an Activity."}),
		nexusmcp.Tool(startUpdate, nexusmcp.ToolOptions{Description: "Echo the message in a Workflow update."}),
		nexusmcp.Tool(temporalSync, nexusmcp.ToolOptions{Description: "Echo the message in a sync Temporal operation."}),
		nexusmcp.Tool(fail, nexusmcp.ToolOptions{Description: "Fail the operation."}),
		nexusmcp.Tool(slow, nexusmcp.ToolOptions{Description: "Run a Workflow for an hour."}),
	)
	return service, err
}

// StartHandler starts a Worker for the contract service and ElicitService on
// taskQueue, and the KeeperWorkflow that the update operation targets. The
// returned function stops the Worker.
func StartHandler(ctx context.Context, c client.Client, taskQueue string) (func(), error) {
	service, err := newContractService(taskQueue)
	if err != nil {
		return nil, err
	}
	elicitService, err := newElicitService()
	if err != nil {
		return nil, err
	}
	w := worker.New(c, taskQueue, worker.Options{})
	w.RegisterNexusService(service)
	w.RegisterNexusService(elicitService)
	w.RegisterWorkflowWithOptions(ElicitWorkflow, workflow.RegisterOptions{Name: ElicitWorkflowName})
	w.RegisterWorkflowWithOptions(EchoWorkflow, workflow.RegisterOptions{Name: contract.EchoWorkflowName})
	w.RegisterWorkflowWithOptions(KeeperWorkflow, workflow.RegisterOptions{Name: contract.KeeperWorkflowName})
	w.RegisterWorkflowWithOptions(SlowWorkflow, workflow.RegisterOptions{Name: contract.SlowWorkflowName})
	w.RegisterActivityWithOptions(EchoActivity, activity.RegisterOptions{Name: contract.EchoActivityName})
	if err := w.Start(); err != nil {
		return nil, err
	}
	_, err = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       keeperID(taskQueue),
		TaskQueue:                taskQueue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
	}, contract.KeeperWorkflowName)
	if err != nil {
		w.Stop()
		return nil, err
	}
	return w.Stop, nil
}

// StartDuplicateToolsHandler starts a Worker for DuplicateToolsService on
// taskQueue. The returned function stops the Worker.
func StartDuplicateToolsHandler(c client.Client, taskQueue string) (func(), error) {
	service, err := newDuplicateToolsService()
	if err != nil {
		return nil, err
	}
	w := worker.New(c, taskQueue, worker.Options{})
	w.RegisterNexusService(service)
	if err := w.Start(); err != nil {
		return nil, err
	}
	return w.Stop, nil
}
