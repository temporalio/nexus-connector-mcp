// Package gofixtures holds the Go fixtures. The e2e tests run them in the test
// process: the contract handler Worker, the outbound proxy Worker, and the
// upstream MCP server.
package gofixtures

import (
	"context"
	"errors"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/nexus-mcp/nexusmcp"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/nexus-connector-mcp/e2e_tests/contract"
)

const (
	// ElicitService is a Nexus service of the Go handler with the tools
	// ElicitTool and ElicitTwiceTool. Only the Go handler has it, so the
	// contract service stays the same in every language.
	ElicitService = "elicit"
	// ElicitTool runs ElicitWorkflow. It asks the MCP client for an answer,
	// then returns the answer.
	ElicitTool = "ask"
	// ElicitWorkflowName is the name of ElicitWorkflow.
	ElicitWorkflowName = "ElicitWorkflow"
	// ElicitTwiceTool runs ElicitTwiceWorkflow. It asks the MCP client for an
	// answer, continues as new, and asks again.
	ElicitTwiceTool = "ask_twice"
	// ElicitTwiceWorkflowName is the name of ElicitTwiceWorkflow.
	ElicitTwiceWorkflowName = "ElicitTwiceWorkflow"
	// DuplicateToolsService is a Nexus service whose list_tools returns the
	// same tool name twice.
	DuplicateToolsService = "duplicate_tools"
	// DuplicateTool is the tool name that DuplicateToolsService lists twice.
	DuplicateTool = "twice"
	// ReservedToolsService lists a tool with the reserved name list_tools.
	ReservedToolsService = "reserved_tools"
	// BlankToolsService lists a tool whose name has only spaces.
	BlankToolsService = "blank_tools"
	// InvalidNameToolsService lists the tool InvalidNameTool.
	InvalidNameToolsService = "invalid_name_tools"
	// InvalidNameTool has a space, which MCP tool names should not have. It
	// echoes its input as a sync operation.
	InvalidNameTool = "my tool"
	// ListService lists the tool ListTool. With the service prefix, the
	// tool name is "list_tools", which is also the name of the reserved
	// operation.
	ListService = "list"
	// ListTool is the tool of ListService. It echoes its input as a sync
	// operation.
	ListTool = "tools"
	// SlowToolsService has a list_tools that returns an empty list after
	// SlowToolsDelay, or earlier when its context ends.
	SlowToolsService = "slow_tools"
	// SlowToolsDelay is how long the list_tools of SlowToolsService takes.
	SlowToolsDelay = 5 * time.Second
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

// ElicitTwiceWorkflow runs ElicitWorkflow in two runs of one chain. It returns
// the result of the second run.
func ElicitTwiceWorkflow(ctx workflow.Context, in contract.Input) (ElicitOutput, error) {
	out, err := ElicitWorkflow(ctx, in)
	if err == nil && workflow.GetInfo(ctx).ContinuedExecutionRunID == "" {
		return ElicitOutput{}, workflow.NewContinueAsNewError(ctx, ElicitTwiceWorkflowName, in)
	}
	return out, err
}

// ElicitWorkflowID returns the ID of the ElicitWorkflow run that asks message.
func ElicitWorkflowID(message string) string { return "elicit-" + message }

// newElicitService returns ElicitService.
func newElicitService() (*nexus.Service, error) {
	ask := temporalnexus.NewWorkflowRunOperation(ElicitTool, ElicitWorkflow,
		func(_ context.Context, in contract.Input, _ nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: ElicitWorkflowID(in.Message)}, nil
		})
	askTwice := temporalnexus.NewWorkflowRunOperation(ElicitTwiceTool, ElicitTwiceWorkflow,
		func(_ context.Context, _ contract.Input, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: opts.RequestID}, nil
		})
	service := nexus.NewService(ElicitService)
	err := nexusmcp.Register(service,
		nexusmcp.Tool(ask, nexusmcp.ToolOptions{Description: "Ask the MCP client for an answer."}),
		nexusmcp.Tool(askTwice, nexusmcp.ToolOptions{Description: "Ask the MCP client for two answers."}),
	)
	return service, err
}

// newToolListServices returns the services that the tool-list handler
// serves, and SlowToolsService. Their list_tools operations are plain sync
// operations, so they can return names that nexusmcp.Register does not allow.
func newToolListServices() (services, slow []*nexus.Service, err error) {
	add := func(to *[]*nexus.Service, name string, list func(context.Context) []any, operations ...nexus.RegisterableOperation) error {
		listTools := nexus.NewSyncOperation(listToolsOperation, func(ctx context.Context, _ nexus.NoValue, _ nexus.StartOperationOptions) (map[string]any, error) {
			return map[string]any{"tools": list(ctx)}, nil
		})
		service := nexus.NewService(name)
		*to = append(*to, service)
		return service.Register(append(operations, listTools)...)
	}
	fixed := func(names ...string) func(context.Context) []any {
		return func(context.Context) []any {
			tools := make([]any, 0, len(names))
			for _, name := range names {
				tools = append(tools, map[string]any{"name": name, "inputSchema": map[string]any{"type": "object"}})
			}
			return tools
		}
	}
	delayed := func(ctx context.Context) []any {
		select {
		case <-ctx.Done():
		case <-time.After(SlowToolsDelay):
		}
		return []any{}
	}
	echo := func(name string) nexus.RegisterableOperation {
		return nexus.NewSyncOperation(name, func(_ context.Context, in contract.Input, _ nexus.StartOperationOptions) (contract.Output, error) {
			return contract.Output{Message: in.Message, Kind: contract.KindSync}, nil
		})
	}
	return services, slow, errors.Join(
		add(&services, DuplicateToolsService, fixed(DuplicateTool, DuplicateTool)),
		add(&services, ReservedToolsService, fixed(listToolsOperation)),
		add(&services, BlankToolsService, fixed("  ")),
		add(&services, InvalidNameToolsService, fixed(InvalidNameTool), echo(InvalidNameTool)),
		add(&services, ListService, fixed(ListTool), echo(ListTool)),
		add(&slow, SlowToolsService, delayed),
	)
}

// customAsync is a custom operation that starts async and does not complete.
// Its operation token is the input message.
type customAsync struct {
	nexus.UnimplementedOperation[contract.Input, contract.Output]
}

func (*customAsync) Name() string { return contract.CustomAsync }

func (*customAsync) Start(_ context.Context, in contract.Input, _ nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[contract.Output], error) {
	return &nexus.HandlerStartOperationResultAsync{OperationToken: in.Message}, nil
}

func (*customAsync) Cancel(context.Context, string, nexus.CancelOperationOptions) error {
	return nil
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
	renamedEcho := temporalnexus.NewWorkflowRunOperation(contract.RenamedEcho, EchoWorkflow,
		func(_ context.Context, _ contract.Input, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: opts.RequestID}, nil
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
		nexusmcp.Tool(renamedEcho, nexusmcp.ToolOptions{Description: "Echo the message in a Workflow run with its own operation name."}),
		nexusmcp.Tool[contract.Input, contract.Output](&customAsync{}, nexusmcp.ToolOptions{Description: "Start a custom async operation."}),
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
	w.RegisterWorkflowWithOptions(ElicitTwiceWorkflow, workflow.RegisterOptions{Name: ElicitTwiceWorkflowName})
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

// StartToolListsHandler starts a Worker for the tool-list services on
// taskQueue, and a Worker for SlowToolsService on slowTaskQueue. The slow
// list_tools runs on its own Worker, so it does not delay the other services.
// The returned function stops the Workers.
func StartToolListsHandler(c client.Client, taskQueue, slowTaskQueue string) (func(), error) {
	services, slow, err := newToolListServices()
	if err != nil {
		return nil, err
	}
	stop, err := startServices(c, taskQueue, services)
	if err != nil {
		return nil, err
	}
	stopSlow, err := startServices(c, slowTaskQueue, slow)
	if err != nil {
		stop()
		return nil, err
	}
	return func() { stop(); stopSlow() }, nil
}

// startServices starts a Worker for services on taskQueue. The returned
// function stops the Worker.
func startServices(c client.Client, taskQueue string, services []*nexus.Service) (func(), error) {
	w := worker.New(c, taskQueue, worker.Options{})
	for _, service := range services {
		w.RegisterNexusService(service)
	}
	if err := w.Start(); err != nil {
		return nil, err
	}
	return w.Stop, nil
}
