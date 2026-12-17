// Nexus-backed MCP server in Go.
//
// The Worker serves the lucky-number Nexus service. Its operations are MCP
// tools:
//
//   - get_lucky_number returns at once.
//   - get_delayed_lucky_number starts a Workflow that waits on a durable timer.
//
// The Python and TypeScript versions serve the same service on the same task
// queue. Run one of them:
//
//	just nexus-backed-mcp-server go
package main

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/nexus-mcp/nexusmcp"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

const taskQueue = "lucky-number"

type LuckyNumberInput struct {
	Name string `json:"name"`
}

type DelayedLuckyNumberInput struct {
	Name         string  `json:"name"`
	DelaySeconds float64 `json:"delay_seconds,omitempty"`
}

type LuckyNumberOutput struct {
	Message string `json:"message"`
}

func DelayedLuckyNumberWorkflow(ctx workflow.Context, input DelayedLuckyNumberInput) (LuckyNumberOutput, error) {
	delay := input.DelaySeconds
	if delay == 0 {
		delay = 5
	}
	if err := workflow.Sleep(ctx, time.Duration(delay*float64(time.Second))); err != nil {
		return LuckyNumberOutput{}, err
	}
	var number int
	err := workflow.SideEffect(ctx, func(workflow.Context) any { return rand.IntN(100) + 1 }).Get(&number)
	if err != nil {
		return LuckyNumberOutput{}, err
	}
	return LuckyNumberOutput{Message: fmt.Sprintf("%s's delayed lucky number is %d.", input.Name, number)}, nil
}

var getLuckyNumber = nexus.NewSyncOperation("get_lucky_number",
	func(_ context.Context, input LuckyNumberInput, _ nexus.StartOperationOptions) (LuckyNumberOutput, error) {
		return LuckyNumberOutput{Message: fmt.Sprintf("%s's lucky number is %d.", input.Name, rand.IntN(100)+1)}, nil
	})

var getDelayedLuckyNumber = temporalnexus.MustNewTemporalOperation(temporalnexus.TemporalOperationOptions[DelayedLuckyNumberInput, LuckyNumberOutput]{
	Name: "get_delayed_lucky_number",
	Start: func(ctx context.Context, nc temporalnexus.NexusClient, input DelayedLuckyNumberInput, opts temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[LuckyNumberOutput], error) {
		// The request ID is stable across Nexus retries, so a retry reuses the Workflow.
		return temporalnexus.StartWorkflow(ctx, nc,
			client.StartWorkflowOptions{ID: "delayed-lucky-number-" + opts.RequestID},
			DelayedLuckyNumberWorkflow, input)
	},
})

func main() {
	c, err := client.Dial(client.Options{HostPort: "localhost:7233", Namespace: "default"})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	// nexusmcp.Register registers the operations passed to nexusmcp.Tool and
	// adds the list_tools operation. The tool name is the operation name. The
	// schemas come from the operation types.
	service := nexus.NewService("lucky-number")
	err = nexusmcp.Register(service,
		nexusmcp.Tool(getLuckyNumber, nexusmcp.ToolOptions{
			Description: "Return a lucky number for a name.",
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, DestructiveHint: new(false), IdempotentHint: true},
		}),
		nexusmcp.Tool(getDelayedLuckyNumber, nexusmcp.ToolOptions{
			Description: "Return a lucky number for a name after a delay of delay_seconds, 5 by default.",
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, DestructiveHint: new(false), IdempotentHint: true},
		}),
	)
	if err != nil {
		log.Fatal(err)
	}

	w := worker.New(c, taskQueue, worker.Options{})
	w.RegisterNexusService(service)
	w.RegisterWorkflow(DelayedLuckyNumberWorkflow)
	log.Printf("Go Nexus-backed MCP server on task queue %s", taskQueue)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatal(err)
	}
}
