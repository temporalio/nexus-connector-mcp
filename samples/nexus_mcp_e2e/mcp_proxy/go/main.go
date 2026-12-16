// MCP proxy in Go.
//
// The Worker serves the weather Nexus service. It lists the tools of the
// third-party MCP server, and runs each tool call as a Standalone Activity, so
// Temporal retries it, times it out, and records it.
//
// The Python version serves the same service on the same task queue. Run one
// of them:
//
//	just mcp-proxy go
package main

import (
	"context"
	"log"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/nexus-mcp/outbound"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
)

const (
	taskQueue   = "weather"
	upstreamURL = "http://127.0.0.1:9000/mcp"
)

func main() {
	c, err := client.Dial(client.Options{HostPort: "localhost:7233", Namespace: "default"})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	plugin, err := outbound.NewPlugin(outbound.Options{
		Upstreams: []outbound.Upstream{{
			Service: "weather",
			// The proxy calls the factory for each discovery and each Activity
			// attempt.
			ClientFactory: func(ctx context.Context) (*mcp.ClientSession, error) {
				mcpClient := mcp.NewClient(&mcp.Implementation{Name: "mcp-proxy", Version: "v1"}, nil)
				return mcpClient.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: upstreamURL}, nil)
			},
			// Activity options per tool. Tools without an entry use the
			// defaults: a one-minute start-to-close timeout, and retries only
			// for tools annotated read-only or idempotent.
			ActivityOptionsOverrides: map[string]client.StartActivityOptions{
				"get_forecast_report": {
					StartToCloseTimeout: 5 * time.Minute,
					RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
				},
			},
		}},
	})
	if err != nil {
		log.Fatal(err)
	}

	w := worker.New(c, taskQueue, worker.Options{Plugins: []worker.Plugin{plugin}})
	log.Printf("Go MCP proxy for %s on task queue %s", upstreamURL, taskQueue)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatal(err)
	}
}
