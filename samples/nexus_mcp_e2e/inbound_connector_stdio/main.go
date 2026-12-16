// Inbound connector over stdio: an MCP server in front of Nexus services.
//
// It serves the same tools as inbound_connector, over stdio instead of
// Streamable HTTP. The MCP client starts this program and talks to it on stdin
// and stdout. Logs go to stderr. It has no authentication, so tasks have no
// owner. Use it for one local client.
//
//	just build-stdio-connector
//	claude mcp add nexus-tools-stdio -- "$(pwd)/bin/inbound_connector_stdio"
package main

import (
	"context"
	"log"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/nexus-mcp/inbound"
	"go.temporal.io/sdk/client"
)

func main() {
	// The connector starts each tool call as a Nexus operation in this
	// namespace. Each Nexus endpoint must allow this namespace as a caller.
	c, err := client.Dial(client.Options{HostPort: "localhost:7233", Namespace: "default"})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	server, err := inbound.NewServer(inbound.Options{
		Client: c,
		Services: []inbound.Service{
			{Name: "lucky-number", Endpoint: "lucky-number-endpoint"},
			{Name: "weather", Endpoint: "weather-endpoint"},
		},
		// A client with the MCP tasks extension gets the result of a call that
		// completes within 2 seconds, and a task for a longer call.
		ReturnTaskAfter: 2 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}

	// Run returns when the client closes stdin.
	if err := server.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		log.Fatal(err)
	}
}
