// Inbound connector: an MCP server in front of Nexus services.
//
// The connector serves the tools of the lucky-number service (the Nexus-backed
// MCP server) and the weather service (the MCP proxy) at
// http://localhost:8080/mcp. Each tool call starts a Nexus operation. It has no
// authentication. See samples/go/oauth_inbound_connector for a host behind
// OAuth.
//
//	just inbound-connector
package main

import (
	"log"
	"net/http"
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

	mux := http.NewServeMux()
	mux.Handle("/mcp", mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return server },
		// With stateless Streamable HTTP, the client cancels a call by closing
		// its request. PropagateRequestCancellation then cancels the operation.
		&mcp.StreamableHTTPOptions{Stateless: true, PropagateRequestCancellation: true},
	))
	log.Print("Serving MCP at http://localhost:8080/mcp")
	log.Fatal(http.ListenAndServe("localhost:8080", mux))
}
