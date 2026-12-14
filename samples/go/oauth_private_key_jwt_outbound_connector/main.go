// Sample Worker that proxies an upstream MCP server that requires OAuth. The
// Worker authenticates to the authorization server with a private key JWT.
//
// This is a sample, not a library API. main.go uses the connector library.
// oauth.go adds OAuth with golang.org/x/oauth2 and go-jose.
//
// Run:
//
//	go run . -upstream https://mcp.example.com/mcp \
//	  -issuer https://login.example.com -token-url https://login.example.com/oauth/token \
//	  -client-id mcp-proxy -private-key private-key.pem -service weather
package main

import (
	"context"
	"flag"
	"log"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/nexus-mcp/outbound"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func main() {
	var (
		temporal  = flag.String("temporal", client.DefaultHostPort, "Temporal frontend address")
		ns        = flag.String("namespace", client.DefaultNamespace, "Temporal namespace of the Worker")
		taskQueue = flag.String("task-queue", "mcp-proxy", "Worker task queue")
		service   = flag.String("service", "", "Nexus service name")
		upstream  = flag.String("upstream", "", "upstream MCP URL, such as https://mcp.example.com/mcp")
	)
	flag.Parse()

	c, err := client.Dial(client.Options{HostPort: *temporal, Namespace: *ns})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	httpClient, err := oauthHTTPClient(*upstream)
	if err != nil {
		log.Fatal(err)
	}
	plugin, err := outbound.NewPlugin(outbound.Options{
		Upstreams: []outbound.Upstream{{
			Service: *service,
			ClientFactory: func(ctx context.Context) (*mcp.ClientSession, error) {
				client := mcp.NewClient(&mcp.Implementation{Name: "oauth-private-key-jwt-outbound-connector", Version: "v0.0.0"}, nil)
				return client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: *upstream, HTTPClient: httpClient}, nil)
			},
		}},
	})
	if err != nil {
		log.Fatal(err)
	}
	w := worker.New(c, *taskQueue, worker.Options{Plugins: []worker.Plugin{plugin}})
	log.Fatal(w.Run(worker.InterruptCh()))
}
