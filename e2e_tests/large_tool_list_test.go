//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/temporalio/nexus-connector-mcp/e2e_tests/contract"
	gofixtures "github.com/temporalio/nexus-connector-mcp/e2e_tests/fixtures/go"
	"github.com/temporalio/nexus-connector-mcp/e2e_tests/harness"
)

// TestLargeToolList lists the tools of a service from each caller, and calls the
// last tool. The list is larger than the Temporal limit of one payload. The
// service comes from each handler language and each proxy language.
func TestLargeToolList(t *testing.T) {
	t.Parallel()

	type server struct {
		endpoint func() (string, error)
		service  string
		kind     string
	}
	servers := map[string]server{}
	for _, lang := range harness.Langs {
		servers["handler-"+lang] = server{func() (string, error) { return env.Handler(lang) }, contract.LargeService, contract.KindSync}
	}
	for _, lang := range harness.ProxyLangs {
		servers["proxy-"+lang] = server{func() (string, error) { return env.LargeProxy(lang) }, harness.UpstreamService, gofixtures.KindUpstream}
	}
	for _, caller := range harness.Callers {
		for name, server := range servers {
			t.Run(caller+"/"+name, func(t *testing.T) {
				t.Parallel()
				endpoint, err := server.endpoint()
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
				defer cancel()

				tool := contract.LargeTools[len(contract.LargeTools)-1]
				result, err := env.CallTool(ctx, caller, endpoint, server.service, tool, contract.Input{Message: "large"})
				require.NoError(t, err)
				require.Equal(t, contract.LargeTools, result.Tools)
				require.False(t, result.IsError, "tool error: %s", result.Text)
				var got contract.Output
				require.NoError(t, json.Unmarshal(result.StructuredContent, &got))
				require.Equal(t, contract.Output{Message: "large", Kind: server.kind}, got)
			})
		}
	}
}
