package mcpwire_test

import (
	"encoding/json"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"

	"go.temporal.io/nexus-mcp/inbound/internal/mcpwire"
)

func TestTaskShapes(t *testing.T) {
	t.Parallel()

	require.True(t, mcpwire.ClientSupportsTasks(mcp.Meta{mcp.MetaKeyClientCapabilities: map[string]any{"extensions": map[string]any{mcpwire.TasksExtension: map[string]any{}}}}))
	for _, meta := range []mcp.Meta{
		nil,
		{mcp.MetaKeyClientCapabilities: map[string]any{}},
		{mcp.MetaKeyClientCapabilities: map[string]any{"extensions": map[string]any{"io.example/other": map[string]any{}}}},
	} {
		require.False(t, mcpwire.ClientSupportsTasks(meta))
	}

	encoded, err := json.Marshal(mcpwire.NewCreateTaskResult("id"))
	require.NoError(t, err)
	for _, want := range []string{`"resultType":"task"`, `"taskId":"id"`, `"status":"working"`, `"ttlMs":null`, `"pollIntervalMs":2000`, `"createdAt"`, `"lastUpdatedAt"`} {
		require.Contains(t, string(encoded), want)
	}

	require.EqualValues(t, -32021, mcpwire.MissingTasksCapability.Code)
	require.JSONEq(t, `{"requiredCapabilities":{"extensions":{"io.modelcontextprotocol/tasks":{}}}}`, string(mcpwire.MissingTasksCapability.Data))
}

// TestTaskMethodsOverMCPClient runs tasks/get, tasks/cancel, and tasks/update
// through the MCP SDK client and server over an in-memory transport.

func TestCheckInputRequests(t *testing.T) {
	t.Parallel()

	form := mcp.InputRequestMap{"elicitation-1": &mcp.ElicitParams{Message: "name?"}}
	url := mcp.InputRequestMap{"elicitation-1": &mcp.ElicitParams{Mode: "url", URL: "https://example.com"}}
	formOnly := &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}}
	urlOnly := &mcp.ElicitationCapabilities{URL: &mcp.URLElicitationCapabilities{}}
	for _, test := range []struct {
		name     string
		caps     *mcp.ClientCapabilities
		requests mcp.InputRequestMap
		missing  string
	}{
		{"no capabilities", nil, form, "form"},
		{"no elicitation", &mcp.ClientCapabilities{}, form, "form"},
		{"empty elicitation means form", &mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{}}, form, ""},
		{"empty elicitation has no url", &mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{}}, url, "url"},
		{"form", &mcp.ClientCapabilities{Elicitation: formOnly}, form, ""},
		{"url with a form client", &mcp.ClientCapabilities{Elicitation: formOnly}, url, "url"},
		{"form with a url client", &mcp.ClientCapabilities{Elicitation: urlOnly}, form, "form"},
		{"url", &mcp.ClientCapabilities{Elicitation: urlOnly}, url, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			err := mcpwire.CheckInputRequests(test.caps, test.requests)
			if test.missing == "" {
				require.NoError(t, err)
				return
			}
			var rpcErr *jsonrpc.Error
			require.ErrorAs(t, err, &rpcErr)
			require.EqualValues(t, mcp.CodeMissingRequiredClientCapabilities, rpcErr.Code)
			require.JSONEq(t, `{"requiredCapabilities":{"elicitation":{"`+test.missing+`":{}}}}`, string(rpcErr.Data))
		})
	}
}
