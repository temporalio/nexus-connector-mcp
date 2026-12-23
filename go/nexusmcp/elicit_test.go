package nexusmcp

import (
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

// askName is a tool Workflow that asks the client for a name.
func askName(ctx workflow.Context) (string, error) {
	e, err := NewElicitor(ctx)
	if err != nil {
		return "", err
	}
	result, err := e.Elicit(ctx, &mcp.ElicitParams{
		Message:         "What is your name?",
		RequestedSchema: map[string]any{"type": "object", "properties": map[string]any{"name": map[string]any{"type": "string"}}},
	})
	if err != nil {
		return "", err
	}
	if result.Action != "accept" {
		return result.Action, nil
	}
	return result.Content["name"].(string), nil
}

// updateCallback records the outcome of one Update.
type updateCallback struct {
	rejected error
	done     error
}

func (u *updateCallback) Accept()                   {}
func (u *updateCallback) Reject(err error)          { u.rejected = err }
func (u *updateCallback) Complete(_ any, err error) { u.done = err }

// pendingRequests returns the pending input requests of the Workflow of env.
func pendingRequests(t *testing.T, env *testsuite.TestWorkflowEnvironment, firstRunID string) mcp.InputRequestMap {
	t.Helper()
	value, err := env.QueryWorkflow(inputRequestsQuery, firstRunID)
	require.NoError(t, err)
	var pending mcp.InputRequestMap
	require.NoError(t, value.Get(&pending))
	return pending
}

// onlyKey returns the key of the only pending input request of env.
func onlyKey(t *testing.T, env *testsuite.TestWorkflowEnvironment) string {
	t.Helper()
	keys := slices.Collect(maps.Keys(pendingRequests(t, env, "")))
	require.Len(t, keys, 1)
	return keys[0]
}

func TestElicitorAsksAndReceivesInput(t *testing.T) {
	t.Parallel()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(askName)

	var key string
	var pending mcp.InputRequestMap
	unknown, answer := &updateCallback{}, &updateCallback{}
	env.RegisterDelayedCallback(func() {
		key, pending = onlyKey(t, env), pendingRequests(t, env, "")
		// Another operation cannot read the requests of this one.
		require.Empty(t, pendingRequests(t, env, "another-run"))

		// An answer to a key that is not pending is rejected, so it leaves no
		// event in the history.
		env.UpdateWorkflow(provideInputUpdate, "unknown", unknown, map[string]*mcp.ElicitResult{
			"elicitation-9": {Action: "accept"},
		})
		env.UpdateWorkflow(provideInputUpdate, "answer", answer, map[string]*mcp.ElicitResult{
			key: {Action: "accept", Content: map[string]any{"name": "Ada"}},
		})
	}, time.Second)
	env.ExecuteWorkflow(askName)

	require.NoError(t, env.GetWorkflowError())
	var name string
	require.NoError(t, env.GetWorkflowResult(&name))
	require.Equal(t, "Ada", name)

	require.Equal(t, "What is your name?", pending[key].(*mcp.ElicitParams).Message)
	require.EqualError(t, unknown.rejected, "no pending input request")
	require.NoError(t, answer.rejected)
	require.NoError(t, answer.done)

	// The answered request is no longer pending.
	require.Empty(t, pendingRequests(t, env, ""))
}

func TestElicitorRejectsNullResponse(t *testing.T) {
	t.Parallel()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(askName)

	// A null response is rejected, so the request stays pending for a later
	// answer.
	null, answer := &updateCallback{}, &updateCallback{}
	env.RegisterDelayedCallback(func() {
		key := onlyKey(t, env)
		env.UpdateWorkflow(provideInputUpdate, "null", null, map[string]*mcp.ElicitResult{key: nil})
		env.UpdateWorkflow(provideInputUpdate, "answer", answer, map[string]*mcp.ElicitResult{
			key: {Action: "accept", Content: map[string]any{"name": "Ada"}},
		})
	}, time.Second)
	env.ExecuteWorkflow(askName)

	require.NoError(t, env.GetWorkflowError())
	var name string
	require.NoError(t, env.GetWorkflowResult(&name))
	require.Equal(t, "Ada", name)
	require.Error(t, null.rejected)
	require.NoError(t, answer.rejected)
}

func TestElicitorReturnsDecline(t *testing.T) {
	t.Parallel()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(askName)
	env.RegisterDelayedCallback(func() {
		key := onlyKey(t, env)
		env.UpdateWorkflow(provideInputUpdate, "decline", &updateCallback{}, map[string]*mcp.ElicitResult{
			key: {Action: "decline"},
		})
	}, time.Second)
	env.ExecuteWorkflow(askName)

	require.NoError(t, env.GetWorkflowError())
	var action string
	require.NoError(t, env.GetWorkflowResult(&action))
	require.Equal(t, "decline", action)
}

func TestElicitRejectsRequestsThatItCannotSend(t *testing.T) {
	t.Parallel()

	object := func(property any) map[string]any {
		return map[string]any{"type": "object", "properties": map[string]any{"value": property}}
	}
	nested, err := jsonschema.For[struct{ Address struct{ City string } }](nil)
	require.NoError(t, err)
	list, err := jsonschema.For[struct{ Tags []string }](nil)
	require.NoError(t, err)

	for name, params := range map[string]*mcp.ElicitParams{
		"no params":       nil,
		"no schema":       {Message: "name?"},
		"no URL":          {Mode: "url", Message: "sign in"},
		"unknown mode":    {Mode: "Form", RequestedSchema: object(map[string]any{"type": "string"})},
		"not encodable":   {Message: "name?", RequestedSchema: func() {}},
		"URL in form":     {Mode: "form", URL: "https://example.com", RequestedSchema: object(map[string]any{"type": "string"})},
		"schema in url":   {URL: "https://example.com", RequestedSchema: object(map[string]any{"type": "string"})},
		"not a schema":    {RequestedSchema: "string"},
		"not an object":   {RequestedSchema: map[string]any{"type": "string"}},
		"no properties":   {RequestedSchema: map[string]any{"type": "object"}},
		"null property":   {RequestedSchema: object(nil)},
		"nested object":   {RequestedSchema: nested},
		"array of string": {RequestedSchema: list},
		"unknown format":  {RequestedSchema: object(map[string]any{"type": "string", "format": "uuid"})},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				e, err := NewElicitor(ctx)
				if err != nil {
					return err
				}
				_, err = e.Elicit(ctx, params)
				return err
			})
			require.ErrorContains(t, env.GetWorkflowError(), "nexusmcp: invalid elicitation request: ")
		})
	}
}

func TestCheckElicitParamsAcceptsEachPropertyType(t *testing.T) {
	t.Parallel()

	titled := []any{map[string]any{"const": "a", "title": "A"}}
	require.NoError(t, checkElicitParams(&mcp.ElicitParams{
		Message: "details?",
		RequestedSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"string":  map[string]any{"type": "string", "minLength": 1},
				"email":   map[string]any{"type": "string", "format": "email"},
				"number":  map[string]any{"type": "number"},
				"integer": map[string]any{"type": "integer", "default": 1},
				"boolean": map[string]any{"type": "boolean"},
				"enum":    map[string]any{"type": "string", "enum": []string{"a", "b"}},
				"titled":  map[string]any{"type": "string", "oneOf": titled},
				"enums":   map[string]any{"type": "array", "items": map[string]any{"type": "string", "enum": []string{"a"}}},
				"titles":  map[string]any{"type": "array", "items": map[string]any{"anyOf": titled}},
			},
		},
	}))
	require.NoError(t, checkElicitParams(&mcp.ElicitParams{Message: "sign in", URL: "https://example.com"}))
}
