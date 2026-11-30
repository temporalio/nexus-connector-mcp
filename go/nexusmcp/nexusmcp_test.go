package nexusmcp_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/nexus-connector-mcp/go/nexusmcp"
)

type lookupInput struct {
	Topic string `json:"topic" jsonschema:"the topic to look up"`
}

type lookupOutput struct {
	Number int `json:"number"`
}

func lookupWorkflow(workflow.Context, lookupInput) (lookupOutput, error) {
	return lookupOutput{Number: 7}, nil
}

var (
	lookup = nexus.NewSyncOperation("lookup", func(context.Context, lookupInput, nexus.StartOperationOptions) (lookupOutput, error) {
		return lookupOutput{Number: 7}, nil
	})
	ping = nexus.NewSyncOperation("ping", func(context.Context, nexus.NoValue, nexus.StartOperationOptions) (string, error) {
		return "pong", nil
	})
	hidden = nexus.NewSyncOperation("hidden", func(_ context.Context, in lookupInput, _ nexus.StartOperationOptions) (string, error) {
		return in.Topic, nil
	})
	runWorkflow = temporalnexus.NewWorkflowRunOperation("run_workflow", lookupWorkflow,
		func(_ context.Context, _ lookupInput, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: opts.RequestID}, nil
		})
)

func newService(t *testing.T) *nexus.Service {
	t.Helper()
	svc := nexus.NewService("lucky")
	require.NoError(t, nexusmcp.Register(svc,
		nexusmcp.Tool(lookup, nexusmcp.ToolOptions{
			Title:       "Look up a number",
			Description: "Look up a number now.",
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
			Meta:        map[string]any{"example.com/owner": "team"},
		}),
		nexusmcp.Tool(ping, nexusmcp.ToolOptions{}),
		nexusmcp.Tool(runWorkflow, nexusmcp.ToolOptions{Description: "Run a Workflow."}),
	))
	require.NoError(t, svc.Register(hidden))
	return svc
}

// listTools calls list_tools from a Workflow through the Nexus test
// environment, as the Workflow client does, and returns the tools by name.
//
// The test environment runs the Workflow and the Nexus operation in memory, so
// the tests need no Worker and no Temporal server. A standalone Nexus
// operation needs both, so it belongs in an integration test.
func listTools(t *testing.T, svc *nexus.Service) map[string]map[string]any {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterNexusService(svc)
	env.ExecuteWorkflow(func(ctx workflow.Context) (json.RawMessage, error) {
		var raw json.RawMessage
		err := workflow.NewNexusClient("endpoint", svc.Name).
			ExecuteOperation(ctx, "list_tools", nil, workflow.NexusOperationOptions{}).
			Get(ctx, &raw)
		return raw, err
	})
	require.NoError(t, env.GetWorkflowError())
	var raw json.RawMessage
	require.NoError(t, env.GetWorkflowResult(&raw))
	// MCP SDKs reject an empty cacheScope, so the result sets the cache fields.
	var fields map[string]any
	require.NoError(t, json.Unmarshal(raw, &fields))
	require.Equal(t, "private", fields["cacheScope"])
	require.InDelta(t, 0, fields["ttlMs"], 0)

	var manifest struct {
		Tools []map[string]any `json:"tools"`
	}
	require.NoError(t, json.Unmarshal(raw, &manifest))
	byName := map[string]map[string]any{}
	for _, tool := range manifest.Tools {
		byName[tool["name"].(string)] = tool
	}
	return byName
}

func TestListToolsListsOnlyMarkedOperations(t *testing.T) {
	t.Parallel()

	tools := listTools(t, newService(t))
	names := make([]string, 0, len(tools))
	for name := range tools {
		names = append(names, name)
	}
	require.ElementsMatch(t, []string{"lookup", "ping", "run_workflow"}, names)
}

func TestToolDefinitionFields(t *testing.T) {
	t.Parallel()

	tools := listTools(t, newService(t))

	lookup := tools["lookup"]
	require.Equal(t, "Look up a number", lookup["title"])
	require.Equal(t, "Look up a number now.", lookup["description"])
	require.Equal(t, true, lookup["annotations"].(map[string]any)["readOnlyHint"])
	require.Equal(t, map[string]any{"example.com/owner": "team"}, lookup["_meta"])
	input := lookup["inputSchema"].(map[string]any)
	require.Equal(t, "object", input["type"])
	require.Equal(t, []any{"topic"}, input["required"])
	require.Equal(t, "the topic to look up", input["properties"].(map[string]any)["topic"].(map[string]any)["description"])
	require.Equal(t, "object", lookup["outputSchema"].(map[string]any)["type"])

	// An operation without input has an empty-object schema.
	require.Equal(t, map[string]any{"type": "object", "properties": map[string]any{}}, tools["ping"]["inputSchema"])
}

// TestRegisterKeepsOperation checks that Register registers the operation as
// given, so a Temporal operation keeps its SDK start and cancel. The e2e tests
// run each kind of operation.
func TestRegisterKeepsOperation(t *testing.T) {
	t.Parallel()

	require.Same(t, runWorkflow, newService(t).Operation("run_workflow"))
}

func TestRegisterRejectsInvalidTools(t *testing.T) {
	t.Parallel()

	reserved := nexus.NewSyncOperation("__temporal_op", func(_ context.Context, in lookupInput, _ nexus.StartOperationOptions) (string, error) {
		return in.Topic, nil
	})
	lookup := nexus.NewSyncOperation("lookup", func(_ context.Context, in lookupInput, _ nexus.StartOperationOptions) (string, error) {
		return in.Topic, nil
	})
	named := func(name string) nexusmcp.MarkedTool {
		op := nexus.NewSyncOperation(name, func(_ context.Context, in lookupInput, _ nexus.StartOperationOptions) (string, error) {
			return in.Topic, nil
		})
		return nexusmcp.Tool(op, nexusmcp.ToolOptions{})
	}

	for name, test := range map[string]struct {
		tool    nexusmcp.MarkedTool
		message string
	}{
		"reserved name":           {nexusmcp.Tool(reserved, nexusmcp.ToolOptions{}), "not reserved"},
		"list_tools name":         {named("list_tools"), "not reserved"},
		"get_input_requests name": {named("get_input_requests"), "not reserved"},
		"provide_input name":      {named("provide_input"), "not reserved"},
		"nil operation":           {nexusmcp.Tool[lookupInput, string](nil, nexusmcp.ToolOptions{}), "needs an operation"},
		"meta not JSON":           {nexusmcp.Tool(lookup, nexusmcp.ToolOptions{Meta: map[string]any{"value": make(chan int)}}), "meta"},
		"not from Tool":           {nil, "results of Tool"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := nexusmcp.Register(nexus.NewService("svc"), test.tool)
			require.ErrorContains(t, err, test.message)
		})
	}

	require.ErrorContains(t, nexusmcp.Register(nil), "needs a service")
}

type mapOutput struct {
	Counts map[string]int   `json:"counts"`
	Nested []map[string]int `json:"nested"`
	Inner  lookupOutput     `json:"inner"`
}

func TestOutputSchemaAllowsNilMaps(t *testing.T) {
	t.Parallel()

	op := nexus.NewSyncOperation("counts", func(context.Context, nexus.NoValue, nexus.StartOperationOptions) (mapOutput, error) {
		return mapOutput{}, nil
	})
	svc := nexus.NewService("svc")
	require.NoError(t, nexusmcp.Register(svc, nexusmcp.Tool(op, nexusmcp.ToolOptions{})))
	raw, err := json.Marshal(listTools(t, svc)["counts"]["outputSchema"])
	require.NoError(t, err)
	var schema jsonschema.Schema
	require.NoError(t, json.Unmarshal(raw, &schema))
	resolved, err := schema.Resolve(nil)
	require.NoError(t, err)

	// encoding/json encodes a nil map as null.
	encoded, err := json.Marshal(mapOutput{Nested: []map[string]int{nil}})
	require.NoError(t, err)
	var instance any
	require.NoError(t, json.Unmarshal(encoded, &instance))
	require.NoError(t, resolved.Validate(instance))
	// A struct field is never null.
	require.Equal(t, "object", schema.Properties["inner"].Type)
}

// This test sets the default slog logger, so it does not run in parallel.
func TestOutputTypeWithoutSchemaIsLogged(t *testing.T) {
	var logs strings.Builder
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	op := nexus.NewSyncOperation("opaque", func(context.Context, lookupInput, nexus.StartOperationOptions) (chan int, error) {
		return nil, nil
	})
	require.NoError(t, nexusmcp.Register(nexus.NewService("svc"), nexusmcp.Tool(op, nexusmcp.ToolOptions{})))
	require.Contains(t, logs.String(), "tool has no output schema")
	require.Contains(t, logs.String(), "tool=opaque")
}

func TestRegisterRejectsDuplicateOperations(t *testing.T) {
	t.Parallel()

	svc := nexus.NewService("svc")
	require.NoError(t, svc.Register(lookup))
	err := nexusmcp.Register(svc, nexusmcp.Tool(lookup, nexusmcp.ToolOptions{}))
	require.Error(t, err)
}

// Types for the schema matrix.
type (
	primitives struct {
		S   string  `json:"s"`
		I   int     `json:"i"`
		I64 int64   `json:"i64"`
		F   float64 `json:"f"`
		B   bool    `json:"b"`
	}
	tagged struct {
		Renamed  string `json:"renamed_field"`
		Omitted  string `json:"omitted,omitempty"`
		Zero     int    `json:"zero,omitzero"`
		Skipped  string `json:"-"`
		Untagged string
	}
	pointers struct {
		P        *string `json:"p"`
		Optional *int    `json:"optional,omitempty"`
	}
	item struct {
		N int `json:"n"`
	}
	containers struct {
		Strings []string        `json:"strings"`
		Items   []item          `json:"items"`
		Counts  map[string]int  `json:"counts"`
		ByName  map[string]item `json:"by_name"`
		Pair    [2]int          `json:"pair"`
	}
	nested struct {
		Inner   item  `json:"inner"`
		Pointer *item `json:"pointer"`
	}
	base struct {
		ID string `json:"id"`
	}
	embedded struct {
		base
		Name string `json:"name"`
	}
	reused struct {
		A item `json:"a"`
		B item `json:"b"`
	}
	special struct {
		Time     time.Time     `json:"time"`
		Duration time.Duration `json:"duration"`
		Any      any           `json:"any"`
	}
	timePointers struct {
		Time     *time.Time            `json:"time"`
		Times    []*time.Time          `json:"times"`
		TimeByID map[string]*time.Time `json:"time_by_id"`
	}
	opaque interface{ opaque() }

	// The data converter encodes these types in another way than their Go
	// fields.
	withUUID struct {
		ID uuid.UUID `json:"id"`
	}
	withNestedUUID struct {
		Items []withUUID `json:"items"`
	}
	withBytes struct {
		Data []byte `json:"data"`
	}
	withRawMessage struct {
		Raw json.RawMessage `json:"raw"`
	}
	withStringOption struct {
		N int64 `json:"n,string"`
	}
	withProto struct {
		Execution *commonpb.WorkflowExecution `json:"execution"`
	}
	embeddedPointer struct {
		*item
		Name string `json:"name"`
	}
)

// shape is the part of an object schema that the matrix checks: the type of
// each property and the required properties. A property with more than one
// type has the types joined with "|". A property without a type is left out.
type shape struct {
	Properties map[string]string
	Required   []string
}

// shapeOf returns the shape of a schema from list_tools.
func shapeOf(t *testing.T, schema map[string]any) shape {
	t.Helper()
	require.Equal(t, "object", schema["type"])
	out := shape{Properties: map[string]string{}}
	properties, _ := schema["properties"].(map[string]any)
	for name, property := range properties {
		// The true schema, for an any field, has no type.
		object, _ := property.(map[string]any)
		switch typ := object["type"].(type) {
		case string:
			out.Properties[name] = typ
		case []any:
			types := make([]string, len(typ))
			for i, v := range typ {
				types[i] = v.(string)
			}
			out.Properties[name] = strings.Join(types, "|")
		}
	}
	required, _ := schema["required"].([]any)
	for _, name := range required {
		out.Required = append(out.Required, name.(string))
	}
	return out
}

// toolSchemas registers one tool with input type I and output type O. It
// returns the Register error, or the input and output schemas from
// list_tools. The output schema is nil when the tool has none.
func toolSchemas[I, O any](t *testing.T) (input, output map[string]any, err error) {
	t.Helper()
	op := nexus.NewSyncOperation("op", func(context.Context, I, nexus.StartOperationOptions) (O, error) {
		var out O
		return out, nil
	})
	svc := nexus.NewService("svc")
	if err := nexusmcp.Register(svc, nexusmcp.Tool(op, nexusmcp.ToolOptions{})); err != nil {
		return nil, nil, err
	}
	tool := listTools(t, svc)["op"]
	output, _ = tool["outputSchema"].(map[string]any)
	return tool["inputSchema"].(map[string]any), output, nil
}

// validate requires that schema accepts the encoding/json encoding of value.
func validate(t *testing.T, schema map[string]any, value any) {
	t.Helper()
	raw, err := json.Marshal(schema)
	require.NoError(t, err)
	var s jsonschema.Schema
	require.NoError(t, json.Unmarshal(raw, &s))
	resolved, err := s.Resolve(nil)
	require.NoError(t, err)
	encoded, err := json.Marshal(value)
	require.NoError(t, err)
	var instance any
	require.NoError(t, json.Unmarshal(encoded, &instance))
	require.NoError(t, resolved.Validate(instance), "value %s", encoded)
}

// objectType checks a type that is used as the input and the output of a
// tool. Both schemas must have the wanted shape. Both must accept the
// encoding/json encoding of sample, and the encoding must decode back to
// sample. A map property is nullable in the output schema only, because
// encoding/json encodes a nil map as null.
func objectType[T any](sample T, want shape, outputOnly map[string]string) func(*testing.T) {
	return func(t *testing.T) {
		t.Parallel()

		input, output, err := toolSchemas[T, T](t)
		require.NoError(t, err)
		require.Equal(t, want, shapeOf(t, input))
		wantOutput := shape{Properties: maps.Clone(want.Properties), Required: want.Required}
		maps.Copy(wantOutput.Properties, outputOnly)
		require.Equal(t, wantOutput, shapeOf(t, output))

		validate(t, input, sample)
		validate(t, output, sample)
		encoded, err := json.Marshal(sample)
		require.NoError(t, err)
		var decoded T
		require.NoError(t, json.Unmarshal(encoded, &decoded))
		require.Equal(t, sample, decoded)
	}
}

// rejectedInput checks that Register rejects T as an input type.
func rejectedInput[T any](message string) func(*testing.T) {
	return func(t *testing.T) {
		t.Parallel()

		_, _, err := toolSchemas[T, item](t)
		require.ErrorContains(t, err, message)
	}
}

// fallback checks a type that the schema cannot describe. The input schema
// accepts any object, and the tool has no output schema.
func fallback[T any]() func(*testing.T) {
	return func(t *testing.T) {
		t.Parallel()

		input, output, err := toolSchemas[T, T](t)
		require.NoError(t, err)
		require.Equal(t, map[string]any{"type": "object"}, input)
		require.Nil(t, output)
	}
}

// noOutputSchema checks that a tool with output type T has no output schema,
// because the output becomes text content.
func noOutputSchema[T any]() func(*testing.T) {
	return func(t *testing.T) {
		t.Parallel()

		_, output, err := toolSchemas[item, T](t)
		require.NoError(t, err)
		require.Nil(t, output)
	}
}

func TestSchemaForType(t *testing.T) {
	t.Parallel()

	text := "text"
	itemShape := shape{Properties: map[string]string{"n": "integer"}, Required: []string{"n"}}
	for name, check := range map[string]func(*testing.T){
		// Root kinds.
		"struct": objectType(item{N: 1}, itemShape, nil),
		"struct pointer input": func(t *testing.T) {
			t.Parallel()

			input, _, err := toolSchemas[*item, item](t)
			require.NoError(t, err)
			require.Equal(t, itemShape, shapeOf(t, input))
		},
		// A nil pointer output has no structured content.
		"struct pointer output": noOutputSchema[*item](),
		"map input": func(t *testing.T) {
			t.Parallel()

			input, _, err := toolSchemas[map[string]int, item](t)
			require.NoError(t, err)
			require.Equal(t, shape{Properties: map[string]string{}}, shapeOf(t, input))
			validate(t, input, map[string]int{"a": 1})
		},
		// A nil map output encodes as null, so it has no structured content.
		"map output":      noOutputSchema[map[string]int](),
		"string input":    rejectedInput[string]("must be a struct or a map with string keys"),
		"int input":       rejectedInput[int]("must be a struct or a map with string keys"),
		"slice input":     rejectedInput[[]item]("must be a struct or a map with string keys"),
		"any input":       rejectedInput[any]("must be a struct or a map with string keys"),
		"interface input": rejectedInput[opaque]("must be a struct or a map with string keys"),
		"string output":   noOutputSchema[string](),
		"int output":      noOutputSchema[int](),
		"slice output":    noOutputSchema[[]item](),
		"any output":      noOutputSchema[any](),
		"no output":       noOutputSchema[nexus.NoValue](),

		// Properties.
		"primitives": objectType(primitives{S: "s", I: 1, I64: 2, F: 1.5, B: true}, shape{
			Properties: map[string]string{"s": "string", "i": "integer", "i64": "integer", "f": "number", "b": "boolean"},
			Required:   []string{"s", "i", "i64", "f", "b"},
		}, nil),
		// omitempty and omitzero fields are optional. A field with the "-"
		// tag is not in the schema.
		"json tags": objectType(tagged{Renamed: "r", Untagged: "u"}, shape{
			Properties: map[string]string{"renamed_field": "string", "omitted": "string", "zero": "integer", "Untagged": "string"},
			Required:   []string{"renamed_field", "Untagged"},
		}, nil),
		"pointers": objectType(pointers{P: &text}, shape{
			Properties: map[string]string{"p": "null|string", "optional": "null|integer"},
			Required:   []string{"p"},
		}, nil),
		"nil pointer": objectType(pointers{}, shape{
			Properties: map[string]string{"p": "null|string", "optional": "null|integer"},
			Required:   []string{"p"},
		}, nil),
		"containers": objectType(containers{
			Strings: []string{"a"},
			Items:   []item{{N: 1}},
			Counts:  map[string]int{"a": 1},
			ByName:  map[string]item{"a": {N: 1}},
			Pair:    [2]int{1, 2},
		}, shape{
			Properties: map[string]string{"strings": "null|array", "items": "null|array", "counts": "object", "by_name": "object", "pair": "array"},
			Required:   []string{"strings", "items", "counts", "by_name", "pair"},
		}, map[string]string{"counts": "null|object", "by_name": "null|object"}),
		"nested": objectType(nested{Inner: item{N: 1}, Pointer: &item{N: 2}}, shape{
			Properties: map[string]string{"inner": "object", "pointer": "null|object"},
			Required:   []string{"inner", "pointer"},
		}, nil),
		"embedded": objectType(embedded{base: base{ID: "id"}, Name: "n"}, shape{
			Properties: map[string]string{"id": "string", "name": "string"},
			Required:   []string{"id", "name"},
		}, nil),
		"reused type": objectType(reused{A: item{N: 1}, B: item{N: 2}}, shape{
			Properties: map[string]string{"a": "object", "b": "object"},
			Required:   []string{"a", "b"},
		}, nil),
		// time.Time encodes as a string, and time.Duration as an integer. An
		// any field accepts any value, so its schema has no type.
		"special types": objectType(special{Time: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Duration: time.Second, Any: "x"}, shape{
			Properties: map[string]string{"time": "string", "duration": "integer"},
			Required:   []string{"time", "duration", "any"},
		}, nil),
		// *time.Time encodes as a string or null, also inside slices and maps.
		"time pointers": objectType(timePointers{
			Time:     new(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)),
			Times:    []*time.Time{new(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))},
			TimeByID: map[string]*time.Time{"a": new(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))},
		}, shape{
			Properties: map[string]string{"time": "null|string", "times": "null|array", "time_by_id": "object"},
			Required:   []string{"time", "times", "time_by_id"},
		}, map[string]string{"time_by_id": "null|object"}),

		// Types that the data converter encodes in another way than their Go
		// fields.
		"text marshaler":      fallback[withUUID](),
		"nested marshaler":    fallback[withNestedUUID](),
		"bytes":               fallback[withBytes](),
		"raw message":         fallback[withRawMessage](),
		"json string option":  fallback[withStringOption](),
		"proto message field": fallback[withProto](),
		"proto message input": func(t *testing.T) {
			t.Parallel()

			input, _, err := toolSchemas[*commonpb.WorkflowExecution, item](t)
			require.NoError(t, err)
			require.Equal(t, map[string]any{"type": "object"}, input)
		},
		// A nil embedded pointer leaves out the fields of the embedded struct.
		// The input schema keeps them, because the input decodes without them.
		"embedded pointer": func(t *testing.T) {
			t.Parallel()

			input, output, err := toolSchemas[embeddedPointer, embeddedPointer](t)
			require.NoError(t, err)
			require.Equal(t, shape{
				Properties: map[string]string{"n": "integer", "name": "string"},
				Required:   []string{"n", "name"},
			}, shapeOf(t, input))
			require.Nil(t, output)
		},
	} {
		t.Run(name, check)
	}
}

// This test sets the default slog logger, so it does not run in parallel.
func TestInputTypeWithoutSchemaIsLogged(t *testing.T) {
	var logs strings.Builder
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	op := nexus.NewSyncOperation("by_id", func(context.Context, withUUID, nexus.StartOperationOptions) (item, error) {
		return item{}, nil
	})
	require.NoError(t, nexusmcp.Register(nexus.NewService("svc"), nexusmcp.Tool(op, nexusmcp.ToolOptions{})))
	require.Contains(t, logs.String(), "tool input schema accepts any object")
	require.Contains(t, logs.String(), "tool=by_id")
}
