// Package nexusmcp exposes Nexus operations as MCP tools.
//
// [Tool] marks a Nexus operation as an MCP tool. [Register] registers the
// marked operations on a Nexus service and adds a list_tools operation. The
// connector and the Workflow client call list_tools to discover the tools.
//
// The tool name is the registered Nexus operation name. The input and output
// schemas come from the operation input and output types. Field names and
// descriptions come from the json and jsonschema struct tags.
//
// A tool backed by a Workflow run can ask the MCP client for input with an
// [Elicitor]. Register adds the get_input_requests and provide_input
// operations, which the connector calls for the MCP tasks extension.
package nexusmcp

import (
	"context"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	"google.golang.org/protobuf/proto"

	"github.com/temporalio/nexus-connector-mcp/go/internal/wire"
)

// ToolOptions sets the MCP tool metadata for a marked operation.
type ToolOptions struct {
	// Title is a display label.
	Title string
	// Description is the tool description.
	Description string
	// Annotations are MCP tool hints.
	Annotations *mcp.ToolAnnotations
	// Meta is the MCP _meta field of the tool.
	Meta map[string]any
}

// MarkedTool is a Nexus operation marked as an MCP tool. [Tool] creates it.
type MarkedTool interface {
	isMarkedTool()
}

// markedTool holds the operation and its tool definition. Tool has no error
// result, so it keeps a schema error for Register to return.
type markedTool struct {
	op   nexus.RegisterableOperation
	tool *mcp.Tool
	err  error
}

func (*markedTool) isMarkedTool() {}

// Tool marks op as an MCP tool. It works for sync and async operations, such
// as the temporalnexus Workflow, Activity, and Update operations.
//
// The input type must have an object JSON schema: a struct, a pointer to a
// struct, or a map with string keys. An operation without input has an
// empty-object schema. Only an object output type gets an output schema,
// because other outputs become text content. A pointer or map output type
// gets no output schema, because a nil output has no structured content.
//
// The schema describes the Go fields of a type. The data converter encodes
// some types in another way: proto messages with protojson, types with JSON
// or text marshalers, []byte as a base64 string, and fields with the json
// string option. If the input type has such a type in it, the input schema
// accepts any object. If the output type has one, the tool has no output
// schema. Both cases are logged as a warning, and so is an output type
// without a schema, because many MCP servers have no usable output schema.
// [Register] returns the error if the input schema is not valid, or opts.Meta
// cannot be encoded as JSON.
func Tool[I, O any](op nexus.Operation[I, O], opts ToolOptions) MarkedTool {
	if op == nil {
		return &markedTool{err: errors.New("nexusmcp: Tool needs an operation")}
	}
	name := op.Name()
	input, reason, err := inputSchema(reflect.TypeFor[I]())
	if err != nil {
		return &markedTool{op: op, err: fmt.Errorf("nexusmcp: tool %q input schema: %w", name, err)}
	}
	if reason != "" {
		slog.Warn("nexusmcp: tool input schema accepts any object: cannot describe the input type", "tool", name, "reason", reason)
	}
	// Check Meta now, so a value that cannot be encoded fails at Register, not
	// at each list_tools.
	if _, err := json.Marshal(opts.Meta); err != nil {
		return &markedTool{op: op, err: fmt.Errorf("nexusmcp: tool %q meta: %w", name, err)}
	}
	tool := &mcp.Tool{
		Name:        name,
		Title:       opts.Title,
		Description: opts.Description,
		Annotations: opts.Annotations,
		Meta:        opts.Meta,
		InputSchema: input,
	}
	// OutputSchema has type any. A nil *jsonschema.Schema in it would encode
	// as "outputSchema": null, so set it only when there is a schema.
	output, err := outputSchema(reflect.TypeFor[O]())
	if err != nil {
		slog.Warn("nexusmcp: tool has no output schema: cannot generate one", "tool", name, "error", err)
	}
	if output != nil {
		tool.OutputSchema = output
	}
	return &markedTool{op: op, tool: tool}
}

// Register registers each marked operation on svc and adds the list_tools
// operation. Register operations that are not tools with
// [nexus.Service.Register].
//
// It returns an error if a tool has an invalid schema, a tool name is empty,
// reserved, or starts with __temporal_, or svc already has an operation of
// the same name. The reserved names are list_tools, get_input_requests, and
// provide_input.
func Register(svc *nexus.Service, tools ...MarkedTool) error {
	if svc == nil {
		return errors.New("nexusmcp: Register needs a service")
	}
	ops := make([]nexus.RegisterableOperation, 0, len(tools)+3)
	defs := make([]*mcp.Tool, 0, len(tools))
	for _, t := range tools {
		marked, ok := t.(*markedTool)
		if !ok || marked == nil {
			return errors.New("nexusmcp: Register takes the results of Tool")
		}
		if marked.err != nil {
			return marked.err
		}
		name := marked.tool.Name
		if !wire.IsToolName(name) {
			return fmt.Errorf("nexusmcp: tool name %q must be non-empty and not reserved", name)
		}
		ops = append(ops, marked.op)
		defs = append(defs, marked.tool)
	}
	// The tool list does not change after Register. The zero Cacheable encodes
	// an empty cacheScope, which other MCP SDKs reject, so set the cache
	// fields.
	manifest := &mcp.ListToolsResult{
		Tools:     defs,
		Cacheable: mcp.Cacheable{TTLMs: 0, CacheScope: "private"},
	}
	ops = append(ops, nexus.NewSyncOperation(wire.ListToolsOperation,
		func(context.Context, nexus.NoValue, nexus.StartOperationOptions) (*mcp.ListToolsResult, error) {
			return manifest, nil
		}))
	ops = append(ops, inputOperations()...)
	if err := svc.Register(ops...); err != nil {
		return fmt.Errorf("nexusmcp: %w", err)
	}
	return nil
}

var noValueType = reflect.TypeFor[nexus.NoValue]()

// inputSchema returns the JSON schema of an input type. If unsupportedType
// reports a reason, the schema accepts any object, and inputSchema returns the
// reason.
func inputSchema(t reflect.Type) (*jsonschema.Schema, string, error) {
	if t == noValueType {
		return &jsonschema.Schema{Type: "object", Properties: map[string]*jsonschema.Schema{}}, "", nil
	}
	// MCP arguments are objects, also when the operation takes a pointer.
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if reason := unsupportedType(t, false); reason != "" && (t.Kind() == reflect.Struct || t.Kind() == reflect.Map) {
		return &jsonschema.Schema{Type: "object"}, reason, nil
	}
	schema, err := jsonschema.ForType(t, nil)
	if err != nil {
		return nil, "", err
	}
	if schema.Type != "object" {
		return nil, "", fmt.Errorf("input type %s must be a struct or a map with string keys", t)
	}
	return schema, "", nil
}

// outputSchema returns the JSON schema of an object output type, or nil. It
// returns an error if the type has no JSON schema.
func outputSchema(t reflect.Type) (*jsonschema.Schema, error) {
	if t == noValueType || t.Kind() == reflect.Interface {
		return nil, nil
	}
	// MCP has no schema for an output that can be null. A nil pointer and a
	// nil map both encode as null.
	// TODO(long-nt-tran): keep the output schema of a pointer or map output,
	// and return a tool error for a nil output.
	switch t.Kind() {
	case reflect.Pointer:
		return nil, fmt.Errorf("output type %s is a pointer, and a nil output has no structured content", t)
	case reflect.Map:
		return nil, fmt.Errorf("output type %s is a map, and a nil output has no structured content", t)
	}
	schema, err := jsonschema.ForType(t, nil)
	if err != nil {
		return nil, err
	}
	if schema.Type != "object" {
		return nil, nil
	}
	if reason := unsupportedType(t, true); reason != "" {
		return nil, errors.New(reason)
	}
	allowNullMaps(schema)
	return schema, nil
}

var (
	jsonMarshalerType   = reflect.TypeFor[json.Marshaler]()
	jsonUnmarshalerType = reflect.TypeFor[json.Unmarshaler]()
	textMarshalerType   = reflect.TypeFor[encoding.TextMarshaler]()
	textUnmarshalerType = reflect.TypeFor[encoding.TextUnmarshaler]()
	protoMessageType    = reflect.TypeFor[proto.Message]()
	timeType            = reflect.TypeFor[time.Time]()
)

// unsupportedType returns why the schema of t does not describe the JSON of t,
// or "". jsonschema.ForType reads the Go fields of t. The data converter
// encodes proto messages with protojson, uses the JSON and text marshalers,
// encodes []byte as a base64 string, and applies the json string option. For
// an output type, a nil embedded struct pointer also leaves out fields that the
// schema requires.
//
// TODO(long-nt-tran): describe these types instead of falling back: protojson
// names and types for proto messages, a string for a text marshaler, a base64
// string for []byte, any value for json.RawMessage, and a string for the json
// string option.
// TODO(long-nt-tran): replace only the schema of the affected field with {},
// and keep the rest of the schema.
func unsupportedType(t reflect.Type, output bool) string {
	return unsupported(t, output, map[reflect.Type]bool{})
}

func unsupported(t reflect.Type, output bool, seen map[reflect.Type]bool) string {
	// A pointer encodes as its element or as null. Check the element, so that
	// *time.Time matches timeType.
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if seen[t] {
		return ""
	}
	seen[t] = true
	// jsonschema.ForType describes time.Time as a string, which matches its
	// JSON.
	if t == timeType || t == noValueType || t.Kind() == reflect.Interface {
		return ""
	}
	pointer := reflect.PointerTo(t)
	switch {
	case pointer.Implements(protoMessageType):
		return fmt.Sprintf("%s is a proto message, which the data converter encodes with protojson", t)
	case pointer.Implements(jsonMarshalerType), pointer.Implements(jsonUnmarshalerType),
		pointer.Implements(textMarshalerType), pointer.Implements(textUnmarshalerType):
		return fmt.Sprintf("%s has its own JSON encoding", t)
	}
	switch t.Kind() {
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return fmt.Sprintf("%s encodes as a base64 string", t)
		}
		return unsupported(t.Elem(), output, seen)
	case reflect.Array, reflect.Map:
		return unsupported(t.Elem(), output, seen)
	case reflect.Struct:
		for field := range t.Fields() {
			tag := field.Tag.Get("json")
			if tag == "-" || (!field.IsExported() && !field.Anonymous) {
				continue
			}
			if _, options, _ := strings.Cut(tag, ","); slices.Contains(strings.Split(options, ","), "string") {
				return fmt.Sprintf("field %s.%s has the json string option", t, field.Name)
			}
			if output && field.Anonymous && field.Type.Kind() == reflect.Pointer {
				return fmt.Sprintf("embedded field %s.%s is a pointer, and a nil pointer leaves out fields that the schema requires", t, field.Name)
			}
			if reason := unsupported(field.Type, output, seen); reason != "" {
				return reason
			}
		}
	}
	return ""
}

// allowNullMaps adds "null" to the type of each map schema under schema.
// encoding/json encodes a nil map as null. jsonschema.ForType allows null for
// slices and pointers, but not for maps.
func allowNullMaps(schema *jsonschema.Schema) {
	for _, property := range schema.Properties {
		allowNullMap(property)
	}
	allowNullMap(schema.Items)
	allowNullMap(schema.AdditionalProperties)
}

// allowNullMap adds "null" to the type of s if s is a map schema, and then
// does the same under s. A map schema has no properties and an
// additionalProperties schema. A struct schema sets additionalProperties to
// false.
func allowNullMap(s *jsonschema.Schema) {
	if s == nil {
		return
	}
	if s.Type == "object" && s.Properties == nil && s.AdditionalProperties != nil && s.AdditionalProperties.Not == nil {
		s.Types = []string{"null", "object"}
		s.Type = ""
	}
	allowNullMaps(s)
}
