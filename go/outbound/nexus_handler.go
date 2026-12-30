package outbound

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"

	"go.temporal.io/nexus-mcp/internal/wire"
)

const (
	// defaultStartToCloseTimeout is the proxy default for each Activity
	// attempt.
	defaultStartToCloseTimeout = time.Minute
	// activityIDPrefix starts every Activity ID that the proxy generates.
	activityIDPrefix = "mcp-outbound-"
	// maxActivityIDBytes is the default Temporal limit for IDs.
	maxActivityIDBytes = 1000
	// maxHeartbeatInterval limits the heartbeat interval of a call Activity
	// that has a heartbeat timeout.
	maxHeartbeatInterval = 3 * time.Second
	// Failure types of the built-in classification.
	failureAuthentication = "UpstreamAuthenticationError"
	failureConfiguration  = "ProxyConfigurationError"
	failureProtocol       = "UpstreamProtocolError"
	failureConnection     = "UpstreamConnectionError"
	failureOther          = "UpstreamError"
	// codeTransportRejected is the JSON-RPC code of the go-sdk error for a
	// request that got no JSON-RPC response, such as a network error or an
	// HTTP error status. The go-sdk keeps the error in an internal package.
	codeTransportRejected = -32005
)

// listToolsResult is the output of list_tools: an MCP tools/list result with
// only the tools and the cursor. mcp.ListToolsResult also encodes its cache
// fields, with an empty cacheScope that other MCP SDKs reject.
type listToolsResult struct {
	Tools      []*mcp.Tool `json:"tools"`
	NextCursor string      `json:"nextCursor,omitempty"`
}

// newService returns the Nexus service of an upstream. Discovery changes the
// tool cache, not the handlers.
//
// TODO(long-nt-tran): investigate smart type inference here based on in/out
// schemas + past tool calls. This would allow us to provide smartly typed
// APIs given an upstream MCP spec.
func newService(u *Upstream, c *toolCache, activityName string) *nexus.Service {
	service := nexus.NewService(u.Service)
	service.MustRegister(nexus.NewSyncOperation(wire.ListToolsOperation,
		func(ctx context.Context, input *wire.ListToolsInput, _ nexus.StartOperationOptions) (*listToolsResult, error) {
			// The later pages come from the cached list if this Worker listed the
			// tools recently, so they do not wait for a discovery each. Another
			// Worker can serve the first page, so the cached list can be old or
			// miss the cursor.
			var tools []*mcp.Tool
			if input != nil && input.Cursor != nil {
				tools = c.recentToolsWith(*input.Cursor)
			}
			if tools == nil {
				var err error
				// The Worker logger comes from the client options of the user.
				if tools, err = handleListTools(ctx, temporalnexus.GetLogger(ctx), c); err != nil {
					return nil, err
				}
			}
			page, nextCursor, err := wire.ListToolsPage(tools, input)
			if err != nil {
				return nil, err
			}
			return &listToolsResult{Tools: page, NextCursor: nextCursor}, nil
		}))

	// Calling an upstream tool is handled by a dynamic handler, since we don't know
	// the names of the tools provided by an upstream server. This dynamic handler allows
	// the client to call a tool as a named Nexus operation.
	//
	// The dynamic handler will then handle all of these tool calls and delegate to startTool(...)
	// which is an SAA-backed call.
	//
	// The reason we want client to be able to use a first-class Nexus operation for tool call is
	// for future Nexus operation features to apply to those tool calls (vs. having a single 'callTool'
	// Nexus operation that client invokes, in which case they lose operation-level granularity provided
	// by Nexus).
	dynamic := temporalnexus.MustNewDynamicTemporalOperation(temporalnexus.DynamicTemporalOperationOptions{
		Start: func(ctx context.Context, nc temporalnexus.NexusClient, input converter.RawValue, opts temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[any], error) {
			// A dynamic handler gets the raw payload after the payload codecs.
			// The client does not expose its data converter, so the default
			// data converter decodes it.
			var arguments json.RawMessage
			if err := converter.GetDefaultDataConverter().FromPayload(input.Payload(), &arguments); err != nil {
				return temporalnexus.TemporalOperationResult[any]{}, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "cannot read tool arguments")
			}
			// This is an async SAA-backed call, where the activity is the HTTP call upstream.
			return startTool(ctx, u, c, activityName, nc, arguments, opts)
		},
	})

	// This should never fail, since we compose the service in this function.
	// There should not be a dynamic handler yet anywhere.
	if err := service.RegisterDynamic(dynamic); err != nil {
		panic(err)
	}
	return service
}

// startTool uses temporalnexus to async-start an SAA for the tool named by the Nexus
// operation.
//
// A retried start uses the same Activity ID. USE_EXISTING attaches it to a
// running Activity. If the Activity already closed, the start fails with
// ActivityExecutionAlreadyStarted, and startTool returns the Activity outcome.
//
// The tool must be in the tool cache. A cache miss refreshes the cache once,
// because the tool can be new upstream, or this Worker has not listed the
// tools yet. A cache hit makes no upstream call. A tool that is not found can
// still have an Activity from an earlier start of this call, for example if
// the upstream removed the tool after that start. The retried start then
// reattaches to that Activity.
func startTool(ctx context.Context, u *Upstream, c *toolCache, activityName string, nc temporalnexus.NexusClient, arguments json.RawMessage, opts temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[any], error) {
	var none temporalnexus.TemporalOperationResult[any]
	name := nexus.ExtractHandlerInfo(ctx).Operation
	if !wire.IsToolName(name) {
		return none, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeNotFound, "invalid or reserved tool name")
	}

	// A call without input has no arguments. It becomes {}, as JSON null does.
	var object map[string]json.RawMessage
	if len(arguments) > 0 {
		if err := json.Unmarshal(arguments, &object); err != nil {
			return none, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "tool arguments must be a JSON object")
		}
	}
	if object == nil {
		arguments = json.RawMessage(`{}`)
	}

	info := nexus.ExtractHandlerInfo(ctx)
	id := activityID(temporalnexus.GetOperationInfo(ctx).Endpoint, info.Service, info.Operation, opts.RequestID)
	tool, err := c.findTool(ctx, temporalnexus.GetLogger(ctx), name)
	if errors.Is(err, errToolNotFound) {
		exists, existsErr := c.activityExists(ctx, nc, id)
		switch {
		case existsErr != nil:
			return none, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeUnavailable, "cannot check for an earlier start of the tool call: %v", existsErr)
		case exists:
			err = nil
		}
	}
	switch {
	case errors.Is(err, errToolNotFound):
		return none, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeNotFound, "%v", err)
	case err != nil:
		return none, discoveryHandlerError(err)
	}

	// A reattaching start has no tool. Its options do not matter, because
	// the Activity exists.
	var annotations *mcp.ToolAnnotations
	if tool != nil {
		annotations = tool.Annotations
	}
	options := u.activityOptionsFor(name, annotations, id)
	result, err := temporalnexus.StartUntypedActivity[any](ctx, nc, options, activityName, callToolInput{Tool: name, Arguments: arguments})
	if _, ok := errors.AsType[*serviceerror.ActivityExecutionAlreadyStarted](err); ok {
		// A retried start of an Activity that already closed. Return its
		// outcome.
		handle := nc.GetWorkflowClient().GetActivityHandle(client.GetActivityHandleOptions{ActivityID: id})
		return closedResult(ctx, handle)
	}
	return result, err
}

// describeActivity reports whether the Activity with ID id exists.
func describeActivity(ctx context.Context, nc temporalnexus.NexusClient, id string) (bool, error) {
	handle := nc.GetWorkflowClient().GetActivityHandle(client.GetActivityHandleOptions{ActivityID: id})
	_, err := handle.Describe(ctx, client.DescribeActivityOptions{})
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return false, nil
	}
	return err == nil, err
}

// closedResult returns the outcome of a closed Activity as a sync result.
func closedResult(ctx context.Context, handle client.ActivityHandle) (temporalnexus.TemporalOperationResult[any], error) {
	var none temporalnexus.TemporalOperationResult[any]
	var result json.RawMessage
	if err := handle.Get(ctx, &result); err != nil {
		if ctx.Err() != nil {
			return none, ctx.Err()
		}
		if temporal.IsCanceledError(err) {
			return none, nexus.NewOperationCanceledErrorf("upstream call cancelled")
		}
		// Keep the failure type. The message can hold upstream data, so it
		// stays out.
		var appErr *temporal.ApplicationError
		if errors.As(err, &appErr) && appErr.Type() != "" {
			return none, nexus.NewOperationFailedErrorf("upstream call failed: %s", appErr.Type())
		}
		return none, nexus.NewOperationFailedErrorf("upstream call failed")
	}
	return temporalnexus.NewSyncResult[any](result), nil
}

// activityOptionsFor returns the Activity options of the call with Activity
// ID id to tool name. It starts from the tool override, fills the proxy
// defaults, and sets the fields that the proxy owns. NewPlugin rejects an
// override that sets those fields.
//
// The default retry policy depends on the tool annotations. A tool with
// readOnlyHint=true or idempotentHint=true uses the Temporal default retry
// policy, because a repeated call has no additional effect. Other tools get
// one attempt. This includes a tool without annotations, because MCP then
// assumes destructiveHint=true and idempotentHint=false. A retry policy in the
// override replaces the default.
func (u *Upstream) activityOptionsFor(name string, annotations *mcp.ToolAnnotations, id string) client.StartActivityOptions {
	options := u.ActivityOptionsOverrides[name]
	if options.StartToCloseTimeout == 0 {
		options.StartToCloseTimeout = defaultStartToCloseTimeout
	}
	retrySafe := annotations != nil && (annotations.ReadOnlyHint || annotations.IdempotentHint)
	if options.RetryPolicy == nil && !retrySafe {
		options.RetryPolicy = &temporal.RetryPolicy{MaximumAttempts: 1}
	}
	options.ID = id
	options.ActivityIDConflictPolicy = enumspb.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING
	options.ActivityIDReusePolicy = enumspb.ACTIVITY_ID_REUSE_POLICY_REJECT_DUPLICATE
	return options
}

// handleListTools runs discovery and returns the last successful tool list.
func handleListTools(ctx context.Context, logger log.Logger, c *toolCache) ([]*mcp.Tool, error) {
	tools, err := c.listTools(ctx, logger)
	if err != nil {
		return nil, discoveryHandlerError(err)
	}
	return tools, nil
}

// discoveryHandlerError returns the handler error for a tool list that
// discovery could not get. An invalid tool list gives a non-retryable internal
// error. A retry gets the same list until the upstream changes, and the caller
// can call again after that. Any other failure gives an unavailable error.
func discoveryHandlerError(err error) error {
	if errors.Is(err, errToolListInvalid) {
		return &nexus.HandlerError{
			Type:          nexus.HandlerErrorTypeInternal,
			Message:       err.Error(),
			RetryBehavior: nexus.HandlerErrorRetryBehaviorNonRetryable,
		}
	}
	return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeUnavailable, "%v", err)
}

// activityID returns "mcp-outbound-{endpoint}-{service}-{operation}-{request_id}".
// The Nexus request ID is unique, so the ID needs no escaping. An ID over the
// Temporal limit keeps its first bytes and gets the SHA-256 of the full ID,
// so it stays unique and within the limit.
func activityID(endpoint, service, operation, requestID string) string {
	id := activityIDPrefix + endpoint + "-" + service + "-" + operation + "-" + requestID
	if len(id) <= maxActivityIDBytes {
		return id
	}
	// 65 bytes hold "-" and the hex hash.
	prefix := strings.ToValidUTF8(id[:maxActivityIDBytes-65], "")
	return fmt.Sprintf("%s-%x", prefix, sha256.Sum256([]byte(id)))
}

// activityName returns the name of the call Activity of an upstream.
func activityName(service string) string {
	return "mcp-outbound." + service + ".call_upstream_tool"
}

// callToolInput is the input of the call Activity. Temporal records it, so it
// holds no destination or credentials.
type callToolInput struct {
	Tool      string          `json:"tool"`
	Arguments json.RawMessage `json:"arguments"`
}

// callToolActivity returns the call Activity of an upstream. It calls the
// upstream tools/call and returns the tool result, marked as an MCP tool
// result in its _meta. A tool result with isError is a result, not a failure.
func callToolActivity(u *Upstream) func(context.Context, callToolInput) (map[string]json.RawMessage, error) {
	return func(ctx context.Context, call callToolInput) (map[string]json.RawMessage, error) {
		stop := startHeartbeats(ctx)
		defer stop()
		result, err := callTool(ctx, u, call.Tool, call.Arguments)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err == nil {
			return result, nil
		}
		// Cancellation skips classification.
		if errors.Is(err, context.Canceled) || temporal.IsCanceledError(err) {
			return nil, err
		}
		logger := activity.GetLogger(ctx)
		classification := classify(logger, u, err)
		// The log has the error type, so operators can find the cause. It
		// leaves out the error message, for the reason below. The Activity
		// logger adds the Activity details to the log.
		logger.Warn("upstream MCP tool call failed", "service", u.Service, "tool", call.Tool, "errorType", errorType(err), "failureType", classification.Type)
		// The failure holds only the type. Upstream messages, response
		// bodies, and URLs can hold private data, and Temporal records the
		// failure.
		return nil, temporal.NewApplicationErrorWithOptions(classification.Type, classification.Type,
			temporal.ApplicationErrorOptions{NonRetryable: !classification.Retryable})
	}
}

// startHeartbeats heartbeats while the call runs, if the Activity has a
// heartbeat timeout. Heartbeats let the Worker receive cancellation and
// detect a lost Worker before the attempt timeout. The returned function
// stops the heartbeats.
//
// NOTE: by default we do not heartbeat, unless the user overrides this
// setting intentionally.
func startHeartbeats(ctx context.Context) (stopFn func()) {
	// Heartbeating is off by default
	timeout := activity.GetInfo(ctx).HeartbeatTimeout
	if timeout <= 0 {
		stopFn = func() {}
		return stopFn
	}

	interval := max(min(maxHeartbeatInterval, timeout/3), time.Millisecond)
	heartbeatCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
				activity.RecordHeartbeat(ctx)
			}
		}
	})
	stopFn = func() { cancel(); wg.Wait() }
	return stopFn
}

// defaultClassification returns the built-in classification of a failed
// upstream call.
//
// For now, only connection-related failures are retryable.
func defaultClassification(err error) FailureClassification {
	var rpcErr *jsonrpc.Error
	// A JSON-RPC error from the upstream comes first in the chain. The
	// transport-rejected error is not a protocol error.
	rejected := errors.As(err, &rpcErr) && rpcErr.Code == codeTransportRejected
	var netErr net.Error
	var urlErr *url.Error
	var syntaxErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	var execErr *exec.Error
	switch {
	case errors.Is(err, os.ErrPermission):
		return FailureClassification{Type: failureAuthentication}
	case errors.Is(err, os.ErrNotExist), errors.As(err, &execErr):
		return FailureClassification{Type: failureConfiguration}
	case errors.As(err, &rpcErr) && rpcErr.Code == jsonrpc.CodeInternalError:
		// An internal error of the upstream server is not a protocol error.
		// The Python proxy classifies it the same way: its MCP SDK also gives
		// this code for an HTTP error status.
		return FailureClassification{Type: failureOther}
	case errors.As(err, &rpcErr) && !rejected, errors.As(err, &syntaxErr), errors.As(err, &typeErr), errors.Is(err, errProtocol):
		return FailureClassification{Type: failureProtocol}
	case errors.As(err, &urlErr) && !errors.As(urlErr.Err, &netErr) && !errors.Is(urlErr.Err, io.EOF) && !errors.Is(urlErr.Err, io.ErrUnexpectedEOF):
		// A URL error without a network error is a bad request, such as an
		// unsupported scheme. An EOF is a connection that the server closed
		// during the request, so the next case classifies it.
		return FailureClassification{Type: failureProtocol}
	case errors.Is(err, mcp.ErrConnectionClosed) && isHTTPErrorStatus(err):
		// For most HTTP error statuses, modelcontextprotocol/go-sdk closes the
		// connection and also returns the status. The call gets the error that
		// comes first: the closed connection with the status as its cause, or
		// only the status. Both are the same failure as the rejected case below.
		return FailureClassification{Type: failureOther}
	case errors.As(err, &netErr), errors.Is(err, mcp.ErrConnectionClosed), errors.Is(err, io.EOF),
		errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, context.DeadlineExceeded):
		// For now, this is the only retryable class of errors (connection-based failures).
		return FailureClassification{Type: failureConnection, Retryable: true}
	case rejected:
		// An HTTP error status. The go-sdk keeps only the status text, so a 401
		// and a 503 look the same. The failure does not retry, because a
		// retried authentication failure would run until the operation times
		// out.
		//
		// TODO(long-nt-tran): classify by HTTP status when the MCP SDK reports
		// it: https://github.com/modelcontextprotocol/go-sdk/issues/579
		return FailureClassification{Type: failureOther}
	default:
		return FailureClassification{Type: failureOther}
	}
}

// isHTTPErrorStatus reports whether err ends with the text of an HTTP status
// that is not a success. modelcontextprotocol/go-sdk keeps only this text, except
// for the 404 of a session that the upstream does not have. The text is empty for
// a status that net/http does not know, such as 520.
func isHTTPErrorStatus(err error) bool {
	if errors.Is(err, mcp.ErrSessionMissing) {
		return true
	}
	message := err.Error()
	for status := http.StatusMultipleChoices; status < 600; status++ {
		if strings.HasSuffix(message, ": "+http.StatusText(status)) {
			return true
		}
	}
	return false
}

// classify uses a user-provided u.ClassifyError(...) to classify if we can
// retry this error. If none is provided, we fall back to defaultClassification(...).
func classify(logger log.Logger, u *Upstream, err error) (result FailureClassification) {
	result = defaultClassification(err)
	if u.ClassifyError == nil {
		return result
	}
	defer func() {
		// The log has the type of the panic value and leaves out the value,
		// because the hook gets the upstream error.
		if r := recover(); r != nil {
			logger.Warn("ClassifyError panicked", "service", u.Service, "panicType", fmt.Sprintf("%T", r))
			result = FailureClassification{Type: failureConfiguration}
		}
	}()
	result = u.ClassifyError(err, result)
	if result.Type == "" {
		logger.Warn("ClassifyError returned an empty failure type", "service", u.Service)
		result = FailureClassification{Type: failureConfiguration}
	}
	return result
}
