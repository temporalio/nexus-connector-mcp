package inbound

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"

	"go.temporal.io/nexus-mcp/inbound/internal/mcpwire"
)

const (
	// regionList has the tool "lookup", whose argument "region" is also the
	// header Mcp-Param-Region.
	regionList = `{"tools":[{"name":"lookup","inputSchema":{"type":"object","properties":{"region":{"type":"string","x-mcp-header":"Region"}}}}]}`
	// zoneList has the same tool with the header Mcp-Param-Zone.
	zoneList = `{"tools":[{"name":"lookup","inputSchema":{"type":"object","properties":{"region":{"type":"string","x-mcp-header":"Zone"}}}}]}`
)

// newHTTPHandler returns a stateless MCP handler for a connector for svcA.
func newHTTPHandler(t *testing.T, opts Options) http.Handler {
	t.Helper()
	opts.Services = []Service{svcA}
	server, err := NewServer(opts)
	require.NoError(t, err)
	return mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return server },
		&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true},
	)
}

// callRegion calls "lookup" with the region "us" and headers. It returns the
// JSON-RPC error code, or 0.
func callRegion(t *testing.T, h http.Handler, headers map[string]string) int64 {
	t.Helper()
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{
		"name":      "lookup",
		"arguments": map[string]any{"region": "us"},
		"_meta": map[string]any{
			mcp.MetaKeyProtocolVersion:    statelessProtocolVersion,
			mcp.MetaKeyClientInfo:         map[string]any{"name": "test-client", "version": "0.0.0"},
			mcp.MetaKeyClientCapabilities: map[string]any{},
		},
	}})
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Mcp-Protocol-Version", statelessProtocolVersion)
	req.Header.Set("Mcp-Method", "tools/call")
	req.Header.Set("Mcp-Name", "lookup")
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	recorder := httptest.NewRecorder()
	h.ServeHTTP(recorder, req)
	var response struct {
		Error struct {
			Code int64 `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response), recorder.Body.String())
	return response.Error.Code
}

func TestParamHeadersFollowTheToolList(t *testing.T) {
	t.Parallel()

	for name, ttl := range map[string]time.Duration{"cache": 0, "no cache": NeverCacheTools} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				fake := newFakeClient()
				fake.toolList = regionList
				h := newHTTPHandler(t, Options{Client: fake, ToolListTTL: ttl})

				// The first call reads the tool list, and is also checked.
				require.EqualValues(t, mcp.CodeHeaderMismatch, callRegion(t, h, map[string]string{"Mcp-Param-Region": "eu"}))
				require.EqualValues(t, mcp.CodeHeaderMismatch, callRegion(t, h, nil))
				require.NotContains(t, fake.startedOperations(), "lookup")
				require.Zero(t, callRegion(t, h, map[string]string{"Mcp-Param-Region": "us"}))

				// The header changes. With the cache, the first call after the TTL is
				// checked against the last list. It starts a read of the list, also
				// if it is rejected. No client sends tools/list.
				fake.set(func() { fake.toolList = zoneList })
				if ttl != NeverCacheTools {
					time.Sleep(DefaultToolListTTL)
					require.EqualValues(t, mcp.CodeHeaderMismatch, callRegion(t, h, map[string]string{"Mcp-Param-Zone": "us"}))
					synctest.Wait()
				}
				require.Zero(t, callRegion(t, h, map[string]string{"Mcp-Param-Zone": "us"}))
				require.EqualValues(t, mcp.CodeHeaderMismatch, callRegion(t, h, map[string]string{"Mcp-Param-Region": "us"}))
			})
		})
	}
}

func TestCheckParamHeaders(t *testing.T) {
	t.Parallel()

	var tool mcp.Tool
	require.NoError(t, json.Unmarshal([]byte(`{"name":"t","inputSchema":{"type":"object","properties":{
		"s":{"type":"string","x-mcp-header":"S"},
		"n":{"type":"integer","x-mcp-header":"N"},
		"b":{"type":"boolean","x-mcp-header":"B"},
		"any":true,
		"o":{"type":"object","properties":{"in":{"type":"string","x-mcp-header":"In"}}}}}}`), &tool))

	for _, test := range []struct {
		name, args string
		headers    http.Header
		ok         bool
	}{
		{"no arguments", `{}`, nil, true},
		{"null", `{"s":null}`, nil, true},
		{"header for no argument", `{}`, http.Header{"Mcp-Param-S": {"a"}}, false},
		{"header for null", `{"s":null}`, http.Header{"Mcp-Param-S": {""}}, false},
		{"argument without a header mapping", `{"any":1}`, nil, true},
		{"string", `{"s":"a b"}`, http.Header{"Mcp-Param-S": {"a b"}}, true},
		{"empty string", `{"s":""}`, http.Header{"Mcp-Param-S": {""}}, true},
		{"empty string without a header", `{"s":""}`, nil, false},
		{"string in another case", `{"s":"a"}`, http.Header{"Mcp-Param-S": {"A"}}, false},
		{"repeated", `{"s":"a"}`, http.Header{"Mcp-Param-S": {"a", "a"}}, false},
		{"Base64", `{"s":"l\u00f6"}`, http.Header{"Mcp-Param-S": {"=?base64?bMO2?="}}, true},
		{"not encoded", `{"s":"l\u00f6"}`, http.Header{"Mcp-Param-S": {"l\u00f6"}}, false},
		{"invalid Base64", `{"s":""}`, http.Header{"Mcp-Param-S": {"=?base64?*?="}}, false},
		{"integer", `{"n":42}`, http.Header{"Mcp-Param-N": {"42"}}, true},
		{"same number", `{"n":42}`, http.Header{"Mcp-Param-N": {"42.0"}}, true},
		{"other number", `{"n":42}`, http.Header{"Mcp-Param-N": {"43"}}, false},
		{"not a number", `{"n":0}`, http.Header{"Mcp-Param-N": {"a"}}, false},
		{"largest integer", `{"n":9007199254740991}`, http.Header{"Mcp-Param-N": {"9007199254740991"}}, true},
		{"integers with the same float64", `{"n":9007199254740993}`, http.Header{"Mcp-Param-N": {"9007199254740992"}}, false},
		{"boolean", `{"b":true}`, http.Header{"Mcp-Param-B": {"true"}}, true},
		{"other boolean", `{"b":true}`, http.Header{"Mcp-Param-B": {"false"}}, false},
		{"object", `{"s":{}}`, http.Header{"Mcp-Param-S": {"{}"}}, false},
		{"nested", `{"o":{"in":"a"}}`, http.Header{"Mcp-Param-In": {"a"}}, true},
		{"other nested", `{"o":{"in":"a"}}`, http.Header{"Mcp-Param-In": {"b"}}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			var args map[string]any
			require.NoError(t, mcpwire.Decode([]byte(test.args), &args))
			check := func(version string) error {
				header := http.Header{"Mcp-Protocol-Version": {version}}
				maps.Copy(header, test.headers)
				return checkParamHeaders(context.WithValue(t.Context(), requestExtraKey{}, &mcp.RequestExtra{Header: header}), &tool, args)
			}
			err := check(statelessProtocolVersion)
			if test.ok {
				require.NoError(t, err)
			} else {
				var rpcErr *jsonrpc.Error
				require.ErrorAs(t, err, &rpcErr)
				require.EqualValues(t, mcp.CodeHeaderMismatch, rpcErr.Code)
			}
			// Older clients do not send the headers, and stdio has none.
			require.NoError(t, check("2025-11-25"))
			require.NoError(t, checkParamHeaders(t.Context(), &tool, args))
		})
	}
}

// TestGoClientSendsParamHeaders calls a tool that the client has not listed. The
// first call has no Mcp-Param-Region header. The SDK client then lists the tools
// and calls again with the header.
func TestGoClientSendsParamHeaders(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	fake.toolList = regionList
	h := newHTTPHandler(t, Options{Client: fake})
	// The client sends one request at a time, and the test reads calls only
	// after CallTool returns.
	var calls []string
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Mcp-Method") == "tools/call" {
			calls = append(calls, r.Header.Get("Mcp-Param-Region"))
		}
		h.ServeHTTP(w, r)
	}))
	defer httpServer.Close()
	mcpClient := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0.0.0"}, nil)
	session, err := mcpClient.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: httpServer.URL}, nil)
	require.NoError(t, err)
	defer func() { _ = session.Close() }()
	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "lookup", Arguments: map[string]any{"region": "us"}})
	require.NoError(t, err)
	require.False(t, result.IsError)
	require.Equal(t, []string{"", "us"}, calls)
}
