package server

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// auditRecord is one line of JSON for each tools/call request. The shape
// follows temporal-mcp's audit record.
type auditRecord struct {
	Time time.Time `json:"time"`
	// Caller is the verified issuer#subject, or empty without auth (stdio).
	Caller     string `json:"caller"`
	Server     string `json:"server"`
	Tool       string `json:"tool"`
	Outcome    string `json:"outcome"`
	DurationMS int64  `json:"duration_ms"`
}

// auditMu serializes writes, since servers share one writer.
var auditMu sync.Mutex

// audit writes an audit record for each tools/call request to w once the call
// returns. Outcome is ok, task (the call returned an MCP task), tool_error
// (the tool returned an error result) or error (the request failed).
func audit(server string, w io.Writer, logger *slog.Logger) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			call, ok := req.(*mcp.CallToolRequest)
			if !ok {
				return next(ctx, method, req)
			}
			start := time.Now()
			rec := auditRecord{Time: start.UTC(), Server: server, Tool: call.Params.Name}
			if call.Extra != nil && call.Extra.TokenInfo != nil {
				rec.Caller = call.Extra.TokenInfo.UserID
			}
			res, err := next(ctx, method, req)
			rec.DurationMS = time.Since(start).Milliseconds()
			switch r, isCall := res.(*mcp.CallToolResult); {
			case err != nil:
				rec.Outcome = "error"
			case !isCall:
				rec.Outcome = "task"
			case r.IsError:
				rec.Outcome = "tool_error"
			default:
				rec.Outcome = "ok"
			}
			line, _ := json.Marshal(rec)
			auditMu.Lock()
			_, werr := w.Write(append(line, '\n'))
			auditMu.Unlock()
			if werr != nil {
				logger.ErrorContext(ctx, "cannot write audit record", "error", werr)
			}
			return res, err
		}
	}
}
