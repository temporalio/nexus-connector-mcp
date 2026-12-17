// nexus-mcp-inbound runs the inbound MCP connector for Nexus from a YAML
// config. It serves each configured Nexus service as an MCP server at
// /mcp/{name}, behind OAuth bearer-token checks and scope-to-server rules.
//
//	nexus-mcp-inbound --config connector.yaml
//	nexus-mcp-inbound --config connector.yaml --stdio --server tickets
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/envconfig"
	"go.temporal.io/sdk/converter"
	tlog "go.temporal.io/sdk/log"

	"github.com/temporalio/nexus-connector-mcp/inbound-connector/internal/config"
	"github.com/temporalio/nexus-connector-mcp/inbound-connector/internal/server"
)

const name = "nexus-mcp-inbound"

var version = "dev"

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", name, err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(stderr)
	configPath := flags.String("config", "", "path to the YAML config file (required)")
	stdio := flags.Bool("stdio", false, "serve one server over stdin and stdout, without auth, for local testing")
	serverName := flags.String("server", "", "with --stdio, the server to serve; optional when the config has one server")
	printVersion := flags.Bool("version", false, "print the version and exit")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *printVersion {
		_, err := fmt.Fprintln(stdout, name, version)
		return err
	}
	if *configPath == "" {
		return errors.New("--config is required")
	}
	if *serverName != "" && !*stdio {
		return errors.New("--server needs --stdio")
	}
	cfg, err := config.Load(*configPath, *stdio)
	if err != nil {
		return fmt.Errorf("invalid config %s: %w", *configPath, err)
	}

	logger := slog.New(slog.NewJSONHandler(stderr, nil))
	c, err := dialTemporal(cfg.Temporal, logger)
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *stdio {
		// stdout carries only MCP messages, so audit records go to stderr.
		s, err := stdioServer(cfg, *serverName)
		if err != nil {
			return err
		}
		mcpServer, err := server.NewMCPServer(c, s, stderr, logger)
		if err != nil {
			return err
		}
		return mcpServer.Run(ctx, &mcp.StdioTransport{})
	}

	servers := map[string]*mcp.Server{}
	for _, s := range cfg.Servers {
		if servers[s.Name], err = server.NewMCPServer(c, s, stdout, logger); err != nil {
			return err
		}
	}
	srv := &http.Server{
		Addr:              cfg.Listen.Address,
		Handler:           server.NewHandler(cfg, servers, logger),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	served := make(chan error, 1)
	go func() { served <- srv.ListenAndServe() }()
	logger.Info("listening", "address", cfg.Listen.Address, "public_url", cfg.Listen.PublicURL)
	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	stop() // A second signal stops the process at once.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}

// dialTemporal connects to Temporal with the envconfig profile, adding the
// remote codec when one is configured.
func dialTemporal(t config.Temporal, logger *slog.Logger) (client.Client, error) {
	opts, err := envconfig.LoadClientOptions(envconfig.LoadClientOptionsRequest{ConfigFileProfile: t.Profile})
	if err != nil {
		return nil, fmt.Errorf("loading Temporal client config: %w", err)
	}
	opts.Logger = tlog.NewStructuredLogger(logger)
	if t.Codec != nil {
		token := os.Getenv(t.Codec.Auth.BearerTokenEnv)
		codec := converter.NewRemotePayloadCodec(converter.RemotePayloadCodecOptions{
			Endpoint: t.Codec.Endpoint,
			Client:   http.Client{Timeout: 30 * time.Second},
			ModifyRequest: func(r *http.Request) error {
				if token != "" {
					r.Header.Set("Authorization", "Bearer "+token)
				}
				return nil
			},
		})
		opts.DataConverter = converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), codec)
	}
	c, err := client.Dial(opts)
	if err != nil {
		return nil, fmt.Errorf("connecting to Temporal: %w", err)
	}
	return c, nil
}

// stdioServer returns the server named name, or the only server when name is empty.
func stdioServer(cfg *config.Config, name string) (config.Server, error) {
	if name == "" {
		if len(cfg.Servers) != 1 {
			return config.Server{}, errors.New("--server is required when the config has more than one server")
		}
		return cfg.Servers[0], nil
	}
	for _, s := range cfg.Servers {
		if s.Name == name {
			return s, nil
		}
	}
	return config.Server{}, fmt.Errorf("--server: %q is not in the config", name)
}
