// Package config loads and checks the connector's YAML config.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Config is the connector config file.
type Config struct {
	Temporal      Temporal      `yaml:"temporal"`
	Listen        Listen        `yaml:"listen"`
	Auth          Auth          `yaml:"auth"`
	Servers       []Server      `yaml:"servers"`
	Authorization Authorization `yaml:"authorization"`
}

// Temporal configures the Temporal client.
type Temporal struct {
	// Profile is the envconfig profile. Empty uses TEMPORAL_PROFILE, then "default".
	Profile string `yaml:"profile"`
	// Codec, if set, encodes and decodes payloads with a remote codec server.
	Codec *Codec `yaml:"codec"`
}

// Codec is a remote codec server.
type Codec struct {
	Endpoint string `yaml:"endpoint"`
	Auth     struct {
		// BearerTokenEnv names the environment variable that holds the bearer token.
		BearerTokenEnv string `yaml:"bearer_token_env"`
	} `yaml:"auth"`
}

// Listen configures the HTTP server.
type Listen struct {
	Address string `yaml:"address"`
	// PublicURL is the origin clients reach the connector at. Server name is
	// served at PublicURL/mcp/name.
	PublicURL string `yaml:"public_url"`
}

// Auth configures token checks. The config file sets Issuer, Audience and
// RequiredScopes. The connector sets Resource and ScopesSupported for each
// server. The internal/identity package, copied from temporal-mcp, reads it.
type Auth struct {
	// Resource is the URL at which clients reach this server's MCP endpoint.
	Resource string `yaml:"-"`
	// Issuer is the exact iss claim of the identity provider's tokens.
	Issuer string `yaml:"issuer"`
	// Audience must identify this server's API, never the client app, whose ID tokens carry the client's aud.
	Audience string `yaml:"audience"`
	// RequiredScopes are the scopes every access token must have in its scope or scp claim.
	RequiredScopes []string `yaml:"required_scopes"`
	// ScopesSupported are the scopes advertised to clients; RequiredScopes if empty. They do not grant or deny access.
	ScopesSupported []string `yaml:"-"`
	// AuthorizationServer is the authorization server advertised to clients; Issuer if empty.
	AuthorizationServer string `yaml:"-"`
}

// Server is one MCP server, served at /mcp/{Name}, for one Nexus service.
type Server struct {
	Name     string `yaml:"name"`
	Endpoint string `yaml:"endpoint"`
	Service  string `yaml:"service"`
}

// Authorization maps token scopes to the servers a caller may use.
type Authorization struct {
	Rules []Rule `yaml:"rules"`
}

// Rule lets a caller whose token has Scope use Servers.
type Rule struct {
	Scope   string   `yaml:"scope"`
	Servers []string `yaml:"servers"`
}

// serverName keeps names safe as a URL path segment.
var serverName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

// Load reads and checks the config at path. With stdio, the connector serves
// no HTTP and checks no tokens, so listen, auth and authorization are not
// checked.
func Load(path string, stdio bool) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	var c Config
	if err := dec.Decode(&c); errors.Is(err, io.EOF) {
		return nil, errors.New("config is empty")
	} else if err != nil {
		return nil, err
	}
	if err := c.check(stdio); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) check(stdio bool) error {
	if codec := c.Temporal.Codec; codec != nil {
		if err := checkURL("temporal.codec.endpoint", codec.Endpoint); err != nil {
			return err
		}
		if env := codec.Auth.BearerTokenEnv; env != "" && os.Getenv(env) == "" {
			return fmt.Errorf("temporal.codec.auth.bearer_token_env: environment variable %s is not set", env)
		}
	}
	if len(c.Servers) == 0 {
		return errors.New("servers: at least one server is required")
	}
	names := map[string]bool{}
	for i, s := range c.Servers {
		switch {
		case !serverName.MatchString(s.Name):
			return fmt.Errorf("servers[%d].name: %q must be 1-63 characters of a-z, 0-9, _ and -, starting with a letter or digit", i, s.Name)
		case names[s.Name]:
			return fmt.Errorf("servers[%d].name: %q is used more than once", i, s.Name)
		case s.Endpoint == "":
			return fmt.Errorf("servers[%d].endpoint is required", i)
		case s.Service == "":
			return fmt.Errorf("servers[%d].service is required", i)
		}
		names[s.Name] = true
	}
	if stdio {
		return nil
	}

	if c.Listen.Address == "" {
		return errors.New("listen.address is required")
	}
	if err := checkURL("listen.public_url", c.Listen.PublicURL); err != nil {
		return err
	}
	if u, _ := url.Parse(c.Listen.PublicURL); strings.TrimSuffix(u.Path, "/") != "" || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("listen.public_url must have no path, query or fragment: servers are served at /mcp/{name}")
	}
	c.Listen.PublicURL = strings.TrimSuffix(c.Listen.PublicURL, "/")
	if err := checkURL("auth.issuer", c.Auth.Issuer); err != nil {
		return err
	}
	if c.Auth.Audience == "" {
		return errors.New("auth.audience is required")
	}
	if slices.Contains(c.Auth.RequiredScopes, "") {
		return errors.New("auth.required_scopes has an empty scope")
	}
	if len(c.Authorization.Rules) == 0 {
		return errors.New("authorization.rules: at least one rule is required, since a caller that matches no rule has no access")
	}
	for i, r := range c.Authorization.Rules {
		if r.Scope == "" || strings.ContainsAny(r.Scope, " \t\n") {
			return fmt.Errorf("authorization.rules[%d].scope: %q must be one scope", i, r.Scope)
		}
		if len(r.Servers) == 0 {
			return fmt.Errorf("authorization.rules[%d].servers: at least one server is required", i)
		}
		for _, name := range r.Servers {
			if !names[name] {
				return fmt.Errorf("authorization.rules[%d].servers: %q is not in servers", i, name)
			}
		}
	}
	return nil
}

// checkURL requires an absolute https URL, or http for a loopback host, so
// that tokens and payloads never cross the network in the clear.
func checkURL(field, raw string) error {
	if raw == "" {
		return fmt.Errorf("%s is required", field)
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil {
		return fmt.Errorf("%s: %q must be an absolute URL with a host and no user info", field, raw)
	}
	if u.Scheme != "https" && (u.Scheme != "http" || !LoopbackHost(u.Hostname())) {
		return fmt.Errorf("%s: %q must use https (http only for localhost)", field, raw)
	}
	return nil
}

// LoopbackHost reports whether host is localhost or a loopback IP address.
// Copied from temporal-mcp's internal/config, for internal/identity.
func LoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.IsLoopback()
}
