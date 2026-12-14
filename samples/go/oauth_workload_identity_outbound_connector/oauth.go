package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

var (
	tokenURL  = flag.String("token-url", "", "OAuth token endpoint")
	clientID  = flag.String("client-id", "", "OAuth client ID")
	scope     = flag.String("scope", "", "requested scopes, space separated (optional)")
	tokenFile = flag.String("token-file", "/var/run/secrets/tokens/mcp-proxy", "file with the projected service account token")
)

// oauthHTTPClient returns an HTTP client that adds an OAuth access token to
// each request. It uses the client credentials grant, because the Worker has
// no user to log in.
//
// The Worker has no secret and no key. It authenticates with its Kubernetes
// service account token, a JWT that the kubelet writes to a file and rotates.
// The authorization server trusts the cluster's token issuer and checks the
// token with the cluster's public keys.
//
// The client caches the access token and gets a new one before it expires.
// It is safe for concurrent use, so all tool calls share it. Tokens do not
// enter Temporal.
func oauthHTTPClient(resource string) (*http.Client, error) {
	if *tokenURL == "" || *clientID == "" {
		return nil, errors.New("-token-url and -client-id are required")
	}
	tokens := oauth2.ReuseTokenSource(nil, &workloadTokenSource{resource: resource})
	return oauth2.NewClient(context.Background(), tokens), nil
}

// workloadTokenSource gets access tokens with the client credentials grant
// and the service account token as the client assertion.
type workloadTokenSource struct {
	resource string
}

// Token reads the service account token and exchanges it for an access token.
// It reads the file on each token request, because the kubelet replaces the
// token before it expires.
func (s *workloadTokenSource) Token() (*oauth2.Token, error) {
	assertion, err := os.ReadFile(*tokenFile)
	if err != nil {
		return nil, err
	}
	config := clientcredentials.Config{
		ClientID: *clientID,
		TokenURL: *tokenURL,
		Scopes:   strings.Fields(*scope),
		// The client ID goes in the form body next to the assertion. There
		// is no client secret.
		AuthStyle: oauth2.AuthStyleInParams,
		EndpointParams: url.Values{
			"client_assertion_type": {"urn:ietf:params:oauth:client-assertion-type:jwt-bearer"},
			"client_assertion":      {strings.TrimSpace(string(assertion))},
			// The resource parameter (RFC 8707) asks for a token for the
			// upstream URL.
			"resource": {s.resource},
		},
	}
	return requestToken(config)
}

// tokenRequestTimeout bounds each request to the token endpoint, so a token
// endpoint that hangs does not block every tool call.
const tokenRequestTimeout = 30 * time.Second

// defaultTokenLifetime applies when the server omits expires_in. Without it,
// the cached token would never be refreshed.
const defaultTokenLifetime = 5 * time.Minute

// requestToken sends the token request and sets an expiry if the server
// gave none.
func requestToken(config clientcredentials.Config) (*oauth2.Token, error) {
	ctx, cancel := context.WithTimeout(context.Background(), tokenRequestTimeout)
	defer cancel()
	token, err := config.Token(ctx)
	if err == nil && token.Expiry.IsZero() {
		token.Expiry = time.Now().Add(defaultTokenLifetime)
	}
	return token, err
}
