package main

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

var (
	issuer         = flag.String("issuer", "", "OAuth authorization server issuer. It is the audience of the client assertion.")
	tokenURL       = flag.String("token-url", "", "OAuth token endpoint")
	clientID       = flag.String("client-id", "", "OAuth client ID")
	scope          = flag.String("scope", "", "requested scopes, space separated (optional)")
	privateKeyFile = flag.String("private-key", "", "PEM file with the RSA private key that signs client assertions")
	jwksAddr       = flag.String("jwks-addr", ":8081", "listen address of the JWKS endpoint")
)

const (
	// jwksPath is where the Worker serves its public key.
	jwksPath = "/.well-known/jwks.json"
	// assertionLifetime is short, because the assertion is used once.
	assertionLifetime = time.Minute
)

// oauthHTTPClient returns an HTTP client that adds an OAuth access token to
// each request. It uses the client credentials grant, because the Worker has
// no user to log in.
//
// The Worker authenticates with a private key JWT (RFC 7523), not a client
// secret. It signs a short-lived assertion for each token request. The
// authorization server checks the signature with the public key from the
// Worker's JWKS. The private key never leaves the Worker.
//
// oauthHTTPClient also starts the JWKS endpoint. The client caches the token
// and gets a new one before it expires. It is safe for concurrent use, so all
// tool calls share it. Tokens and the private key do not enter Temporal.
func oauthHTTPClient(resource string) (*http.Client, error) {
	if *issuer == "" || *tokenURL == "" || *clientID == "" || *privateKeyFile == "" {
		return nil, errors.New("-issuer, -token-url, -client-id and -private-key are required")
	}
	key, err := loadSigningKey(*privateKeyFile)
	if err != nil {
		return nil, err
	}
	go func() { log.Fatal(serveJWKS(*jwksAddr, key)) }()

	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, nil)
	if err != nil {
		return nil, err
	}
	tokens := oauth2.ReuseTokenSource(nil, &assertionTokenSource{signer: signer, resource: resource})
	return oauth2.NewClient(context.Background(), tokens), nil
}

// assertionTokenSource gets access tokens with the client credentials grant
// and a private key JWT.
type assertionTokenSource struct {
	signer   jose.Signer
	resource string
}

// Token signs a new client assertion and exchanges it for an access token.
// Each token request needs a new assertion, because each one is short-lived
// and has a unique ID (jti) that the server can reject on reuse.
func (s *assertionTokenSource) Token() (*oauth2.Token, error) {
	now := time.Now()
	assertion, err := jwt.Signed(s.signer).Claims(jwt.Claims{
		Issuer:   *clientID,
		Subject:  *clientID,
		Audience: jwt.Audience{*issuer},
		ID:       rand.Text(),
		IssuedAt: jwt.NewNumericDate(now),
		Expiry:   jwt.NewNumericDate(now.Add(assertionLifetime)),
	}).Serialize()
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
			"client_assertion":      {assertion},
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

// loadSigningKey reads an RSA private key in PKCS #8 PEM, as written by
// openssl genpkey. Its key ID is the RFC 7638 thumbprint of the public key, so
// the ID changes when the key changes.
func loadSigningKey(path string) (jose.JSONWebKey, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return jose.JSONWebKey{}, err
	}
	block, _ := pem.Decode(data)
	if block == nil {
		return jose.JSONWebKey{}, errors.New("private key file has no PEM block")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return jose.JSONWebKey{}, err
	}
	rsaKey, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return jose.JSONWebKey{}, errors.New("private key is not an RSA key")
	}
	key := jose.JSONWebKey{Key: rsaKey, Algorithm: string(jose.RS256), Use: "sig"}
	public := key.Public()
	thumbprint, err := public.Thumbprint(crypto.SHA256)
	if err != nil {
		return jose.JSONWebKey{}, err
	}
	key.KeyID = base64.RawURLEncoding.EncodeToString(thumbprint)
	return key, nil
}

// serveJWKS serves the public key as a JSON Web Key Set (RFC 7517). Register
// its URL as the client's jwks_uri in the authorization server. The signer
// puts the key ID in each assertion header, so the server picks the matching
// key.
func serveJWKS(addr string, key jose.JSONWebKey) error {
	body, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{key.Public()}})
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+jwksPath, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})
	// The server is plain HTTP. Put TLS in front of it, because the
	// authorization server fetches the JWKS over HTTPS.
	server := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	return server.ListenAndServe()
}
