// Copyright 2022 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package client

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"io/ioutil"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"code.forgejo.org/forgejo/actions-proto/ping/v1/pingv1connect"
	"code.forgejo.org/forgejo/actions-proto/runner/v1/runnerv1connect"
	"connectrpc.com/connect"
	log "github.com/sirupsen/logrus"
)

func getHTTPClient(endpoint string, insecure bool, userAgent string) *http.Client {
	baseTransport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
	}

	if strings.HasPrefix(endpoint, "https://") && insecure {
		baseTransport.TLSClientConfig = &tls.Config{
			InsecureSkipVerify: true,
		}
	}

	// Typically all accesses to the Forgejo server will occur in a context with a timeout, like when running a step or
	// an action, but occasionally some actions like closing a `Reporter` will occur in `context.Background` to ensure
	// that transmission of the final logs of an action can progress even when the job is timed out.  In those cases,
	// it's important to have an HTTP-level timeout (which `http.DefaultClient` does not have) so that the processes
	// don't get frozen in the event of irregular network activity.  Overriddable with FORGEJO_CLIENT_TIMEOUT.
	timeout := 60 * time.Second
	env := os.Getenv("FORGEJO_CLIENT_TIMEOUT")
	if env != "" {
		timeoutSeconds, err := strconv.ParseInt(env, 10, 64)
		if err != nil {
			log.Errorf("Failed to parse FORGEJO_CLIENT_TIMEOUT: %v", err)
		} else {
			timeout = time.Duration(timeoutSeconds) * time.Second
		}
	}

	uaTransport := userAgentTransport{
		base:      baseTransport,
		userAgent: userAgent,
	}

	return &http.Client{
		Transport: loggingTransport{base: uaTransport},
		Timeout:   timeout,
	}
}

// New returns a new runner client.
func New(endpoint string, insecure bool, uuid, token, version string, opts ...connect.ClientOption) *HTTPClient {
	baseURL := strings.TrimRight(endpoint, "/") + "/api/actions"
	userAgent := fmt.Sprintf("Forgejo-Runner/%s", strings.TrimSpace(version))
	if strings.HasSuffix(userAgent, "/") { // empty version string
		userAgent = strings.TrimSuffix(userAgent, "/")
	}

	opts = append(opts, connect.WithInterceptors(connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			if uuid != "" {
				req.Header().Set(UUIDHeader, uuid)
			}
			if token != "" {
				req.Header().Set(TokenHeader, token)
			}
			return next(ctx, req)
		}
	})))

	return &HTTPClient{
		PingServiceClient: pingv1connect.NewPingServiceClient(
			getHTTPClient(endpoint, insecure, userAgent),
			baseURL,
			opts...,
		),
		RunnerServiceClient: runnerv1connect.NewRunnerServiceClient(
			getHTTPClient(endpoint, insecure, userAgent),
			baseURL,
			opts...,
		),
		endpoint: endpoint,
		insecure: insecure,
	}
}

func (c *HTTPClient) Address() string {
	return c.endpoint
}

func (c *HTTPClient) Insecure() bool {
	return c.insecure
}

var _ Client = (*HTTPClient)(nil)

// An HTTPClient manages communication with the runner API.
type HTTPClient struct {
	pingv1connect.PingServiceClient
	runnerv1connect.RunnerServiceClient
	endpoint string
	insecure bool
}

// loggingTransport logs unexpected HTML responses so users can see proxy/LB error pages instead of opaque content-type errors.
type loggingTransport struct {
	base http.RoundTripper
}

func (l loggingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := l.base.RoundTrip(req)
	if err != nil {
		return resp, err
	}

	contentType := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.HasPrefix(contentType, "text/html") {
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			log.WithError(readErr).Warnf("failed to read HTML response body from %s", req.URL)
		} else {
			decoded := maybeDecompress(body, resp.Header.Get("Content-Encoding"))
			const maxLogBody = 4096
			msg := string(decoded)
			if len(msg) > maxLogBody {
				msg = msg[:maxLogBody] + "...(truncated)"
			}
			log.Errorf("received HTML response from %s %s (status %d): %s", req.Method, req.URL, resp.StatusCode, msg)
		}
		resp.Body = io.NopCloser(bytes.NewReader(body))
	}

	return resp, nil
}

// userAgentTransport ensures a User-Agent is present before the request is sent.
type userAgentTransport struct {
	base      http.RoundTripper
	userAgent string
}

func (u userAgentTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if u.userAgent != "" {
		req = req.Clone(req.Context())
		req.Header.Set("User-Agent", u.userAgent)
	}
	return u.base.RoundTrip(req)
}

// maybeDecompress tries to decompress gzip/deflate payloads for clearer logging.
func maybeDecompress(body []byte, contentEncoding string) []byte {
	encoding := strings.ToLower(strings.TrimSpace(contentEncoding))
	switch encoding {
	case "gzip":
		gr, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			return body
		}
		defer gr.Close()
		if decoded, err := io.ReadAll(gr); err == nil {
			return decoded
		}
	case "deflate":
		fr := flate.NewReader(bytes.NewReader(body))
		defer fr.Close()
		if decoded, err := io.ReadAll(fr); err == nil {
			return decoded
		}
	default:
		// Try gzip magic bytes even if header is missing
		if len(body) >= 2 && body[0] == 0x1f && body[1] == 0x8b {
			gr, err := gzip.NewReader(bytes.NewReader(body))
			if err == nil {
				defer gr.Close()
				if decoded, err := ioutil.ReadAll(gr); err == nil {
					return decoded
				}
			}
		}
	}
	return body
}
