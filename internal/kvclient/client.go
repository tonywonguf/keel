// Package kvclient talks to the HTTP admin API of keel-kv pods.
package kvclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Member is one raft member in a status reply.
type Member struct {
	ID      uint64 `json:"id"`
	PeerURL string `json:"peer_url"`
	Learner bool   `json:"learner,omitempty"`
}

// Status is the reply of GET /status.
type Status struct {
	ID      uint64   `json:"id"`
	Leader  uint64   `json:"leader"`
	Term    uint64   `json:"term"`
	Commit  uint64   `json:"commit"`
	Applied uint64   `json:"applied"`
	Members []Member `json:"members"`
	Removed bool     `json:"removed,omitempty"`
}

// Client is the part of the keel-kv API that the operator uses.
// Each call takes the base URL of one pod, for example http://kv-0.kv-peer.ns.svc:8080.
type Client interface {
	Status(ctx context.Context, endpoint string) (*Status, error)
	// AddLearner adds a member without a vote. The cluster gives it a new raft id.
	AddLearner(ctx context.Context, endpoint, peerURL string) error
	// Promote gives a learner its vote.
	Promote(ctx context.Context, endpoint string, id uint64) error
	RemoveMember(ctx context.Context, endpoint string, id uint64) error
	TransferLeader(ctx context.Context, endpoint string, to uint64) error
}

// HTTPClient is the Client that sends real HTTP requests.
type HTTPClient struct {
	HTTP *http.Client
}

// NewHTTPClient returns an HTTPClient with the given request timeout.
func NewHTTPClient(timeout time.Duration) *HTTPClient {
	return &HTTPClient{HTTP: &http.Client{Timeout: timeout}}
}

// Status calls GET /status.
func (c *HTTPClient) Status(ctx context.Context, endpoint string) (*Status, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(endpoint, "/")+"/status", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, statusError("GET /status", resp)
	}
	var st Status
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&st); err != nil {
		return nil, fmt.Errorf("decode /status: %w", err)
	}
	return &st, nil
}

// AddLearner calls POST /members/add.
func (c *HTTPClient) AddLearner(ctx context.Context, endpoint, peerURL string) error {
	return c.post(ctx, endpoint, "/members/add", map[string]any{"peer_url": peerURL, "learner": true})
}

// Promote calls POST /members/promote.
func (c *HTTPClient) Promote(ctx context.Context, endpoint string, id uint64) error {
	return c.post(ctx, endpoint, "/members/promote", map[string]any{"id": id})
}

// RemoveMember calls POST /members/remove.
func (c *HTTPClient) RemoveMember(ctx context.Context, endpoint string, id uint64) error {
	return c.post(ctx, endpoint, "/members/remove", map[string]any{"id": id})
}

// TransferLeader calls POST /leader/transfer.
func (c *HTTPClient) TransferLeader(ctx context.Context, endpoint string, to uint64) error {
	return c.post(ctx, endpoint, "/leader/transfer", map[string]any{"to": to})
}

func (c *HTTPClient) post(ctx context.Context, endpoint, path string, body any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(endpoint, "/")+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return statusError("POST "+path, resp)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	return nil
}

func statusError(op string, resp *http.Response) error {
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return fmt.Errorf("%s: HTTP %d: %s", op, resp.StatusCode, strings.TrimSpace(string(msg)))
}
