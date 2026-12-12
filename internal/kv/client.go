package kv

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

// Client is a small Go client for the client API. Tests and the failover
// bench use it.
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// StatusError is a non-success answer from the server.
type StatusError struct {
	Code int
	Body ErrorResp
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("kv: http %d: %s", e.Code, e.Body.Error)
}

// NotApplied reports whether the server said the write did not happen.
func (e *StatusError) NotApplied() bool { return e.Body.Applied != nil && !*e.Body.Applied }

func (c *Client) do(ctx context.Context, method, path string, in, out any, okCodes ...int) (int, error) {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, body)
	if err != nil {
		return 0, err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, err
	}
	for _, code := range append([]int{http.StatusOK}, okCodes...) {
		if resp.StatusCode == code {
			if out != nil {
				if err := json.Unmarshal(b, out); err != nil {
					return resp.StatusCode, err
				}
			}
			return resp.StatusCode, nil
		}
	}
	se := &StatusError{Code: resp.StatusCode}
	_ = json.Unmarshal(b, &se.Body)
	if se.Body.Error == "" {
		se.Body.Error = string(bytes.TrimSpace(b))
	}
	return resp.StatusCode, se
}

func keyPath(key string) string { return "/kv/" + url.PathEscape(key) }

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.do(ctx, http.MethodPut, keyPath(key), putReq{Value: value}, nil)
	return err
}

// Get reads key. A missing key returns ErrNotFound.
func (c *Client) Get(ctx context.Context, key string) (string, error) {
	var out KVResp
	code, err := c.do(ctx, http.MethodGet, keyPath(key), nil, &out)
	if code == http.StatusNotFound {
		return "", ErrNotFound
	}
	return out.Value, err
}

// CAS swaps key from old to newV. It returns whether it swapped and the
// value after the operation.
func (c *Client) CAS(ctx context.Context, key, old, newV string) (bool, string, error) {
	var out CASResp
	_, err := c.do(ctx, http.MethodPost, keyPath(key)+"/cas", casReq{Old: old, New: newV}, &out, http.StatusConflict)
	return out.OK, out.Value, err
}

// Status returns GET /status.
func (c *Client) Status(ctx context.Context) (Status, error) {
	var st Status
	_, err := c.do(ctx, http.MethodGet, "/status", nil, &st)
	return st, err
}

// AddMember calls POST /members/add.
func (c *Client) AddMember(ctx context.Context, id uint64, peerURL string) error {
	_, err := c.do(ctx, http.MethodPost, "/members/add", memberReq{ID: id, PeerURL: peerURL}, nil)
	return err
}

// RemoveMember calls POST /members/remove.
func (c *Client) RemoveMember(ctx context.Context, id uint64) error {
	_, err := c.do(ctx, http.MethodPost, "/members/remove", memberReq{ID: id}, nil)
	return err
}

// TransferLeader calls POST /leader/transfer.
func (c *Client) TransferLeader(ctx context.Context, to uint64) error {
	_, err := c.do(ctx, http.MethodPost, "/leader/transfer", transferReq{To: to}, nil)
	return err
}

// Partition calls POST /admin/partition.
func (c *Client) Partition(ctx context.Context, ids []uint64) error {
	_, err := c.do(ctx, http.MethodPost, "/admin/partition", partitionReq{DropPeers: ids}, nil)
	return err
}

// Heal calls POST /admin/heal.
func (c *Client) Heal(ctx context.Context) error {
	_, err := c.do(ctx, http.MethodPost, "/admin/heal", nil, nil)
	return err
}
