package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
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
	return fmt.Sprintf("store: http %d: %s", e.Code, e.Body.Error)
}

// NotApplied reports whether the server said the write did not happen.
func (e *StatusError) NotApplied() bool { return e.Body.Applied != nil && !*e.Body.Applied }

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", jsonType)
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	_, cas := out.(*CASResp)
	switch code := resp.StatusCode; {
	case code == http.StatusNotFound:
		return ErrNotFound
	case code == http.StatusOK && out == nil:
		return nil
	case code == http.StatusOK, code == http.StatusConflict && cas: // it did not swap
		return json.Unmarshal(b, out)
	}
	se := &StatusError{Code: resp.StatusCode}
	if json.Unmarshal(b, &se.Body) != nil || se.Body.Error == "" {
		se.Body.Error = string(bytes.TrimSpace(b))
	}
	return se
}

func keyPath(key string) string { return "/kv/" + url.PathEscape(key) }

// Put sets key to value, which must be text.
func (c *Client) Put(ctx context.Context, key, value string) error {
	return c.do(ctx, http.MethodPut, keyPath(key), putReq{Value: value}, nil)
}

// Get reads key. A missing key returns ErrNotFound.
func (c *Client) Get(ctx context.Context, key string) (string, error) {
	var out KVResp
	err := c.do(ctx, http.MethodGet, keyPath(key), nil, &out)
	return out.value(), err
}

// Delete removes key. A key that is not there is no error.
func (c *Client) Delete(ctx context.Context, key string) error {
	return c.do(ctx, http.MethodDelete, keyPath(key), nil, nil)
}

// CAS swaps key from old to newV. It returns whether it swapped and the
// value after the operation.
func (c *Client) CAS(ctx context.Context, key, old, newV string) (bool, string, error) {
	var out CASResp
	err := c.do(ctx, http.MethodPost, keyPath(key)+"/cas", casReq{Old: old, New: newV}, &out)
	return out.OK, out.value(), err
}

// Range returns one page of the keys from start on and before end (empty: no
// end), and the start of the next page (empty: this was the last one).
func (c *Client) Range(ctx context.Context, start, end string, limit int) (pairs [][2]string, next string, err error) {
	q := url.Values{"start": {start}, "end": {end}, "limit": {strconv.Itoa(limit)}}
	var out RangeResp
	err = c.do(ctx, http.MethodGet, "/kv?"+q.Encode(), nil, &out)
	for _, p := range out.Pairs {
		pairs = append(pairs, [2]string{p.Key, p.value()})
	}
	return pairs, out.Next, err
}

// Status returns GET /status.
func (c *Client) Status(ctx context.Context) (st Status, err error) {
	err = c.do(ctx, http.MethodGet, "/status", nil, &st)
	return st, err
}

// AddMember calls POST /members/add.
func (c *Client) AddMember(ctx context.Context, id uint64, peerURL string, learner bool) error {
	return c.do(ctx, http.MethodPost, "/members/add", memberReq{ID: id, PeerURL: peerURL, Learner: learner}, nil)
}

// Promote calls POST /members/promote.
func (c *Client) Promote(ctx context.Context, id uint64) error {
	return c.do(ctx, http.MethodPost, "/members/promote", memberReq{ID: id}, nil)
}

// RemoveMember calls POST /members/remove.
func (c *Client) RemoveMember(ctx context.Context, id uint64) error {
	return c.do(ctx, http.MethodPost, "/members/remove", memberReq{ID: id}, nil)
}

// TransferLeader calls POST /leader/transfer.
func (c *Client) TransferLeader(ctx context.Context, to uint64) error {
	return c.do(ctx, http.MethodPost, "/leader/transfer", transferReq{To: to}, nil)
}

// Partition calls POST /admin/partition.
func (c *Client) Partition(ctx context.Context, ids []uint64) error {
	return c.do(ctx, http.MethodPost, "/admin/partition", partitionReq{DropPeers: ids}, nil)
}

// Heal calls POST /admin/heal.
func (c *Client) Heal(ctx context.Context) error {
	return c.do(ctx, http.MethodPost, "/admin/heal", nil, nil)
}
