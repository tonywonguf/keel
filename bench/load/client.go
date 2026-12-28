package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// kvClient is one closed-loop client.
type kvClient interface {
	put(ctx context.Context, key, value string) error
	// get is a linearizable read. A missing key is not an error.
	get(ctx context.Context, key string) error
}

// pool holds the connections of all clients of one point.
type pool struct {
	keel []*keelClient
	etcd []*clientv3.Client
}

// dial opens the connections for n clients, spread over all members.
func dial(system string, urls []string, n int) (*pool, error) { return dialConns(system, urls, n, 0) }

func dialConns(system string, urls []string, n, conns int) (*pool, error) {
	p := &pool{}
	if system == "keel" {
		for i := range n {
			p.keel = append(p.keel, &keelClient{
				base: urls[i%len(urls)] + "/kv/",
				http: &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 1}},
			})
		}
		return p, nil
	}
	if conns == 0 {
		conns = max(min(n, len(urls)), n/4)
	}
	for i := range conns {
		c, err := clientv3.New(clientv3.Config{
			Endpoints:   urls[i%len(urls) : i%len(urls)+1],
			DialTimeout: 5 * time.Second,
			Logger:      zap.NewNop(),
		})
		if err != nil {
			p.close()
			return nil, err
		}
		p.etcd = append(p.etcd, c)
	}
	return p, nil
}

func (p *pool) client(i int) kvClient {
	if p.keel != nil {
		return p.keel[i%len(p.keel)]
	}
	return etcdClient{p.etcd[i%len(p.etcd)]}
}

func (p *pool) close() {
	for _, c := range p.keel {
		c.http.CloseIdleConnections()
	}
	for _, c := range p.etcd {
		_ = c.Close()
	}
}

type etcdClient struct{ c *clientv3.Client }

func (e etcdClient) put(ctx context.Context, key, value string) error {
	_, err := e.c.Put(ctx, key, value)
	return err
}

func (e etcdClient) get(ctx context.Context, key string) error {
	_, err := e.c.Get(ctx, key)
	return err
}

type keelClient struct {
	base string
	http *http.Client
}

func (k *keelClient) put(ctx context.Context, key, value string) error {
	b, err := json.Marshal(map[string]string{"value": value})
	if err != nil {
		return err
	}
	return k.do(ctx, http.MethodPut, key, b)
}

func (k *keelClient) get(ctx context.Context, key string) error {
	return k.do(ctx, http.MethodGet, key, nil)
}

func (k *keelClient) do(ctx context.Context, method, key string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, method, k.base+key, bytes.NewReader(body))
	if err != nil {
		return err
	}
	resp, err := k.http.Do(req)
	if err != nil {
		return err
	}
	b, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusOK || method == http.MethodGet && resp.StatusCode == http.StatusNotFound {
		return nil
	}
	return fmt.Errorf("http %d: %s", resp.StatusCode, bytes.TrimSpace(b))
}

// leaderFirst returns the URLs in the same ring order, but starting with the
// leader. So the single client of a point with one client always talks to the
// leader, and more clients are spread evenly.
func leaderFirst(ctx context.Context, system string, urls []string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for i, u := range urls {
		lead, err := isLeader(ctx, system, u)
		if err != nil {
			return nil, err
		}
		if lead {
			return append(append([]string{}, urls[i:]...), urls[:i]...), nil
		}
	}
	return nil, errors.New("no member says that it leads")
}

func isLeader(ctx context.Context, system, url string) (bool, error) {
	if system == "etcd" {
		p, err := dial(system, []string{url}, 1)
		if err != nil {
			return false, err
		}
		defer p.close()
		st, err := p.etcd[0].Status(ctx, url)
		if err != nil {
			return false, err
		}
		return st.Leader == st.Header.MemberId, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/status", nil)
	if err != nil {
		return false, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	var st struct{ ID, Leader uint64 }
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return false, err
	}
	return st.ID != 0 && st.ID == st.Leader, nil
}
