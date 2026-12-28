package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	maxBody   = 1 << 20
	maxLimit  = 1000 // pairs of one answer to a range read
	jsonType  = "application/json"
	bytesType = "application/octet-stream" // the body is the value itself
)

type putReq struct {
	Value string `json:"value"`
}

type casReq struct {
	Old string `json:"old"`
	New string `json:"new"`
}

// KVResp is the body of GET and PUT /kv/{key}. JSON has only text, so a value
// that is not text comes in Bytes (base64), and Value is empty.
type KVResp struct {
	Key   string `json:"key"`
	Value string `json:"value"`
	Bytes []byte `json:"bytes,omitempty"`
}

func newKVResp(key string, value []byte) KVResp {
	if utf8.Valid(value) {
		return KVResp{Key: key, Value: string(value)}
	}
	return KVResp{Key: key, Bytes: value}
}

func (r KVResp) value() string {
	if r.Bytes != nil {
		return string(r.Bytes)
	}
	return r.Value
}

// RangeResp is the body of GET /kv. Next is the start of the next page.
type RangeResp struct {
	Pairs []KVResp `json:"pairs"`
	Next  string   `json:"next,omitempty"`
}

// CASResp is the body of POST /kv/{key}/cas.
type CASResp struct {
	OK bool `json:"ok"`
	KVResp
}

// ErrorResp is the body of every error answer. Applied is false only when the
// write is known not to have happened; it is absent when the outcome is unknown.
type ErrorResp struct {
	Error   string `json:"error"`
	Applied *bool  `json:"applied,omitempty"`
}

type memberReq struct {
	ID      uint64 `json:"id"`
	PeerURL string `json:"peer_url,omitempty"`
	Learner bool   `json:"learner,omitempty"`
}

type transferReq struct {
	To uint64 `json:"to"`
}

type partitionReq struct {
	DropPeers []uint64 `json:"drop_peers"`
}

// newHandler builds the client API. If crash is not nil, POST /admin/crash
// answers 202 and then calls crash (the process exits at once, like a
// SIGKILL). Without crash the route does not exist.
func newHandler(n *Node, m *metrics, crash func()) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")
		if r.Header.Get("Content-Type") == bytesType {
			value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
			if err != nil {
				err = fmt.Errorf("%w: %w", ErrInvalid, err)
			} else {
				err = n.Put(key, value)
			}
			if err != nil {
				writeErr(w, err)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		var req putReq
		if !decodeBody(w, r, &req) {
			return
		}
		answer(w, KVResp{Key: key, Value: req.Value}, n.Put(key, []byte(req.Value)))
	})
	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")
		v, err := n.Get(key)
		if err == nil && r.Header.Get("Accept") == bytesType {
			w.Header().Set("Content-Type", bytesType)
			_, _ = w.Write(v)
			return
		}
		answer(w, newKVResp(key, v), err)
	})
	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")
		answer(w, KVResp{Key: key}, n.Delete(key))
	})
	mux.HandleFunc("GET /kv", func(w http.ResponseWriter, r *http.Request) {
		q, limit := r.URL.Query(), maxLimit
		if s := q.Get("limit"); s != "" {
			var err error
			if limit, err = strconv.Atoi(s); err != nil || limit < 1 || limit > maxLimit {
				writeErr(w, fmt.Errorf("%w: limit is 1 to %d", ErrInvalid, maxLimit))
				return
			}
		}
		page, next, err := n.Scan(q.Get("start"), q.Get("end"), limit)
		out := RangeResp{Pairs: []KVResp{}, Next: next}
		for _, p := range page {
			out.Pairs = append(out.Pairs, newKVResp(p.Key, p.Value))
		}
		answer(w, out, err)
	})
	mux.HandleFunc("POST /kv/{key}/cas", func(w http.ResponseWriter, r *http.Request) {
		var req casReq
		if !decodeBody(w, r, &req) {
			return
		}
		key := r.PathValue("key")
		ok, now, err := n.CAS(key, []byte(req.Old), []byte(req.New))
		if err == nil && !ok {
			writeJSON(w, http.StatusConflict, CASResp{false, newKVResp(key, now)})
			return
		}
		answer(w, CASResp{ok, newKVResp(key, now)}, err)
	})

	status := func(w http.ResponseWriter, err error) { answer(w, n.Status(), err) }
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) { status(w, nil) })
	mux.HandleFunc("POST /members/add", func(w http.ResponseWriter, r *http.Request) {
		if req := (memberReq{}); decodeBody(w, r, &req) {
			status(w, n.AddMember(req.ID, req.PeerURL, req.Learner))
		}
	})
	mux.HandleFunc("POST /members/promote", func(w http.ResponseWriter, r *http.Request) {
		if req := (memberReq{}); decodeBody(w, r, &req) {
			status(w, n.Promote(req.ID))
		}
	})
	mux.HandleFunc("POST /members/remove", func(w http.ResponseWriter, r *http.Request) {
		if req := (memberReq{}); decodeBody(w, r, &req) {
			status(w, n.RemoveMember(req.ID))
		}
	})
	mux.HandleFunc("POST /leader/transfer", func(w http.ResponseWriter, r *http.Request) {
		if req := (transferReq{}); decodeBody(w, r, &req) {
			status(w, n.TransferLeader(r.Context(), req.To))
		}
	})
	mux.HandleFunc("POST /admin/partition", func(w http.ResponseWriter, r *http.Request) {
		if req := (partitionReq{}); decodeBody(w, r, &req) {
			n.Partition(req.DropPeers)
			status(w, nil)
		}
	})
	mux.HandleFunc("POST /admin/heal", func(w http.ResponseWriter, r *http.Request) {
		n.Heal()
		status(w, nil)
	})
	if crash != nil {
		mux.HandleFunc("POST /admin/crash", func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, http.StatusAccepted, map[string]bool{"crashing": true})
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			go crash()
		})
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !n.Ready() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "ready\n")
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{}))
	return countRequests(mux, m)
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.code = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

func countRequests(mux *http.ServeMux, m *metrics) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		start := time.Now()
		mux.ServeHTTP(rec, r)
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		m.requests.WithLabelValues(route, strconv.Itoa(rec.code)).Inc()
		m.requestLatency.WithLabelValues(route).Observe(time.Since(start).Seconds())
	})
}

// decodeBody reads a JSON body. The decoder would replace bytes that are not
// text and not say so, thus such a body is an error.
func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err == nil && !utf8.Valid(b) {
		err = errors.New("the body is not UTF-8; send raw bytes with the content type " + bytesType)
	}
	if err == nil {
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.DisallowUnknownFields()
		err = dec.Decode(v)
	}
	if err != nil {
		writeErr(w, fmt.Errorf("%w: request body: %w", ErrInvalid, err))
	}
	return err == nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", jsonType)
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// answer writes v, or the error if there is one.
func answer(w http.ResponseWriter, v any, err error) {
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, v)
}

// errStatus maps an error to an HTTP status, and says if the write is known not
// to have happened.
func errStatus(err error) (int, *bool) {
	switch {
	case errors.Is(err, ErrNotFound):
		return http.StatusNotFound, nil
	case errors.Is(err, ErrInvalid):
		return http.StatusBadRequest, new(false)
	case errors.Is(err, ErrDropped):
		return http.StatusServiceUnavailable, new(false)
	case errors.Is(err, ErrTimeout):
		return http.StatusGatewayTimeout, nil
	case errors.Is(err, ErrStopped):
		return http.StatusServiceUnavailable, nil
	default:
		return http.StatusInternalServerError, nil
	}
}

func writeErr(w http.ResponseWriter, err error) {
	code, applied := errStatus(err)
	writeJSON(w, code, ErrorResp{Error: err.Error(), Applied: applied})
}
