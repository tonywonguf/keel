package kv

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Backend is what the client API needs from a node. Node implements it; the
// handler tests use a fake.
type Backend interface {
	Put(ctx context.Context, key, value string) error
	Get(ctx context.Context, key string) (string, error)
	CAS(ctx context.Context, key, old, newV string) (bool, string, error)
	Status() Status
	Ready() bool
	AddMember(ctx context.Context, id uint64, peerURL string) error
	RemoveMember(ctx context.Context, id uint64) error
	TransferLeader(ctx context.Context, to uint64) error
	Partition(ids []uint64)
	Heal()
}

const maxBody = 1 << 20

type putReq struct {
	Value string `json:"value"`
}

type casReq struct {
	Old string `json:"old"`
	New string `json:"new"`
}

// KVResp is the body of GET and PUT /kv/{key}.
type KVResp struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// CASResp is the body of POST /kv/{key}/cas.
type CASResp struct {
	OK    bool   `json:"ok"`
	Value string `json:"value"`
}

// ErrorResp is the body of every error answer. Applied is false only when the
// write is known not to have happened; it is absent when the outcome is unknown.
type ErrorResp struct {
	Error   string `json:"error"`
	Applied *bool  `json:"applied,omitempty"`
}

type memberReq struct {
	ID      uint64 `json:"id"`
	PeerURL string `json:"peer_url"`
}

type transferReq struct {
	To uint64 `json:"to"`
}

type partitionReq struct {
	DropPeers []uint64 `json:"drop_peers"`
}

// NewHandler builds the client API. m may be nil (no metrics).
func NewHandler(b Backend, m *metrics) http.Handler { return newHandler(b, m, nil) }

// newHandler builds the client API. If crash is not nil, POST /admin/crash
// answers 202 and then calls crash (the process exits at once, like a
// SIGKILL). Without crash the route does not exist.
func newHandler(b Backend, m *metrics, crash func()) http.Handler {
	mux := http.NewServeMux()
	if crash != nil {
		mux.HandleFunc("POST /admin/crash", func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, http.StatusAccepted, map[string]bool{"crashing": true})
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			go crash()
		})
	}
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		var req putReq
		if !decode(w, r, &req) {
			return
		}
		key := r.PathValue("key")
		if err := b.Put(r.Context(), key, req.Value); err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, KVResp{Key: key, Value: req.Value})
	})
	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")
		v, err := b.Get(r.Context(), key)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, KVResp{Key: key, Value: v})
	})
	mux.HandleFunc("POST /kv/{key}/cas", func(w http.ResponseWriter, r *http.Request) {
		var req casReq
		if !decode(w, r, &req) {
			return
		}
		ok, cur, err := b.CAS(r.Context(), r.PathValue("key"), req.Old, req.New)
		if err != nil {
			writeErr(w, err)
			return
		}
		code := http.StatusOK
		if !ok {
			code = http.StatusConflict
		}
		writeJSON(w, code, CASResp{OK: ok, Value: cur})
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, b.Status())
	})
	mux.HandleFunc("POST /members/add", func(w http.ResponseWriter, r *http.Request) {
		var req memberReq
		if !decode(w, r, &req) {
			return
		}
		if err := b.AddMember(r.Context(), req.ID, req.PeerURL); err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, b.Status())
	})
	mux.HandleFunc("POST /members/remove", func(w http.ResponseWriter, r *http.Request) {
		var req memberReq
		if !decode(w, r, &req) {
			return
		}
		if err := b.RemoveMember(r.Context(), req.ID); err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, b.Status())
	})
	mux.HandleFunc("POST /leader/transfer", func(w http.ResponseWriter, r *http.Request) {
		var req transferReq
		if !decode(w, r, &req) {
			return
		}
		if err := b.TransferLeader(r.Context(), req.To); err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, b.Status())
	})
	mux.HandleFunc("POST /admin/partition", func(w http.ResponseWriter, r *http.Request) {
		var req partitionReq
		if !decode(w, r, &req) {
			return
		}
		b.Partition(req.DropPeers)
		writeJSON(w, http.StatusOK, b.Status())
	})
	mux.HandleFunc("POST /admin/heal", func(w http.ResponseWriter, r *http.Request) {
		b.Heal()
		writeJSON(w, http.StatusOK, b.Status())
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		if !b.Ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("not ready\n"))
			return
		}
		_, _ = w.Write([]byte("ready\n"))
	})
	if m != nil {
		mux.Handle("GET /metrics", promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{}))
		return countRequests(mux, m)
	}
	return mux
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.code = code
	s.ResponseWriter.WriteHeader(code)
}

func countRequests(mux *http.ServeMux, m *metrics) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		start := time.Now()
		mux.ServeHTTP(rec, r)
		took := time.Since(start)
		route := r.Pattern
		if route == "" {
			// r.Pattern is set on the request the mux sees; recover it.
			_, route = mux.Handler(r)
		}
		if route == "" {
			route = "unmatched"
		}
		m.requests.WithLabelValues(route, strconv.Itoa(rec.code)).Inc()
		m.requestLatency.WithLabelValues(route).Observe(took.Seconds())
	})
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResp{Error: "bad request body: " + err.Error()})
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// errStatus maps a backend error to an HTTP status and whether the write is
// known not to have been applied.
func errStatus(err error) (int, *bool) {
	no := false
	switch {
	case errors.Is(err, ErrNotFound):
		return http.StatusNotFound, nil
	case errors.Is(err, ErrInvalid):
		return http.StatusBadRequest, &no
	case errors.Is(err, ErrDropped):
		return http.StatusServiceUnavailable, &no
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
