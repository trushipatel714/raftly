package kv

import (
	"encoding/json"
	"errors"
	"io"
	"math/rand"
	"net/http"
	"strings"
)

// HTTPHandler is the public API of a node.
//
//	GET    /kv/{key}             read a key
//	PUT    /kv/{key}  (body)     set a key
//	DELETE /kv/{key}             delete a key
//	POST   /cmd       (JSON)     full Command with client_id/seq (used by the Go client)
//	GET    /status               this node's Raft status
//
// If this node isn't the leader it answers 421 with the leader's address.
type HTTPHandler struct {
	Server *Server
	// APIAddrs[i] is the public URL of node i, used to point clients to the leader.
	APIAddrs []string
}

type errorBody struct {
	Error  string `json:"error"`
	Leader string `json:"leader,omitempty"`
}

func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/status":
		st := h.Server.Raft().Status()
		st.ID++ // show node numbers starting at 1, matching the -id flag
		if st.LeaderID >= 0 {
			st.LeaderID++
		}
		writeJSON(w, http.StatusOK, st)
	case r.URL.Path == "/cmd" && r.Method == http.MethodPost:
		var cmd Command
		if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
			writeJSON(w, http.StatusBadRequest, errorBody{Error: err.Error()})
			return
		}
		h.run(w, cmd)
	case strings.HasPrefix(r.URL.Path, "/kv/"):
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		if key == "" {
			writeJSON(w, http.StatusBadRequest, errorBody{Error: "missing key"})
			return
		}
		// One-off requests from curl get a random client id.
		cmd := Command{Key: key, ClientID: rand.Int63(), Seq: 1}
		switch r.Method {
		case http.MethodGet:
			cmd.Op = OpGet
		case http.MethodPut, http.MethodPost:
			body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			cmd.Op, cmd.Value = OpPut, string(body)
		case http.MethodDelete:
			cmd.Op = OpDelete
		default:
			writeJSON(w, http.StatusMethodNotAllowed, errorBody{Error: "method not allowed"})
			return
		}
		h.run(w, cmd)
	default:
		writeJSON(w, http.StatusNotFound, errorBody{Error: "not found"})
	}
}

func (h *HTTPHandler) run(w http.ResponseWriter, cmd Command) {
	res, err := h.Server.Do(cmd)
	switch {
	case err == nil:
		if cmd.Op == OpGet && !res.Found {
			writeJSON(w, http.StatusNotFound, res)
			return
		}
		writeJSON(w, http.StatusOK, res)
	case errors.Is(err, ErrWrongLeader):
		body := errorBody{Error: err.Error()}
		if l := h.Server.Raft().LeaderID(); l >= 0 && l < len(h.APIAddrs) {
			body.Leader = h.APIAddrs[l]
		}
		writeJSON(w, http.StatusMisdirectedRequest, body)
	case errors.Is(err, ErrTimeout):
		writeJSON(w, http.StatusServiceUnavailable, errorBody{Error: err.Error()})
	default:
		writeJSON(w, http.StatusBadRequest, errorBody{Error: err.Error()})
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}
