package kv

import (
	"bytes"
	"encoding/json"
	"errors"
	"math/rand"
	"net/http"
	"sync"
	"time"
)

// Client talks to a Raftly cluster over HTTP. It finds the leader by itself
// and retries safely: every request carries (ClientID, Seq), so a retried
// write is never applied twice.
type Client struct {
	addrs    []string
	clientID int64
	http     *http.Client

	mu     sync.Mutex
	seq    int64
	leader int
}

// NewClient creates a client for the cluster at the given base URLs,
// e.g. "http://localhost:8081".
func NewClient(addrs []string) *Client {
	return &Client{
		addrs:    addrs,
		clientID: rand.Int63(),
		http:     &http.Client{Timeout: 3 * time.Second},
	}
}

// ErrGaveUp is returned when no node answered in time.
var ErrGaveUp = errors.New("cluster unavailable")

// MaxWait is how long a call keeps retrying before giving up.
var MaxWait = 30 * time.Second

func (c *Client) Get(key string) (string, bool, error) {
	r, err := c.do(Command{Op: OpGet, Key: key})
	return r.Value, r.Found, err
}

func (c *Client) Put(key, value string) error {
	_, err := c.do(Command{Op: OpPut, Key: key, Value: value})
	return err
}

func (c *Client) Append(key, value string) error {
	_, err := c.do(Command{Op: OpAppend, Key: key, Value: value})
	return err
}

func (c *Client) Delete(key string) error {
	_, err := c.do(Command{Op: OpDelete, Key: key})
	return err
}

func (c *Client) do(cmd Command) (Result, error) {
	c.mu.Lock()
	c.seq++
	cmd.ClientID, cmd.Seq = c.clientID, c.seq
	server := c.leader
	c.mu.Unlock()

	body, _ := json.Marshal(cmd)
	deadline := time.Now().Add(MaxWait)
	for time.Now().Before(deadline) {
		resp, err := c.http.Post(c.addrs[server]+"/cmd", "application/json", bytes.NewReader(body))
		if err != nil {
			server = (server + 1) % len(c.addrs)
			time.Sleep(20 * time.Millisecond)
			continue
		}
		var res Result
		var eb errorBody
		switch resp.StatusCode {
		case http.StatusOK, http.StatusNotFound:
			json.NewDecoder(resp.Body).Decode(&res)
			resp.Body.Close()
			c.mu.Lock()
			c.leader = server
			c.mu.Unlock()
			return res, nil
		case http.StatusMisdirectedRequest:
			json.NewDecoder(resp.Body).Decode(&eb)
			resp.Body.Close()
			server = c.indexOf(eb.Leader, server)
		default:
			resp.Body.Close()
			server = (server + 1) % len(c.addrs)
			time.Sleep(20 * time.Millisecond)
		}
	}
	return Result{}, ErrGaveUp
}

// indexOf follows the leader hint, or moves to the next node if there is none.
func (c *Client) indexOf(addr string, current int) int {
	for i, a := range c.addrs {
		if a == addr && i != current {
			return i
		}
	}
	time.Sleep(20 * time.Millisecond)
	return (current + 1) % len(c.addrs)
}
