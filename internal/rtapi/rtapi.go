// Package rtapi creates and updates test tickets through RT's REST 2.0 API,
// so RT's own scrips run exactly as they do for real tickets.
package rtapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type Client struct {
	Base  string // e.g. http://127.0.0.1:8084
	Token string
	HTTP  *http.Client
}

// New returns a client for a local RT only: test tickets must never be
// created on a shared or production RT by mistake.
func New(base, token string) (*Client, error) {
	// Accept the forms people copy from RT docs: "token 1-66-…" and a base
	// URL that already ends in /REST/2.0.
	token = strings.TrimSpace(token)
	if len(token) > 6 && strings.EqualFold(token[:6], "token ") {
		token = strings.TrimSpace(token[6:])
	}
	base = strings.TrimSuffix(strings.TrimRight(strings.TrimSpace(base), "/"), "/REST/2.0")
	if token == "" {
		return nil, fmt.Errorf("RT_REST_TOKEN (or RT_TOKEN) is not set in .env (RT web UI → Logged in as → Settings → Auth Tokens)")
	}
	u, err := url.Parse(base)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("RT URL %q is not a valid URL", base)
	}
	if !IsLocalHost(u.Hostname()) {
		return nil, fmt.Errorf("RT URL %q is not local: test tickets are only created on 127.0.0.1 / localhost", base)
	}
	return &Client{Base: strings.TrimRight(base, "/"), Token: token, HTTP: &http.Client{Timeout: 30 * time.Second}}, nil
}

func IsLocalHost(h string) bool {
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

func (c *Client) do(method, path, ctype string, body []byte, out any) error {
	req, err := http.NewRequest(method, c.Base+"/REST/2.0"+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "token "+c.Token)
	req.Header.Set("Accept", "application/json")
	if ctype != "" {
		req.Header.Set("Content-Type", ctype)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		var e struct{ Message string }
		if json.Unmarshal(raw, &e) == nil && e.Message != "" {
			return fmt.Errorf("RT %s %s: %d %s", method, path, resp.StatusCode, e.Message)
		}
		return fmt.Errorf("RT %s %s: %d %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 {
		return json.Unmarshal(raw, out)
	}
	return nil
}

func (c *Client) json(method, path string, in, out any) error {
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	return c.do(method, path, "application/json", b, out)
}

// Ping checks the token by reading the current user.
func (c *Client) Ping() (string, error) {
	var u struct{ Name string }
	err := c.do("GET", "/user", "", nil, &u)
	if err != nil {
		// Older RT 5.0 builds have no /user; fall back to a cheap list call.
		if err2 := c.do("GET", "/queues/all?per_page=1", "", nil, nil); err2 == nil {
			return "", nil
		}
	}
	return u.Name, err
}

// Fields is one create or update: queue, status and custom fields by id.
type Fields struct {
	Queue        string            `json:"Queue,omitempty"`
	Subject      string            `json:"Subject,omitempty"`
	Status       string            `json:"Status,omitempty"`
	CustomFields map[string]string `json:"CustomFields,omitempty"`
}

func (c *Client) Create(f Fields) (int, error) {
	var out struct{ ID json.Number }
	if err := c.json("POST", "/ticket", f, &out); err != nil {
		return 0, err
	}
	id, err := out.ID.Int64()
	if err != nil || id == 0 {
		return 0, fmt.Errorf("RT returned no ticket id")
	}
	return int(id), nil
}

// Update returns RT's messages, e.g. "Status changed from 'new' to 'open'".
func (c *Client) Update(id int, f Fields) ([]string, error) {
	var msgs []string
	err := c.json("PUT", fmt.Sprintf("/ticket/%d", id), f, &msgs)
	return msgs, err
}

func (c *Client) Comment(id int, text string) error {
	return c.do("POST", fmt.Sprintf("/ticket/%d/comment", id), "text/plain", []byte(text), nil)
}

// Rejected returns the messages in which RT refused part of an update. RT's
// REST API reports these with HTTP 200, e.g. "You can't change status from
// 'New' to 'resolved'."
func Rejected(msgs []string) []string {
	var out []string
	for _, m := range msgs {
		l := strings.ToLower(m)
		for _, k := range []string{"you can't", "you cannot", "permission denied", "couldn't", "could not", "not allowed", "invalid", "illegal", "no permission"} {
			if strings.Contains(l, k) {
				out = append(out, m)
				break
			}
		}
	}
	return out
}
