// Package rqlite is a lincheck adapter for a real 3-node rqlite cluster.
//
// It runs rqlited as plain processes, one network namespace per node, and needs
// no Docker. The whole run has to be inside a user and network namespace the
// caller created, for example `unshare -Urnm lincheck -target rqlite`, because
// the adapter makes a bridge and veth pairs and that needs the capabilities a
// private user namespace gives.
//
// Two networks per node:
//
//	cluster  10.9.0.N, rqlite's raft and cluster traffic
//	client   10.8.0.N, where lincheck's clients talk HTTP
//
// A partition downs only the cluster link. The node keeps running and the
// client can still reach it, which is the case where a system that answers
// reads from local state can return stale data.
//
// It speaks rqlite's HTTP API with net/http, no client library, so no library
// retry turns an indeterminate outcome into an apparent success.
package rqlite

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/martin-k-m/lincheck"
)

// Cluster is a 3-node rqlite cluster as a lincheck.Target.
type Cluster struct {
	// Level is the read consistency level sent as ?level=.
	Level string
	// Binary is the rqlited path. Dir holds data and logs.
	Binary, Dir string

	mu    sync.Mutex
	nodes []*node
	http  *http.Client
}

type node struct {
	id      int
	holder  *exec.Cmd // keeps the network namespace alive
	proc    *exec.Cmd
	paused  bool
	cluster string
	client  string
}

// New returns a cluster definition reading at the given level ("linearizable",
// "strong" or "weak"). Nothing starts until Setup. LINCHECK_RQLITED and
// LINCHECK_RQLITE_DIR override the binary path and the working directory.
func New(level string) *Cluster {
	bin := os.Getenv("LINCHECK_RQLITED")
	if bin == "" {
		bin = "rqlited"
	}
	dir := os.Getenv("LINCHECK_RQLITE_DIR")
	if dir == "" {
		dir = filepath.Join(os.TempDir(), "lincheck-rqlite")
	}
	return &Cluster{
		Level:  level,
		Binary: bin,
		Dir:    dir,
		http: &http.Client{Transport: &http.Transport{
			DisableKeepAlives: true,
			DialContext:       (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		}},
	}
}

func (c *Cluster) Name() string {
	return "rqlite (3-node cluster, read level " + c.Level + ", no Docker)"
}

// DocumentedModel is what rqlite's own documentation promises.
func (c *Cluster) DocumentedModel() string {
	base := "rqlite documents (Read Consistency page, docs/API/Read Consistency): "
	switch c.Level {
	case "weak":
		return base + "weak reads (the default) are not linearizable. \"there is a small window of time " +
			"(less than a second by default) during which a node may think it's the Leader, but has actually been " +
			"deposed\" and \"stale data may be returned\". A violation at this level is documented behavior and is " +
			"reported here only as a control."
	case "strong":
		return base + "strong reads go through the Raft log and \"are linearizable\". Writes go through Raft."
	default:
		return base + "linearizable reads \"reflect a state of the system at some point after the read was " +
			"initiated, and each read will at least return the results of the latest committed write\", and the " +
			"docs warn they are not robust if the cluster has read replicas, which this cluster does not."
	}
}

func clusterIP(i int) string { return fmt.Sprintf("10.9.0.%d", i+1) }
func clientIP(i int) string  { return fmt.Sprintf("10.8.0.%d", i+1) }

func sh(ctx context.Context, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(out.String()))
	}
	return nil
}

func (c *Cluster) Setup(ctx context.Context) error {
	_ = c.Teardown(ctx)
	if err := os.MkdirAll(c.Dir, 0o755); err != nil {
		return err
	}
	// Fresh data every schedule. Dir was created by this adapter, and the path
	// is checked before anything under it is removed.
	for i := 0; i < 3; i++ {
		d := filepath.Join(c.Dir, fmt.Sprintf("data%d", i))
		if filepath.Dir(d) != c.Dir || c.Dir == "" || c.Dir == "/" {
			return fmt.Errorf("refusing to remove %q", d)
		}
		if err := os.RemoveAll(d); err != nil {
			return err
		}
	}

	// Two bridges, created once per outer namespace.
	for _, b := range []struct{ name, addr string }{{"brc", "10.9.0.254/24"}, {"brx", "10.8.0.254/24"}} {
		if sh(ctx, "ip", "link", "show", b.name) == nil {
			continue
		}
		for _, a := range [][]string{
			{"link", "add", b.name, "type", "bridge"},
			{"addr", "add", b.addr, "dev", b.name},
			{"link", "set", b.name, "up"},
		} {
			if err := sh(ctx, "ip", a...); err != nil {
				return err
			}
		}
	}
	_ = sh(ctx, "ip", "link", "set", "lo", "up")

	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodes = nil
	for i := 0; i < 3; i++ {
		holder := exec.Command("unshare", "-n", "sleep", "1000000")
		if err := holder.Start(); err != nil {
			return err
		}
		n := &node{id: i, holder: holder, cluster: clusterIP(i), client: clientIP(i)}
		c.nodes = append(c.nodes, n)
		pid := fmt.Sprint(holder.Process.Pid)
		time.Sleep(200 * time.Millisecond)
		for _, nw := range []struct{ br, host, peer, addr string }{
			{"brc", fmt.Sprintf("vc%d", i), fmt.Sprintf("pc%d", i), n.cluster + "/24"},
			{"brx", fmt.Sprintf("vx%d", i), fmt.Sprintf("px%d", i), n.client + "/24"},
		} {
			steps := [][]string{
				{"ip", "link", "add", nw.host, "type", "veth", "peer", "name", nw.peer},
				{"ip", "link", "set", nw.peer, "netns", pid},
				{"ip", "link", "set", nw.host, "master", nw.br},
				{"ip", "link", "set", nw.host, "up"},
				{"nsenter", "-t", pid, "-n", "ip", "addr", "add", nw.addr, "dev", nw.peer},
				{"nsenter", "-t", pid, "-n", "ip", "link", "set", nw.peer, "up"},
			}
			for _, s := range steps {
				if err := sh(ctx, s[0], s[1:]...); err != nil {
					return err
				}
			}
		}
		if err := sh(ctx, "nsenter", "-t", pid, "-n", "ip", "link", "set", "lo", "up"); err != nil {
			return err
		}
	}
	for _, n := range c.nodes {
		if err := c.startLocked(n); err != nil {
			return err
		}
	}

	return waitHealthy(ctx, 90*time.Second, func(ctx context.Context) error {
		// A write through any node that returns success means a leader exists.
		hctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		cl := c.clientFor(0)
		if err := cl.exec(hctx, [][]any{{"CREATE TABLE IF NOT EXISTS kv (k TEXT NOT NULL PRIMARY KEY, v TEXT)"}}); err != nil {
			return err
		}
		return cl.Put(hctx, "__lincheck_health", []byte("ok"))
	})
}

func (c *Cluster) startLocked(n *node) error {
	pid := fmt.Sprint(n.holder.Process.Pid)
	data := filepath.Join(c.Dir, fmt.Sprintf("data%d", n.id))
	if err := os.MkdirAll(data, 0o755); err != nil {
		return err
	}
	logf, err := os.OpenFile(filepath.Join(c.Dir, fmt.Sprintf("node%d.log", n.id)), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	peers := fmt.Sprintf("%s:4002,%s:4002,%s:4002", clusterIP(0), clusterIP(1), clusterIP(2))
	cmd := exec.Command("nsenter", "-t", pid, "-n", c.Binary,
		"-node-id", fmt.Sprintf("node%d", n.id),
		"-http-addr", "0.0.0.0:4001",
		"-http-adv-addr", n.cluster+":4001",
		"-raft-addr", n.cluster+":4002",
		"-raft-adv-addr", n.cluster+":4002",
		"-bootstrap-expect", "3",
		"-join", peers,
		data)
	cmd.Stdout, cmd.Stderr = logf, logf
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return err
	}
	n.proc, n.paused = cmd, false
	go func() { _ = cmd.Wait(); _ = logf.Close() }()
	return nil
}

func (c *Cluster) Teardown(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range c.nodes {
		if n.proc != nil && n.proc.Process != nil {
			_ = syscall.Kill(-n.proc.Process.Pid, syscall.SIGKILL)
		}
		if n.holder != nil && n.holder.Process != nil {
			_ = n.holder.Process.Kill()
			_, _ = n.holder.Process.Wait()
		}
	}
	c.nodes = nil
	// Host-side veth ends vanish with their peers when the holder's namespace
	// goes away. Clean any leftovers by name.
	for i := 0; i < 3; i++ {
		_ = sh(ctx, "ip", "link", "del", fmt.Sprintf("vc%d", i))
		_ = sh(ctx, "ip", "link", "del", fmt.Sprintf("vx%d", i))
	}
	return nil
}

func (c *Cluster) clientFor(i int) *Client {
	return &Client{
		base:  fmt.Sprintf("http://%s:4001", clientIP(i%3)),
		node:  fmt.Sprintf("node%d", i%3),
		level: c.Level,
		http:  c.http,
	}
}

func (c *Cluster) Clients(_ context.Context, n int) ([]lincheck.Client, error) {
	out := make([]lincheck.Client, n)
	for i := range out {
		out[i] = c.clientFor(i)
	}
	return out, nil
}

// Faults returns the fault set. LINCHECK_RQLITE_FAULTS narrows it for a
// targeted run: "pause-leader", "partition-leader" or "leader" (both). These
// find the current leader first and then act on it, which is the case a
// documented stale read needs, because only a leader that is cut off or frozen
// can keep believing it is the leader after another node has taken over.
func (c *Cluster) Faults() []lincheck.Fault {
	switch os.Getenv("LINCHECK_RQLITE_FAULTS") {
	case "pause-leader":
		return []lincheck.Fault{c.pauseLeader()}
	case "partition-leader":
		return []lincheck.Fault{c.partitionLeader()}
	case "leader":
		return []lincheck.Fault{c.pauseLeader(), c.partitionLeader()}
	}
	var out []lincheck.Fault
	for i := 0; i < 3; i++ {
		i := i
		out = append(out,
			lincheck.FuncFault{
				FaultName: fmt.Sprintf("pause(node%d)", i),
				On:        func(context.Context) error { return c.signal(i, syscall.SIGSTOP, true) },
				Off:       func(context.Context) error { return c.signal(i, syscall.SIGCONT, false) },
			},
			lincheck.FuncFault{
				FaultName: fmt.Sprintf("kill(node%d)", i),
				On:        func(context.Context) error { return c.kill(i) },
				Off:       func(context.Context) error { return c.restart(i) },
			},
			lincheck.FuncFault{
				FaultName: fmt.Sprintf("partition(node%d from cluster, clients still reach it)", i),
				On:        func(ctx context.Context) error { return sh(ctx, "ip", "link", "set", fmt.Sprintf("vc%d", i), "down") },
				Off:       func(ctx context.Context) error { return sh(ctx, "ip", "link", "set", fmt.Sprintf("vc%d", i), "up") },
			},
		)
	}
	return out
}

func (c *Cluster) signal(i int, sig syscall.Signal, paused bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.nodes[i]
	if n.proc == nil {
		return fmt.Errorf("node%d not running", i)
	}
	n.paused = paused
	return syscall.Kill(n.proc.Process.Pid, sig)
}

func (c *Cluster) kill(i int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.nodes[i]
	if n.proc == nil {
		return nil
	}
	err := syscall.Kill(-n.proc.Process.Pid, syscall.SIGKILL)
	n.proc = nil
	return err
}

func (c *Cluster) restart(i int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.startLocked(c.nodes[i])
}

func waitHealthy(ctx context.Context, timeout time.Duration, check func(context.Context) error) error {
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		if last = check(ctx); last == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return fmt.Errorf("not healthy within %s: %w", timeout, last)
}

// Client speaks rqlite's HTTP API against one node.
type Client struct {
	base, node, level string
	http              *http.Client
}

func (c *Client) Node() string { return c.node }
func (c *Client) Close() error { return nil }

func isDialFailure(err error) bool {
	s := err.Error()
	return strings.Contains(s, "connection refused") || strings.Contains(s, "no route to host") ||
		strings.Contains(s, "network is unreachable") || strings.Contains(s, "dial tcp")
}

type result struct {
	Error  string  `json:"error"`
	Values [][]any `json:"values"`
}

type response struct {
	Results []result `json:"results"`
	Error   string   `json:"error"`
}

func (c *Client) do(ctx context.Context, path string, q url.Values, stmts [][]any) (*response, error) {
	body, err := json.Marshal(stmts)
	if err != nil {
		return nil, err
	}
	u := c.base + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		// A dial failure means the request never left this machine.
		if isDialFailure(err) {
			return nil, fmt.Errorf("%v: %w", err, lincheck.ErrRejected)
		}
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		s := strings.TrimSpace(string(raw))
		// "leader not found" is refused by the node before anything is
		// forwarded. Every other failure may have reached the leader.
		if strings.Contains(s, "leader not found") {
			return nil, fmt.Errorf("HTTP %d: %s: %w", resp.StatusCode, s, lincheck.ErrRejected)
		}
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, s)
	}
	var out response
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode: %w: %s", err, strings.TrimSpace(string(raw)))
	}
	if out.Error != "" {
		return nil, fmt.Errorf("%s", out.Error)
	}
	return &out, nil
}

func (c *Client) exec(ctx context.Context, stmts [][]any) error {
	out, err := c.do(ctx, "/db/execute", nil, stmts)
	if err != nil {
		return err
	}
	for _, r := range out.Results {
		if r.Error != "" {
			return fmt.Errorf("%s", r.Error)
		}
	}
	return nil
}

func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	return c.exec(ctx, [][]any{{"INSERT OR REPLACE INTO kv(k, v) VALUES(?, ?)", key, hex.EncodeToString(value)}})
}

func (c *Client) Delete(ctx context.Context, key string) error {
	return c.exec(ctx, [][]any{{"DELETE FROM kv WHERE k = ?", key}})
}

// Get reads at the level the cluster was built with. It never sets
// level=none, which would check a guarantee rqlite does not make.
func (c *Client) Get(ctx context.Context, key string) ([]byte, bool, error) {
	q := url.Values{"level": []string{c.level}}
	if c.level == "linearizable" {
		q.Set("linearizable_timeout", "2s")
	}
	out, err := c.do(ctx, "/db/query", q, [][]any{{"SELECT v FROM kv WHERE k = ?", key}})
	if err != nil {
		return nil, false, err
	}
	if len(out.Results) != 1 {
		return nil, false, fmt.Errorf("unexpected result count %d", len(out.Results))
	}
	r := out.Results[0]
	if r.Error != "" {
		return nil, false, fmt.Errorf("%s", r.Error)
	}
	if len(r.Values) == 0 {
		return nil, false, nil
	}
	s, ok := r.Values[0][0].(string)
	if !ok {
		return nil, false, fmt.Errorf("unexpected value type %T", r.Values[0][0])
	}
	v, err := hex.DecodeString(s)
	if err != nil {
		return nil, false, err
	}
	return v, true, nil
}

// findLeader asks each node over the client network which one reports itself
// as the Raft leader. It skips nodes that do not answer within a second.
func (c *Cluster) findLeader(ctx context.Context) (int, error) {
	for i := 0; i < 3; i++ {
		rctx, cancel := context.WithTimeout(ctx, time.Second)
		req, err := http.NewRequestWithContext(rctx, http.MethodGet, fmt.Sprintf("http://%s:4001/status", clientIP(i)), nil)
		if err != nil {
			cancel()
			return -1, err
		}
		resp, err := c.http.Do(req)
		if err != nil {
			cancel()
			continue
		}
		var st struct {
			Store struct {
				Raft struct {
					State string `json:"state"`
				} `json:"raft"`
			} `json:"store"`
		}
		err = json.NewDecoder(resp.Body).Decode(&st)
		resp.Body.Close()
		cancel()
		if err == nil && st.Store.Raft.State == "Leader" {
			return i, nil
		}
	}
	return -1, fmt.Errorf("no node reports itself as leader")
}

type leaderFault struct {
	name    string
	c       *Cluster
	on, off func(ctx context.Context, i int) error
	mu      sync.Mutex
	target  int
}

func (f *leaderFault) Name() string { return f.name }

func (f *leaderFault) Inject(ctx context.Context) error {
	i, err := f.c.findLeader(ctx)
	if err != nil {
		return err
	}
	f.mu.Lock()
	f.target = i
	f.mu.Unlock()
	return f.on(ctx, i)
}

func (f *leaderFault) Recover(ctx context.Context) error {
	f.mu.Lock()
	i := f.target
	f.mu.Unlock()
	return f.off(ctx, i)
}

func (c *Cluster) pauseLeader() lincheck.Fault {
	return &leaderFault{
		name: "pause(current leader)", c: c,
		on:  func(_ context.Context, i int) error { return c.signal(i, syscall.SIGSTOP, true) },
		off: func(_ context.Context, i int) error { return c.signal(i, syscall.SIGCONT, false) },
	}
}

func (c *Cluster) partitionLeader() lincheck.Fault {
	return &leaderFault{
		name: "partition(current leader from cluster, clients still reach it)", c: c,
		on: func(ctx context.Context, i int) error {
			return sh(ctx, "ip", "link", "set", fmt.Sprintf("vc%d", i), "down")
		},
		off: func(ctx context.Context, i int) error {
			return sh(ctx, "ip", "link", "set", fmt.Sprintf("vc%d", i), "up")
		},
	}
}
