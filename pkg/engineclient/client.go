// Package engineclient communicates with the Blood ichor-engine daemon over a
// local Unix domain socket or via a node agent HTTP bridge (with named pool routing).
package engineclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

type PoolInfo struct {
	Node             string `json:"node"`
	Pool             string `json:"pool,omitempty"`
	PoolMode         uint8  `json:"pool_mode"`
	ExtentSize       uint64 `json:"extent_size"`
	CapacityBytes    uint64 `json:"capacity_bytes"`
	AvailableBytes   uint64 `json:"available_bytes"`
	LogicalBytes     uint64 `json:"logical_bytes"`
	PhysicalBytes    uint64 `json:"physical_bytes"`
	VolumeCount      uint64 `json:"volume_count"`
	SnapshotCount    uint64 `json:"snapshot_count"`
	SegmentCount     uint64 `json:"segment_count"`
	ReadsTotal       uint64 `json:"reads_total"`
	WritesTotal      uint64 `json:"writes_total"`
	FlushesTotal     uint64 `json:"flushes_total"`
	DiscardsTotal    uint64 `json:"discards_total"`
	ChecksumErrors   uint64 `json:"checksum_errors"`
	BitrotHeals      uint64 `json:"bitrot_heals"`
	ScrubsTotal      uint64 `json:"scrubs_total"`
	GcRuns           uint64 `json:"gc_runs"`
	GcReclaimedBytes uint64 `json:"gc_reclaimed_bytes"`
	WalTornRecovered uint64 `json:"wal_torn_recovered"`
	ReplLagExtents   uint64 `json:"repl_lag_extents"`
	ReplLagMs        uint64 `json:"repl_lag_ms"`
	ReplBytesSent    uint64 `json:"repl_bytes_sent"`
	ReplErrors       uint64 `json:"repl_errors"`
	UblkActive       uint64 `json:"ublk_active"`
	UblkRecoveries   uint64 `json:"ublk_recoveries"`
}

type VolumeInfo struct {
	ID            string `json:"id"`
	SizeBytes     uint64 `json:"size_bytes"`
	Epoch         uint64 `json:"epoch"`
	ReplMode      string `json:"repl_mode"`
	Compression   bool   `json:"compression"`
	Encrypted     bool   `json:"encrypted,omitempty"`
	Extents       uint64 `json:"extents"`
	LogicalBytes  uint64 `json:"logical_bytes"`
	PhysicalBytes uint64 `json:"physical_bytes"`
	DevicePath    string `json:"device_path"`
	RemoteHost    string `json:"remote_host,omitempty"`
	RemotePort    uint16 `json:"remote_port,omitempty"`
}

type SnapshotInfo struct {
	ID           string `json:"id"`
	SourceVolume string `json:"source_volume"`
	SizeBytes    uint64 `json:"size_bytes"`
	CreatedAt    uint64 `json:"created_at"`
}

type AttachResult struct {
	VolumeID   string `json:"volume_id"`
	DevID      uint32 `json:"dev_id"`
	DevicePath string `json:"device_path"`
	Recovered  bool   `json:"recovered"`
}

type ScrubResult struct {
	ExtentsChecked uint64 `json:"extents_checked"`
	BytesChecked   uint64 `json:"bytes_checked"`
	ErrorsFound    uint64 `json:"errors_found"`
}

type GcResult struct {
	SegmentsCompacted uint64 `json:"segments_compacted"`
	ExtentsRelocated  uint64 `json:"extents_relocated"`
	BytesReclaimed    uint64 `json:"bytes_reclaimed"`
}

type ResyncResult struct {
	ExtentsRebuilt uint64 `json:"extents_rebuilt"`
	BytesSent      uint64 `json:"bytes_sent"`
}

type LocalizeResult struct {
	VolumeID     string `json:"volume_id"`
	Localized    bool   `json:"localized"`
	AlreadyLocal bool   `json:"already_local"`
	DeltaExtents uint64 `json:"delta_extents"`
}

type PingResult struct {
	Node          string `json:"node"`
	UblkAvailable bool   `json:"ublk_available"`
}

type rpcEnvelope struct {
	OK    bool            `json:"ok"`
	Code  string          `json:"code"`
	Error string          `json:"error"`
	Data  json.RawMessage `json:"data"`
}

// EngineError preserves machine-readable error codes from ichor-engine.
type EngineError struct {
	Code    string
	Message string
}

func (e *EngineError) Error() string {
	return fmt.Sprintf("ichor-engine [%s]: %s", e.Code, e.Message)
}

func IsCode(err error, code string) bool {
	var ee *EngineError
	if errors.As(err, &ee) {
		return ee.Code == code
	}
	return false
}

const defaultFastTimeout = 30 * time.Second

func isLongOp(op string) bool {
	switch op {
	case "resync_peer", "hydrate_volume", "drain_volume", "scrub", "gc":
		return true
	default:
		return false
	}
}

func newHTTPTransport() *http.Transport {
	dialer := &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		tr := base.Clone()
		tr.DialContext = dialer.DialContext
		return tr
	}
	return &http.Transport{DialContext: dialer.DialContext}
}

// Client talks either to a local Unix socket or to a remote HTTP node agent.
type Client struct {
	sockPath    string
	httpURL     string
	poolName    string
	fastTimeout time.Duration
	httpCli     *http.Client
	longHTTPCli *http.Client
	mu          sync.Mutex
}

func NewUnix(sockPath string) *Client {
	return &Client{
		sockPath:    sockPath,
		fastTimeout: defaultFastTimeout,
	}
}

func NewHTTP(baseURL string) *Client {
	tr := newHTTPTransport()
	return &Client{
		httpURL:     strings.TrimRight(baseURL, "/"),
		fastTimeout: defaultFastTimeout,
		httpCli:     &http.Client{Timeout: defaultFastTimeout, Transport: tr},
		longHTTPCli: &http.Client{Timeout: 0, Transport: tr},
	}
}

// WithFastTimeout returns a shallow client view with a custom timeout for fast
// control RPCs while leaving long data-transfer RPCs governed solely by ctx.
func (c *Client) WithFastTimeout(d time.Duration) *Client {
	if c == nil || d <= 0 {
		return c
	}
	cp := &Client{
		sockPath:    c.sockPath,
		httpURL:     c.httpURL,
		poolName:    c.poolName,
		fastTimeout: d,
		longHTTPCli: c.longHTTPCli,
	}
	if c.httpCli != nil {
		cp.httpCli = &http.Client{
			Timeout:   d,
			Transport: c.httpCli.Transport,
		}
	}
	return cp
}

func (c *Client) effectiveFastTimeout() time.Duration {
	if c != nil && c.fastTimeout > 0 {
		return c.fastTimeout
	}
	return defaultFastTimeout
}

// ForPool returns a client view targeting a specific named pool on the remote node agent.
func (c *Client) ForPool(pool string) *Client {
	if c == nil || pool == "" || pool == c.poolName {
		return c
	}
	return &Client{
		sockPath:    c.sockPath,
		httpURL:     c.httpURL,
		poolName:    pool,
		fastTimeout: c.fastTimeout,
		httpCli:     c.httpCli,
		longHTTPCli: c.longHTTPCli,
	}
}

// Call executes one raw JSON-RPC request map against ichor-engine.
func (c *Client) Call(ctx context.Context, req map[string]any, out any) error {
	if c.poolName != "" {
		if _, has := req["pool"]; !has {
			req["pool"] = c.poolName
		}
	}
	op, _ := req["op"].(string)
	longOp := isLongOp(op)

	payload, err := json.Marshal(req)
	if err != nil {
		return err
	}
	payload = append(payload, '\n')

	var respBytes []byte
	if c.httpURL != "" {
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.httpURL+"/v1/rpc", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		httpReq.Header.Set("Content-Type", "application/json")
		cli := c.httpCli
		if longOp && c.longHTTPCli != nil {
			cli = c.longHTTPCli
		}
		resp, err := cli.Do(httpReq)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		respBytes, err = io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
	} else {
		var d net.Dialer
		d.Timeout = 10 * time.Second
		conn, err := d.DialContext(ctx, "unix", c.sockPath)
		if err != nil {
			return fmt.Errorf("dial engine unix socket %s: %w", c.sockPath, err)
		}
		defer conn.Close()
		stopCancel := context.AfterFunc(ctx, func() {
			_ = conn.SetDeadline(time.Now())
		})
		defer stopCancel()
		if deadline, ok := ctx.Deadline(); ok {
			_ = conn.SetDeadline(deadline)
		} else if !longOp {
			_ = conn.SetDeadline(time.Now().Add(c.effectiveFastTimeout()))
		}
		if _, err := conn.Write(payload); err != nil {
			return err
		}
		br := bufio.NewReader(conn)
		respBytes, err = br.ReadBytes('\n')
		if err != nil {
			return err
		}
	}

	var env rpcEnvelope
	if err := json.Unmarshal(respBytes, &env); err != nil {
		return fmt.Errorf("decode engine response: %w (raw: %q)", err, string(respBytes))
	}
	if !env.OK {
		return &EngineError{Code: env.Code, Message: env.Error}
	}
	if out != nil && len(env.Data) > 0 {
		if err := json.Unmarshal(env.Data, out); err != nil {
			return fmt.Errorf("decode engine data: %w", err)
		}
	}
	return nil
}

// ListPools fetches pool_info for every named pool hosted on this node.
func (c *Client) ListPools(ctx context.Context) (map[string]PoolInfo, error) {
	if c.httpURL != "" {
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, c.httpURL+"/v1/pools", nil)
		if err == nil {
			resp, err := c.httpCli.Do(httpReq)
			if err == nil {
				defer resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					var out map[string]PoolInfo
					if err := json.NewDecoder(resp.Body).Decode(&out); err == nil && len(out) > 0 {
						return out, nil
					}
				}
			}
		}
	}
	info, err := c.PoolInfo(ctx)
	if err != nil {
		return nil, err
	}
	name := c.poolName
	if name == "" {
		name = "default"
	}
	info.Pool = name
	return map[string]PoolInfo{name: info}, nil
}

func (c *Client) Ping(ctx context.Context) (PingResult, error) {
	var res PingResult
	err := c.Call(ctx, map[string]any{"op": "ping"}, &res)
	return res, err
}

func (c *Client) PoolInfo(ctx context.Context) (PoolInfo, error) {
	var res PoolInfo
	err := c.Call(ctx, map[string]any{"op": "pool_info"}, &res)
	return res, err
}

func (c *Client) ListVolumes(ctx context.Context) ([]VolumeInfo, error) {
	var res []VolumeInfo
	err := c.Call(ctx, map[string]any{"op": "list_volumes"}, &res)
	return res, err
}

func (c *Client) CreateVolume(ctx context.Context, volID string, sizeBytes uint64, replMode string, compression bool) error {
	return c.CreateVolumeExt(ctx, volID, sizeBytes, replMode, compression, false)
}

func (c *Client) CreateVolumeExt(ctx context.Context, volID string, sizeBytes uint64, replMode string, compression, encrypted bool) error {
	return c.Call(ctx, map[string]any{
		"op":          "create_volume",
		"volume_id":   volID,
		"size_bytes":  sizeBytes,
		"repl_mode":   replMode,
		"compression": compression,
		"encrypted":   encrypted,
	}, nil)
}

func (c *Client) DeleteVolume(ctx context.Context, volID string) error {
	return c.Call(ctx, map[string]any{
		"op":        "delete_volume",
		"volume_id": volID,
	}, nil)
}

func (c *Client) ResizeVolume(ctx context.Context, volID string, sizeBytes uint64) error {
	return c.Call(ctx, map[string]any{
		"op":         "resize_volume",
		"volume_id":  volID,
		"size_bytes": sizeBytes,
	}, nil)
}

func (c *Client) SetEpoch(ctx context.Context, volID string, epoch uint64) error {
	return c.Call(ctx, map[string]any{
		"op":        "set_epoch",
		"volume_id": volID,
		"epoch":     epoch,
	}, nil)
}

func (c *Client) SetDegraded(ctx context.Context, volID string, degraded bool) error {
	return c.Call(ctx, map[string]any{
		"op":        "set_degraded",
		"volume_id": volID,
		"degraded":  degraded,
	}, nil)
}

func (c *Client) ResyncPeer(ctx context.Context, volID, peerAddr string) (ResyncResult, error) {
	var res ResyncResult
	err := c.Call(ctx, map[string]any{
		"op":        "resync_peer",
		"volume_id": volID,
		"peer":      peerAddr,
	}, &res)
	return res, err
}

func (c *Client) SetPeers(ctx context.Context, volID string, peers []string) error {
	return c.Call(ctx, map[string]any{
		"op":        "set_peers",
		"volume_id": volID,
		"peers":     strings.Join(peers, ","),
	}, nil)
}

func (c *Client) DrainVolume(ctx context.Context, volID string) (uint64, error) {
	var res struct {
		DrainedExtents uint64 `json:"drained_extents"`
	}
	err := c.Call(ctx, map[string]any{
		"op":        "drain_volume",
		"volume_id": volID,
	}, &res)
	return res.DrainedExtents, err
}

func (c *Client) HydrateVolume(ctx context.Context, volID, remoteHost string, remotePort uint16, sizeBytes uint64, compression bool) (uint64, error) {
	var res struct {
		HydratedExtents uint64 `json:"hydrated_extents"`
	}
	err := c.Call(ctx, map[string]any{
		"op":          "hydrate_volume",
		"volume_id":   volID,
		"remote_host": remoteHost,
		"remote_port": remotePort,
		"size_bytes":  sizeBytes,
		"compression": compression,
	}, &res)
	return res.HydratedExtents, err
}

func (c *Client) CreateSnapshot(ctx context.Context, snapID, volID string) error {
	return c.Call(ctx, map[string]any{
		"op":          "create_snapshot",
		"snapshot_id": snapID,
		"volume_id":   volID,
	}, nil)
}

func (c *Client) DeleteSnapshot(ctx context.Context, snapID string) error {
	return c.Call(ctx, map[string]any{
		"op":          "delete_snapshot",
		"snapshot_id": snapID,
	}, nil)
}

func (c *Client) ListSnapshots(ctx context.Context) ([]SnapshotInfo, error) {
	var res []SnapshotInfo
	err := c.Call(ctx, map[string]any{"op": "list_snapshots"}, &res)
	return res, err
}

func (c *Client) CloneVolume(ctx context.Context, newVolID, snapID string, sizeBytes uint64, replMode string, compression bool) error {
	return c.Call(ctx, map[string]any{
		"op":          "clone_volume",
		"volume_id":   newVolID,
		"snapshot_id": snapID,
		"size_bytes":  sizeBytes,
		"repl_mode":   replMode,
		"compression": compression,
	}, nil)
}

func (c *Client) AttachVolume(ctx context.Context, volID string, sizeBytes uint64, remoteHost string, remotePort uint16) (AttachResult, error) {
	var res AttachResult
	err := c.Call(ctx, map[string]any{
		"op":          "attach_volume",
		"volume_id":   volID,
		"size_bytes":  sizeBytes,
		"remote_host": remoteHost,
		"remote_port": remotePort,
	}, &res)
	return res, err
}

func (c *Client) DetachVolume(ctx context.Context, volID string) error {
	return c.Call(ctx, map[string]any{
		"op":        "detach_volume",
		"volume_id": volID,
	}, nil)
}

func (c *Client) RetargetRemote(ctx context.Context, volID, remoteHost string, remotePort uint16) (bool, error) {
	var res struct {
		Retargeted bool `json:"retargeted"`
	}
	err := c.Call(ctx, map[string]any{
		"op":          "retarget_remote",
		"volume_id":   volID,
		"remote_host": remoteHost,
		"remote_port": remotePort,
	}, &res)
	return res.Retargeted, err
}

func (c *Client) LocalizeRemote(ctx context.Context, volID string, epoch uint64, peers []string, maxDeltaExtents uint64) (LocalizeResult, error) {
	var res LocalizeResult
	err := c.Call(ctx, map[string]any{
		"op":                "localize_remote",
		"volume_id":         volID,
		"epoch":             epoch,
		"peers":             strings.Join(peers, ","),
		"max_delta_extents": maxDeltaExtents,
	}, &res)
	return res, err
}

func (c *Client) GC(ctx context.Context, minDeadPct uint64) (GcResult, error) {
	var res GcResult
	err := c.Call(ctx, map[string]any{
		"op":           "gc",
		"min_dead_pct": minDeadPct,
	}, &res)
	return res, err
}

func (c *Client) Scrub(ctx context.Context) (ScrubResult, error) {
	var res ScrubResult
	err := c.Call(ctx, map[string]any{"op": "scrub"}, &res)
	return res, err
}
