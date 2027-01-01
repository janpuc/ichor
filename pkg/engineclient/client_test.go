package engineclient

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestHTTPClientLongOpsBypassFastTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		op, _ := req["op"].(string)

		select {
		case <-time.After(180 * time.Millisecond):
		case <-r.Context().Done():
			return
		}

		w.Header().Set("Content-Type", "application/json")
		switch op {
		case "ping":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"node": "k8s-0", "ublk_available": true}})
		case "resync_peer":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"extents_rebuilt": 12, "bytes_sent": 4096}})
		case "hydrate_volume":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"hydrated_extents": 8}})
		case "drain_volume":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"drained_extents": 4}})
		case "scrub":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"extents_checked": 100, "bytes_checked": 102400}})
		case "gc":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"segments_compacted": 2}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{}})
		}
	}))
	defer srv.Close()

	cli := NewHTTP(srv.URL).WithFastTimeout(70 * time.Millisecond).ForPool("fast")

	// Fast control RPC must still fail at fastTimeout.
	if _, err := cli.Ping(context.Background()); err == nil {
		t.Fatalf("expected Ping to time out past 70ms fastTimeout")
	}

	// All long data-transfer RPCs must bypass fastTimeout and succeed.
	res, err := cli.ResyncPeer(context.Background(), "vol-plex", "192.168.69.24:7424")
	if err != nil || res.ExtentsRebuilt != 12 {
		t.Fatalf("expected ResyncPeer to succeed past fastTimeout, got res=%+v err=%v", res, err)
	}
	if n, err := cli.HydrateVolume(context.Background(), "vol-plex", "192.168.69.20", 7424, 1<<30, true); err != nil || n != 8 {
		t.Fatalf("expected HydrateVolume to succeed past fastTimeout, got n=%d err=%v", n, err)
	}
	if n, err := cli.DrainVolume(context.Background(), "vol-plex"); err != nil || n != 4 {
		t.Fatalf("expected DrainVolume to succeed past fastTimeout, got n=%d err=%v", n, err)
	}
	if s, err := cli.Scrub(context.Background()); err != nil || s.ExtentsChecked != 100 {
		t.Fatalf("expected Scrub to succeed past fastTimeout, got s=%+v err=%v", s, err)
	}
	if g, err := cli.GC(context.Background(), 40); err != nil || g.SegmentsCompacted != 2 {
		t.Fatalf("expected GC to succeed past fastTimeout, got g=%+v err=%v", g, err)
	}

	// Explicit ctx timeout must still govern long RPCs.
	shortCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := cli.ResyncPeer(shortCtx, "vol-plex", "192.168.69.24:7424"); err == nil {
		t.Fatalf("expected ResyncPeer to honour explicit 50ms context deadline")
	}
}

func TestUnixClientLongOpsBypassFastTimeoutAndHonourCtxCancel(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "engine.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer lis.Close()

	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				line, err := bufio.NewReader(c).ReadBytes('\n')
				if err != nil {
					return
				}
				var req map[string]any
				_ = json.Unmarshal(line, &req)
				time.Sleep(180 * time.Millisecond)
				resp := `{"ok":true,"data":{"extents_rebuilt":9,"bytes_sent":2048}}` + "\n"
				if req["op"] == "ping" {
					resp = `{"ok":true,"data":{"node":"k8s-0","ublk_available":true}}` + "\n"
				}
				_, _ = c.Write([]byte(resp))
			}(conn)
		}
	}()

	cli := NewUnix(sock).WithFastTimeout(70 * time.Millisecond)

	// Fast op without ctx deadline uses fastTimeout.
	if _, err := cli.Ping(context.Background()); err == nil {
		t.Fatalf("expected Unix Ping to time out at 70ms fastTimeout")
	}

	// Long op without ctx deadline (as called by ichor-node's /v1/rpc HTTP bridge)
	// must NOT hit the 30s/fastTimeout default Unix deadline.
	res, err := cli.ResyncPeer(context.Background(), "vol-plex", "192.168.69.24:7424")
	if err != nil || res.ExtentsRebuilt != 9 {
		t.Fatalf("expected Unix ResyncPeer without ctx deadline to succeed, got res=%+v err=%v", res, err)
	}

	// Cancelling ctx mid-flight must unblock the Unix read promptly.
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(40 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	if _, err := cli.ResyncPeer(ctx, "vol-plex", "192.168.69.24:7424"); err == nil {
		t.Fatalf("expected cancelled Unix ResyncPeer to return error")
	}
	if elapsed := time.Since(start); elapsed > 140*time.Millisecond {
		t.Fatalf("expected Unix cancel to unblock promptly, took %v", elapsed)
	}
}
