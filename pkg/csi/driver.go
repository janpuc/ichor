package csi

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/janpuc/ichor/pkg/api/v1alpha1"
	"github.com/janpuc/ichor/pkg/engineclient"
)

const (
	DriverName      = "ichor.janpuc.com"
	DriverVersion   = "0.1.0"
	TopologyNodeKey = "topology.ichor.janpuc.com/node"

	ParamReplMode    = "ichor.janpuc.com/replication"
	ParamReplicas    = "ichor.janpuc.com/replicas"
	ParamCompression = "ichor.janpuc.com/compression"
	ParamPool        = "ichor.janpuc.com/pool"

	DefaultVolumeSize int64 = 1 << 30 // 1 GiB
)

type NodePeer struct {
	NodeName     string
	AgentAddress string // http://ip:7421 (or empty for local unix socket)
	ReplHost     string
	ReplPort     uint16
	Client       *engineclient.Client
}

type Config struct {
	Endpoint      string
	NodeID        string
	Mode          string // "controller", "node", or "all"
	EngineSock    string
	SimulateMount bool // enables unprivileged csi-sanity against real Blood engine
	CRDStore      *v1alpha1.Store
	StaticPeers   []NodePeer
}

type Driver struct {
	csipb.UnimplementedIdentityServer
	csipb.UnimplementedControllerServer
	csipb.UnimplementedNodeServer

	cfg      Config
	engine   *engineclient.Client
	crds     *v1alpha1.Store
	metrics  *Metrics
	server   *grpc.Server

	mu         sync.RWMutex
	peers      map[string]NodePeer
	volumes    map[string]*volumeRecord
	volByName  map[string]string
	snapshots  map[string]*snapshotRecord
	snapByName map[string]string
	staged     map[string]stagedRecord
}

type volumeRecord struct {
	ID           string
	Name         string
	SizeBytes    int64
	ReplMode     string
	Replicas     int
	Compression  bool
	PrimaryNode  string
	ReplicaNodes []string
	Epoch        uint64
	PublishedTo  map[string]bool
	SourceSnapID string
}

type snapshotRecord struct {
	ID           string
	Name         string
	SourceVolID  string
	Node         string
	SizeBytes    int64
	CreationUnix int64
}

type stagedRecord struct {
	DevicePath string
	TargetPath string
	FSType     string
	IsBlock    bool
}

func NewDriver(cfg Config) *Driver {
	var eng *engineclient.Client
	if cfg.EngineSock != "" {
		eng = engineclient.NewUnix(cfg.EngineSock)
	}
	if cfg.CRDStore == nil {
		cfg.CRDStore = v1alpha1.NewStore(nil, "")
	}
	d := &Driver{
		cfg:        cfg,
		engine:     eng,
		crds:       cfg.CRDStore,
		peers:      make(map[string]NodePeer),
		volumes:    make(map[string]*volumeRecord),
		volByName:  make(map[string]string),
		snapshots:  make(map[string]*snapshotRecord),
		snapByName: make(map[string]string),
		staged:     make(map[string]stagedRecord),
	}
	d.metrics = NewMetrics(func() uint64 { return d.crds.PatchWrites })
	for _, p := range cfg.StaticPeers {
		if p.Client == nil {
			if p.AgentAddress != "" {
				p.Client = engineclient.NewHTTP(p.AgentAddress)
			} else {
				p.Client = eng
			}
		}
		d.peers[p.NodeName] = p
	}
	if len(d.peers) == 0 && eng != nil && cfg.NodeID != "" {
		d.peers[cfg.NodeID] = NodePeer{
			NodeName: cfg.NodeID,
			ReplHost: "127.0.0.1",
			ReplPort: 7420,
			Client:   eng,
		}
	}
	return d
}

func (d *Driver) Metrics() *Metrics { return d.metrics }

func (d *Driver) SetPeers(peers []NodePeer) {
	d.mu.Lock()
	defer d.mu.Unlock()
	next := make(map[string]NodePeer, len(peers))
	for _, p := range peers {
		if p.Client == nil && p.AgentAddress != "" {
			p.Client = engineclient.NewHTTP(p.AgentAddress)
		}
		next[p.NodeName] = p
	}
	d.peers = next
}

// RefreshPeersFromCRDs reloads registered IchorNode peers from Kubernetes CRDs.
func (d *Driver) RefreshPeersFromCRDs(ctx context.Context) error {
	nodes, err := d.crds.ListNodes(ctx)
	if err != nil || len(nodes) == 0 {
		return err
	}
	peers := make([]NodePeer, 0, len(nodes))
	for _, n := range nodes {
		host, port := splitHostPort(n.ReplAddress, 7420)
		peers = append(peers, NodePeer{
			NodeName:     n.NodeName,
			AgentAddress: n.AgentAddress,
			ReplHost:     host,
			ReplPort:     port,
			Client:       engineclient.NewHTTP(n.AgentAddress),
		})
	}
	d.SetPeers(peers)
	return nil
}

// HydrateFromCRDs restores volume and snapshot metadata across HA controller replicas.
func (d *Driver) HydrateFromCRDs(ctx context.Context) error {
	vols, err := d.crds.ListVolumes(ctx)
	if err != nil {
		return err
	}
	snaps, err := d.crds.ListSnapshots(ctx)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, ve := range vols {
		if _, exists := d.volumes[ve.Spec.VolumeID]; exists {
			continue
		}
		pub := make(map[string]bool)
		if ve.Status.AttachedNode != "" {
			pub[ve.Status.AttachedNode] = true
		}
		d.volumes[ve.Spec.VolumeID] = &volumeRecord{
			ID:           ve.Spec.VolumeID,
			Name:         ve.Spec.VolumeID,
			SizeBytes:    int64(ve.Spec.SizeBytes),
			ReplMode:     ve.Spec.ReplMode,
			Replicas:     ve.Spec.Replicas,
			Compression:  ve.Spec.Compression,
			PrimaryNode:  ve.Spec.PrimaryNode,
			ReplicaNodes: ve.Spec.ReplicaNodes,
			Epoch:        ve.Spec.Epoch,
			PublishedTo:  pub,
		}
	}
	for _, se := range snaps {
		if _, exists := d.snapshots[se.Spec.SnapshotID]; exists {
			continue
		}
		d.snapshots[se.Spec.SnapshotID] = &snapshotRecord{
			ID:           se.Spec.SnapshotID,
			Name:         se.Spec.SnapshotID,
			SourceVolID:  se.Spec.SourceVolumeID,
			Node:         se.Spec.Node,
			SizeBytes:    int64(se.Spec.SizeBytes),
			CreationUnix: se.Status.CreationTime,
		}
	}
	d.metrics.SetCounts(len(d.volumes), len(d.snapshots))
	return nil
}

func splitHostPort(addr string, def uint16) (string, uint16) {
	h, pstr, err := net.SplitHostPort(addr)
	if err != nil {
		return addr, def
	}
	var p uint16
	_, _ = fmt.Sscanf(pstr, "%d", &p)
	if p == 0 {
		p = def
	}
	return h, p
}

func (d *Driver) Run(ctx context.Context) error {
	scheme, addr, err := parseEndpoint(d.cfg.Endpoint)
	if err != nil {
		return err
	}
	if scheme == "unix" {
		_ = os.MkdirAll(filepath.Dir(addr), 0o755)
		_ = os.Remove(addr)
	}
	lis, err := net.Listen(scheme, addr)
	if err != nil {
		return fmt.Errorf("listen %s://%s: %w", scheme, addr, err)
	}
	d.server = grpc.NewServer()
	csipb.RegisterIdentityServer(d.server, d)
	if d.cfg.Mode == "controller" || d.cfg.Mode == "all" {
		csipb.RegisterControllerServer(d.server, d)
	}
	if d.cfg.Mode == "node" || d.cfg.Mode == "all" {
		csipb.RegisterNodeServer(d.server, d)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- d.server.Serve(lis)
	}()

	select {
	case <-ctx.Done():
		done := make(chan struct{})
		go func() {
			d.server.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			d.server.Stop()
		}
		return nil
	case err := <-errCh:
		return err
	}
}

func (d *Driver) Stop() {
	if d.server != nil {
		d.server.GracefulStop()
	}
}

func parseEndpoint(ep string) (string, string, error) {
	u, err := url.Parse(ep)
	if err != nil {
		return "", "", err
	}
	switch strings.ToLower(u.Scheme) {
	case "unix":
		p := u.Path
		if u.Host != "" {
			p = "/" + u.Host + p
		}
		return "unix", p, nil
	case "tcp":
		return "tcp", u.Host, nil
	default:
		if strings.HasPrefix(ep, "/") {
			return "unix", ep, nil
		}
		return "", "", fmt.Errorf("unsupported CSI endpoint scheme %q", ep)
	}
}

// Identity RPCs

func (d *Driver) GetPluginInfo(_ context.Context, _ *csipb.GetPluginInfoRequest) (*csipb.GetPluginInfoResponse, error) {
	return &csipb.GetPluginInfoResponse{
		Name:          DriverName,
		VendorVersion: DriverVersion,
	}, nil
}

func (d *Driver) GetPluginCapabilities(_ context.Context, _ *csipb.GetPluginCapabilitiesRequest) (*csipb.GetPluginCapabilitiesResponse, error) {
	return &csipb.GetPluginCapabilitiesResponse{
		Capabilities: []*csipb.PluginCapability{
			{
				Type: &csipb.PluginCapability_Service_{
					Service: &csipb.PluginCapability_Service{
						Type: csipb.PluginCapability_Service_CONTROLLER_SERVICE,
					},
				},
			},
			{
				Type: &csipb.PluginCapability_Service_{
					Service: &csipb.PluginCapability_Service{
						Type: csipb.PluginCapability_Service_VOLUME_ACCESSIBILITY_CONSTRAINTS,
					},
				},
			},
			{
				Type: &csipb.PluginCapability_VolumeExpansion_{
					VolumeExpansion: &csipb.PluginCapability_VolumeExpansion{
						Type: csipb.PluginCapability_VolumeExpansion_ONLINE,
					},
				},
			},
		},
	}, nil
}

func (d *Driver) Probe(ctx context.Context, _ *csipb.ProbeRequest) (*csipb.ProbeResponse, error) {
	if d.engine != nil {
		if _, err := d.engine.Ping(ctx); err != nil {
			return &csipb.ProbeResponse{Ready: wrapperspb.Bool(false)}, nil
		}
	}
	return &csipb.ProbeResponse{Ready: wrapperspb.Bool(true)}, nil
}
