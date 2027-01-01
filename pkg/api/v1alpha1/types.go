// Package v1alpha1 defines the ichor.janpuc.com/v1alpha1 CRD types and a
// zero-churn dynamic Kubernetes client that only patches status on genuine
// state, health, or replica set transitions.
package v1alpha1

import (
	"context"
	"encoding/json"
	"reflect"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

const (
	Group   = "ichor.janpuc.com"
	Version = "v1alpha1"
)

var (
	IchorNodeGVR = schema.GroupVersionResource{
		Group:    Group,
		Version:  Version,
		Resource: "ichornodes",
	}
	IchorVolumeGVR = schema.GroupVersionResource{
		Group:    Group,
		Version:  Version,
		Resource: "ichorvolumes",
	}
	IchorSnapshotGVR = schema.GroupVersionResource{
		Group:    Group,
		Version:  Version,
		Resource: "ichorsnapshots",
	}
)

type IchorNodePool struct {
	Name        string `json:"name"`
	PoolPath    string `json:"poolPath"`
	PoolMode    string `json:"poolMode"`
	ReplAddress string `json:"replAddress"`
}

type IchorNodeSpec struct {
	NodeName              string          `json:"nodeName"`
	PoolPath              string          `json:"poolPath"`
	PoolMode              string          `json:"poolMode"`
	AgentAddress          string          `json:"agentAddress"`
	ReplAddress           string          `json:"replAddress"`
	Pools                 []IchorNodePool `json:"pools,omitempty"`
	LocalizeDisabledPools []string        `json:"localizeDisabledPools,omitempty"`
}

type IchorNodeStatus struct {
	Ready         bool   `json:"ready"`
	UblkAvailable bool   `json:"ublkAvailable"`
	CapacityBytes uint64 `json:"capacityBytes"`
	Message       string `json:"message,omitempty"`
}

type IchorVolumeSpec struct {
	VolumeID           string   `json:"volumeId"`
	Pool               string   `json:"pool,omitempty"`
	SizeBytes          uint64   `json:"sizeBytes"`
	ReplMode           string   `json:"replMode"`
	Replicas           int      `json:"replicas"`
	DesiredReplicas    int      `json:"desiredReplicas,omitempty"`
	Compression        bool     `json:"compression"`
	Encrypted          bool     `json:"encrypted,omitempty"`
	AccessMode         string   `json:"accessMode,omitempty"`
	QuorumPolicy       string   `json:"quorumPolicy,omitempty"`
	TopologyMode       string   `json:"topologyMode,omitempty"`
	RemoteAttachPolicy string   `json:"remoteAttachPolicy,omitempty"`
	ShareService       string   `json:"shareService,omitempty"`
	PrimaryNode        string   `json:"primaryNode"`
	ReplicaNodes       []string `json:"replicaNodes,omitempty"`
	Epoch              uint64   `json:"epoch"`
}

type IchorVolumeStatus struct {
	Phase           string   `json:"phase"`
	AttachedNode    string   `json:"attachedNode,omitempty"`
	HealthyReplicas []string `json:"healthyReplicas,omitempty"`
	Degraded        bool     `json:"degraded"`
	Message         string   `json:"message,omitempty"`
}

type IchorSnapshotSpec struct {
	SnapshotID     string `json:"snapshotId"`
	SourceVolumeID string `json:"sourceVolumeId"`
	Node           string `json:"node"`
	SizeBytes      uint64 `json:"sizeBytes"`
}

type IchorSnapshotStatus struct {
	Ready        bool  `json:"ready"`
	CreationTime int64 `json:"creationTime"`
}

// Store provides zero-churn CRD persistence backed by client-go dynamic client.
// When dyn is nil (standalone or csi-sanity mode), all operations are safe no-ops.
type Store struct {
	dyn       dynamic.Interface
	namespace string

	mu          sync.Mutex
	nodeStatus  map[string]IchorNodeStatus
	volStatus   map[string]IchorVolumeStatus
	snapStatus  map[string]IchorSnapshotStatus
	PatchWrites uint64
}

func NewStore(dyn dynamic.Interface, namespace string) *Store {
	return &Store{
		dyn:        dyn,
		namespace:  namespace,
		nodeStatus: make(map[string]IchorNodeStatus),
		volStatus:  make(map[string]IchorVolumeStatus),
		snapStatus: make(map[string]IchorSnapshotStatus),
	}
}

func (s *Store) UpsertNode(ctx context.Context, name string, spec IchorNodeSpec, status IchorNodeStatus) error {
	if s.dyn == nil {
		return nil
	}
	res := s.dyn.Resource(IchorNodeGVR)
	specMap := toMap(spec)
	obj, err := res.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		u := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": Group + "/" + Version,
				"kind":       "IchorNode",
				"metadata": map[string]any{
					"name": name,
				},
				"spec": specMap,
			},
		}
		if _, err := res.Create(ctx, u, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
	} else if err != nil {
		return err
	} else if !reflect.DeepEqual(obj.Object["spec"], specMap) {
		patch, _ := json.Marshal(map[string]any{"spec": specMap})
		if _, err := res.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
			return err
		}
	}

	s.mu.Lock()
	prev, ok := s.nodeStatus[name]
	if ok && prev == status {
		s.mu.Unlock()
		return nil
	}
	s.nodeStatus[name] = status
	s.PatchWrites++
	s.mu.Unlock()

	patch, _ := json.Marshal(map[string]any{"status": toMap(status)})
	_, err = res.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}, "status")
	return err
}

func (s *Store) UpsertVolume(ctx context.Context, name string, spec IchorVolumeSpec, status IchorVolumeStatus) error {
	if s.dyn == nil {
		return nil
	}
	res := s.dyn.Resource(IchorVolumeGVR)
	specMap := toMap(spec)
	obj, err := res.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		u := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": Group + "/" + Version,
				"kind":       "IchorVolume",
				"metadata": map[string]any{
					"name": name,
				},
				"spec": specMap,
			},
		}
		if _, err := res.Create(ctx, u, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
	} else if err != nil {
		return err
	} else if !reflect.DeepEqual(obj.Object["spec"], specMap) {
		patch, _ := json.Marshal(map[string]any{"spec": specMap})
		if _, err := res.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
			return err
		}
	}

	s.mu.Lock()
	prev, ok := s.volStatus[name]
	if ok && reflect.DeepEqual(prev, status) {
		s.mu.Unlock()
		return nil
	}
	s.volStatus[name] = status
	s.PatchWrites++
	s.mu.Unlock()

	patch, _ := json.Marshal(map[string]any{"status": toMap(status)})
	_, err = res.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}, "status")
	return err
}

func (s *Store) DeleteVolume(ctx context.Context, name string) error {
	s.mu.Lock()
	delete(s.volStatus, name)
	s.mu.Unlock()
	if s.dyn == nil {
		return nil
	}
	err := s.dyn.Resource(IchorVolumeGVR).Delete(ctx, name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func (s *Store) UpsertSnapshot(ctx context.Context, name string, spec IchorSnapshotSpec, status IchorSnapshotStatus) error {
	if s.dyn == nil {
		return nil
	}
	res := s.dyn.Resource(IchorSnapshotGVR)
	specMap := toMap(spec)
	_, err := res.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		u := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": Group + "/" + Version,
				"kind":       "IchorSnapshot",
				"metadata": map[string]any{
					"name": name,
				},
				"spec": specMap,
			},
		}
		if _, err := res.Create(ctx, u, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
	} else if err != nil {
		return err
	}

	s.mu.Lock()
	prev, ok := s.snapStatus[name]
	if ok && prev == status {
		s.mu.Unlock()
		return nil
	}
	s.snapStatus[name] = status
	s.PatchWrites++
	s.mu.Unlock()

	patch, _ := json.Marshal(map[string]any{"status": toMap(status)})
	_, err = res.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}, "status")
	return err
}

func (s *Store) DeleteSnapshot(ctx context.Context, name string) error {
	s.mu.Lock()
	delete(s.snapStatus, name)
	s.mu.Unlock()
	if s.dyn == nil {
		return nil
	}
	err := s.dyn.Resource(IchorSnapshotGVR).Delete(ctx, name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func (s *Store) ListNodes(ctx context.Context) ([]IchorNodeSpec, error) {
	if s.dyn == nil {
		return nil, nil
	}
	list, err := s.dyn.Resource(IchorNodeGVR).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]IchorNodeSpec, 0, len(list.Items))
	for _, item := range list.Items {
		raw, _ := json.Marshal(item.Object["spec"])
		var sp IchorNodeSpec
		if err := json.Unmarshal(raw, &sp); err == nil && sp.NodeName != "" {
			out = append(out, sp)
		}
	}
	return out, nil
}

type VolumeEntry struct {
	Spec   IchorVolumeSpec
	Status IchorVolumeStatus
}

func decodeVolumeEntry(obj map[string]any) VolumeEntry {
	var ve VolumeEntry
	if raw, err := json.Marshal(obj["spec"]); err == nil {
		_ = json.Unmarshal(raw, &ve.Spec)
	}
	if raw, err := json.Marshal(obj["status"]); err == nil {
		_ = json.Unmarshal(raw, &ve.Status)
	}
	return ve
}

func (s *Store) GetVolume(ctx context.Context, name string) (*VolumeEntry, error) {
	if s.dyn == nil || name == "" {
		return nil, nil
	}
	item, err := s.dyn.Resource(IchorVolumeGVR).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	ve := decodeVolumeEntry(item.Object)
	if ve.Spec.VolumeID == "" {
		return nil, nil
	}
	return &ve, nil
}

func (s *Store) ListVolumes(ctx context.Context) ([]VolumeEntry, error) {
	if s.dyn == nil {
		return nil, nil
	}
	list, err := s.dyn.Resource(IchorVolumeGVR).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]VolumeEntry, 0, len(list.Items))
	for _, item := range list.Items {
		ve := decodeVolumeEntry(item.Object)
		if ve.Spec.VolumeID != "" {
			out = append(out, ve)
		}
	}
	return out, nil
}

type SnapshotEntry struct {
	Spec   IchorSnapshotSpec
	Status IchorSnapshotStatus
}

func (s *Store) ListSnapshots(ctx context.Context) ([]SnapshotEntry, error) {
	if s.dyn == nil {
		return nil, nil
	}
	list, err := s.dyn.Resource(IchorSnapshotGVR).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]SnapshotEntry, 0, len(list.Items))
	for _, item := range list.Items {
		var se SnapshotEntry
		if raw, err := json.Marshal(item.Object["spec"]); err == nil {
			_ = json.Unmarshal(raw, &se.Spec)
		}
		if raw, err := json.Marshal(item.Object["status"]); err == nil {
			_ = json.Unmarshal(raw, &se.Status)
		}
		if se.Spec.SnapshotID != "" {
			out = append(out, se)
		}
	}
	return out, nil
}

func toMap(v any) map[string]any {
	raw, _ := json.Marshal(v)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	return m
}
