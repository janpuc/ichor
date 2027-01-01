package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/janpuc/ichor/pkg/api/v1alpha1"
	"github.com/janpuc/ichor/pkg/csi"
)

func TestCommandTimeoutDefaults(t *testing.T) {
	if got := commandTimeout("add-replica", 0); got != 30*time.Minute {
		t.Fatalf("expected 30m default for add-replica, got %v", got)
	}
	if got := commandTimeout("resync", 0); got != 30*time.Minute {
		t.Fatalf("expected 30m default for resync, got %v", got)
	}
	if got := commandTimeout("migrate-pv", 0); got != 30*time.Minute {
		t.Fatalf("expected 30m default for migrate-pv, got %v", got)
	}
	if got := commandTimeout("status", 0); got != 180*time.Second {
		t.Fatalf("expected 180s default for status, got %v", got)
	}
	if got := commandTimeout("add-replica", 2*time.Hour); got != 2*time.Hour {
		t.Fatalf("expected explicit 2h override, got %v", got)
	}
	if got := commandTimeout("add-replica", -1*time.Second); got != 0 {
		t.Fatalf("expected unlimited (0) for negative override, got %v", got)
	}
}

func TestAddReplicaResumesWhenReplicaExists(t *testing.T) {
	var mu sync.Mutex
	resyncCount := 0
	setPeersCount := 0

	primSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		defer mu.Unlock()
		switch req["op"] {
		case "resync_peer":
			resyncCount++
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"extents_rebuilt": 50, "bytes_sent": 409600}})
		case "set_peers":
			setPeersCount++
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{}})
		}
	}))
	defer primSrv.Close()

	// Target simulates a previously interrupted add-replica where the volume already exists on disk.
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req["op"] == "create_volume" {
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "code": "exists", "error": "volume already exists"})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{}})
	}))
	defer targetSrv.Close()

	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		v1alpha1.IchorNodeGVR:     "IchorNodeList",
		v1alpha1.IchorVolumeGVR:   "IchorVolumeList",
		v1alpha1.IchorSnapshotGVR: "IchorSnapshotList",
	},
		&unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": v1alpha1.Group + "/" + v1alpha1.Version,
				"kind":       "IchorNode",
				"metadata":   map[string]any{"name": "k8s-0"},
				"spec": map[string]any{
					"nodeName":     "k8s-0",
					"agentAddress": primSrv.URL,
					"replAddress":  "192.168.69.20:7424",
				},
			},
		},
		&unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": v1alpha1.Group + "/" + v1alpha1.Version,
				"kind":       "IchorNode",
				"metadata":   map[string]any{"name": "k8s-4"},
				"spec": map[string]any{
					"nodeName":     "k8s-4",
					"agentAddress": targetSrv.URL,
					"replAddress":  "192.168.69.24:7424",
				},
			},
		},
		&unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": v1alpha1.Group + "/" + v1alpha1.Version,
				"kind":       "IchorVolume",
				"metadata":   map[string]any{"name": "ichor-plex"},
				"spec": map[string]any{
					"volumeId":     "ichor-plex",
					"pool":         "fast",
					"sizeBytes":    int64(43 << 30),
					"replMode":     "async",
					"replicas":     int64(2),
					"compression":  true,
					"primaryNode":  "k8s-0",
					"replicaNodes": []any{"k8s-4"},
					"epoch":        int64(2),
				},
				"status": map[string]any{
					"phase": "Ready",
				},
			},
		},
	)
	store := v1alpha1.NewStore(dyn, "ichor-system")

	if err := addReplica(context.Background(), store, "ichor-plex", "k8s-4"); err != nil {
		t.Fatalf("expected resumable addReplica to succeed, got %v", err)
	}
	mu.Lock()
	rc, sc := resyncCount, setPeersCount
	mu.Unlock()
	if rc != 1 || sc != 1 {
		t.Fatalf("expected 1 resync and 1 set_peers, got resync=%d setPeers=%d", rc, sc)
	}
	ve, err := store.GetVolume(context.Background(), "ichor-plex")
	if err != nil || ve == nil {
		t.Fatalf("GetVolume failed: %v", err)
	}
	if len(ve.Spec.ReplicaNodes) != 1 || ve.Spec.ReplicaNodes[0] != "k8s-4" {
		t.Fatalf("expected deduplicated ReplicaNodes=[k8s-4], got %v", ve.Spec.ReplicaNodes)
	}
}

func TestMigratePVFailClosedAndRecreatesWithoutNodeAffinity(t *testing.T) {
	t.Cleanup(func() {
		_ = os.Remove(filepath.Join(os.TempDir(), "ichor-pv-backup-pvc-plex-1234.json"))
	})
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pvc-plex-1234",
			Annotations: map[string]string{"pv.kubernetes.io/provisioned-by": csi.DriverName},
		},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
			StorageClassName:              "ichor-fast-async",
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       csi.DriverName,
					VolumeHandle: "ichor-plex",
				},
			},
			ClaimRef: &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "PersistentVolumeClaim",
				Namespace:  "media",
				Name:       "plex",
				UID:        types.UID("uid-plex"),
			},
			NodeAffinity: buildReplicaNodeAffinity([]string{"k8s-0", "k8s-1"}),
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "plex",
			Namespace: "media",
			UID:       types.UID("uid-plex"),
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			VolumeName: "pvc-plex-1234",
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	runningPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "plex-0", Namespace: "media"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "config",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "plex"}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	kc := fake.NewSimpleClientset(pv, pvc, runningPod)
	// Simulate Kubernetes pv-controller binding the newly created PV immediately.
	kc.PrependReactor("create", "persistentvolumes", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		created := ca.GetObject().(*corev1.PersistentVolume)
		created.Status.Phase = corev1.VolumeBound
		return false, created, nil
	})
	store := v1alpha1.NewStore(nil, "ichor-system")

	// 1. Must refuse while running pod references the PVC.
	if err := migratePV(context.Background(), store, kc, "media/plex", "", "", false, false, false); err == nil {
		t.Fatalf("expected migratePV to fail closed while plex-0 pod is running")
	}

	// 2. Delete running pod -> migratePV must clear NodeAffinity, rebind, and restore Delete policy.
	if err := kc.CoreV1().Pods("media").Delete(context.Background(), "plex-0", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete pod: %v", err)
	}
	if err := migratePV(context.Background(), store, kc, "media/plex", "", "", false, false, false); err != nil {
		t.Fatalf("migratePV failed: %v", err)
	}

	gotPV, err := kc.CoreV1().PersistentVolumes().Get(context.Background(), "pvc-plex-1234", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get recreated PV: %v", err)
	}
	if gotPV.Spec.NodeAffinity != nil {
		t.Fatalf("expected cleared NodeAffinity on recreated PV, got %+v", gotPV.Spec.NodeAffinity)
	}
	if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		t.Fatalf("expected original Delete reclaimPolicy restored, got %s", gotPV.Spec.PersistentVolumeReclaimPolicy)
	}
	if gotPV.Spec.CSI == nil || gotPV.Spec.CSI.VolumeHandle != "ichor-plex" {
		t.Fatalf("expected CSI volumeHandle preserved, got %+v", gotPV.Spec.CSI)
	}
	if gotPV.Spec.ClaimRef == nil || gotPV.Spec.ClaimRef.Name != "plex" || gotPV.Spec.ClaimRef.UID != types.UID("uid-plex") {
		t.Fatalf("expected ClaimRef preserved, got %+v", gotPV.Spec.ClaimRef)
	}
}
