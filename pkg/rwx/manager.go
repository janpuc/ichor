package rwx

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

var (
	deploymentsGVR = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	servicesGVR    = schema.GroupVersionResource{Group: "", Version: "v1", Resource: "services"}
)

// ShareManager manages per-volume NFSv3 share-manager Deployments and Services
// in ichor-system for ReadWriteMany (RWX) PVCs.
type ShareManager struct {
	dyn       dynamic.Interface
	namespace string
	image     string
}

func NewShareManager(dyn dynamic.Interface, namespace, image string) *ShareManager {
	if namespace == "" {
		namespace = "ichor-system"
	}
	if image == "" {
		image = "ghcr.io/janpuc/ichor:latest"
	}
	return &ShareManager{
		dyn:       dyn,
		namespace: namespace,
		image:     image,
	}
}

func shareName(volID string) string {
	n := "ichor-share-" + volID
	if len(n) > 63 {
		n = n[:63]
	}
	return n
}

func poolSockPath(pool string) string {
	if pool == "" || pool == "default" {
		return "/var/run/ichor/engine.sock"
	}
	return fmt.Sprintf("/var/run/ichor/engine-%s.sock", pool)
}

// EnsureShare creates (idempotently) the ClusterIP Service and single-replica
// NFSv3 share-manager Deployment for an RWX volume and returns the ClusterIP.
func (m *ShareManager) EnsureShare(
	ctx context.Context,
	volID, pool string,
	sizeBytes int64,
	fsType string,
	preferredNodes []string,
	remoteHost string,
	remotePort uint16,
) (string, error) {
	if m == nil || m.dyn == nil {
		return "127.0.0.1", nil
	}
	name := shareName(volID)
	labels := map[string]any{
		"app.kubernetes.io/name":       "ichor-share",
		"app.kubernetes.io/managed-by": "ichor-controller",
		"ichor.janpuc.com/volume-id":   volID,
	}

	svcRes := m.dyn.Resource(servicesGVR).Namespace(m.namespace)
	svcObj := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Service",
			"metadata": map[string]any{
				"name":   name,
				"labels": labels,
			},
			"spec": map[string]any{
				"type":     "ClusterIP",
				"selector": labels,
				"ports": []any{
					map[string]any{
						"name":       "nfs",
						"port":       int64(2049),
						"targetPort": int64(2049),
						"protocol":   "TCP",
					},
				},
			},
		},
	}

	createdSvc, err := svcRes.Create(ctx, svcObj, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		createdSvc, err = svcRes.Get(ctx, name, metav1.GetOptions{})
	}
	if err != nil {
		return "", fmt.Errorf("ensure share service %s: %w", name, err)
	}
	clusterIP, _, _ := unstructured.NestedString(createdSvc.Object, "spec", "clusterIP")
	if clusterIP == "" || clusterIP == "None" {
		return "", fmt.Errorf("share service %s has no ClusterIP", name)
	}

	args := []any{
		"--mode=share-server",
		"--volume-id=" + volID,
		"--pool=" + pool,
		"--size-bytes=" + strconv.FormatInt(sizeBytes, 10),
		"--fs-type=" + fsType,
		"--engine-sock=" + poolSockPath(pool),
		"--export-dir=/export",
		"--nfs-addr=:2049",
	}
	if remoteHost != "" && remotePort > 0 {
		args = append(args,
			"--remote-host="+remoteHost,
			"--remote-port="+strconv.Itoa(int(remotePort)),
		)
	}

	podSpec := map[string]any{
		"terminationGracePeriodSeconds": int64(15),
		"containers": []any{
			map[string]any{
				"name":            "share-server",
				"image":           m.image,
				"imagePullPolicy": "IfNotPresent",
				"command":         []any{"/usr/local/bin/ichor-csi"},
				"args":            args,
				"securityContext": map[string]any{
					"privileged": true,
				},
				"ports": []any{
					map[string]any{
						"name":          "nfs",
						"containerPort": int64(2049),
						"protocol":      "TCP",
					},
				},
				"resources": map[string]any{
					"requests": map[string]any{
						"cpu":    "5m",
						"memory": "16Mi",
					},
					"limits": map[string]any{
						"memory": "128Mi",
					},
				},
				"volumeMounts": []any{
					map[string]any{"name": "ichor-run", "mountPath": "/var/run/ichor"},
					map[string]any{"name": "host-dev", "mountPath": "/dev"},
				},
			},
		},
		"volumes": []any{
			map[string]any{
				"name": "ichor-run",
				"hostPath": map[string]any{
					"path": "/var/run/ichor",
					"type": "DirectoryOrCreate",
				},
			},
			map[string]any{
				"name": "host-dev",
				"hostPath": map[string]any{
					"path": "/dev",
					"type": "Directory",
				},
			},
		},
	}

	if len(preferredNodes) > 0 {
		vals := make([]any, 0, len(preferredNodes))
		for _, n := range preferredNodes {
			if n != "" {
				vals = append(vals, n)
			}
		}
		if len(vals) > 0 {
			podSpec["affinity"] = map[string]any{
				"nodeAffinity": map[string]any{
					"preferredDuringSchedulingIgnoredDuringExecution": []any{
						map[string]any{
							"weight": int64(100),
							"preference": map[string]any{
								"matchExpressions": []any{
									map[string]any{
										"key":      "kubernetes.io/hostname",
										"operator": "In",
										"values":   vals,
									},
								},
							},
						},
					},
				},
			}
		}
	}

	depRes := m.dyn.Resource(deploymentsGVR).Namespace(m.namespace)
	depObj := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata": map[string]any{
				"name":   name,
				"labels": labels,
			},
			"spec": map[string]any{
				"replicas": int64(1),
				"strategy": map[string]any{
					"type": "Recreate",
				},
				"selector": map[string]any{
					"matchLabels": labels,
				},
				"template": map[string]any{
					"metadata": map[string]any{
						"labels": labels,
					},
					"spec": podSpec,
				},
			},
		},
	}
	if _, err := depRes.Create(ctx, depObj, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		return "", fmt.Errorf("ensure share deployment %s: %w", name, err)
	}

	// Wait until the NFS port answers TCP connections
	waitUntil := time.Now().Add(45 * time.Second)
	target := net.JoinHostPort(clusterIP, "2049")
	for time.Now().Before(waitUntil) {
		conn, derr := net.DialTimeout("tcp", target, 1*time.Second)
		if derr == nil {
			_ = conn.Close()
			return clusterIP, nil
		}
		select {
		case <-ctx.Done():
			return clusterIP, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return clusterIP, nil
}

// DeleteShare removes the RWX NFS share-manager Deployment and Service.
func (m *ShareManager) DeleteShare(ctx context.Context, volID string) error {
	if m == nil || m.dyn == nil {
		return nil
	}
	name := shareName(volID)
	if err := m.dyn.Resource(deploymentsGVR).Namespace(m.namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err := m.dyn.Resource(servicesGVR).Namespace(m.namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}
