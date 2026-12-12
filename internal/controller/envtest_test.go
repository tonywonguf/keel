package controller

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	keelv1 "github.com/tonywonguf/keel/api/v1alpha1"
)

// envtestAssets returns the kube-apiserver and etcd folder: KUBEBUILDER_ASSETS,
// or the newest folder that "make envtest" put under bin/k8s.
func envtestAssets() string {
	if d := os.Getenv("KUBEBUILDER_ASSETS"); d != "" {
		return d
	}
	matches, _ := filepath.Glob(filepath.Join("..", "..", "bin", "k8s", "*"))
	if len(matches) == 0 {
		return ""
	}
	return matches[len(matches)-1]
}

// TestEnvtest runs the operator against a real kube-apiserver and etcd. There
// is no StatefulSet controller or kubelet, so no pods start: the test checks
// the objects that the operator makes and the CRD validation.
func TestEnvtest(t *testing.T) {
	assets := envtestAssets()
	if assets == "" {
		t.Skip("no envtest binaries: run make envtest or set KUBEBUILDER_ASSETS")
	}
	ctrl.SetLogger(zap.New(zap.UseDevMode(true), zap.WriteTo(os.Stderr), zap.Level(zapcore.ErrorLevel)))
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
		BinaryAssetsDirectory: assets,
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Errorf("stop envtest: %v", err)
		}
	})

	scheme := testScheme(t)
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             config.Controller{SkipNameValidation: ptrTrue()},
	})
	if err != nil {
		t.Fatal(err)
	}
	kv := newFakeKV(newCluster(3, "x"), &eventLog{})
	r := &KVClusterReconciler{
		Client: mgr.GetClient(), Scheme: mgr.GetScheme(), KV: kv, Endpoint: fakeEndpoint,
		RequeueBusy: 200 * time.Millisecond,
	}
	if err := r.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("manager: %v", err)
		}
	})

	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "keel-test"}}
	if err := c.Create(ctx, ns); err != nil {
		t.Fatal(err)
	}

	t.Run("crd validation", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			replicas int32
			image    string
			want     string
		}{
			{"even", 4, "img", "replicas must be odd"},
			{"too small", 1, "img", "should be greater than or equal to 3"},
			{"too large", 9, "img", "should be less than or equal to 7"},
			{"no image", 3, "", "spec.image"},
		} {
			kc := &keelv1.KVCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-" + strings.ReplaceAll(tc.name, " ", "-"), Namespace: ns.Name},
				Spec:       keelv1.KVClusterSpec{Replicas: tc.replicas, Image: tc.image},
			}
			err := c.Create(ctx, kc)
			if err == nil || !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%s: want invalid error with %q, got %v", tc.name, tc.want, err)
			}
		}
	})

	kc := &keelv1.KVCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "kv", Namespace: ns.Name},
		Spec:       keelv1.KVClusterSpec{Replicas: 5, Image: "keel-kv:v1"},
	}
	if err := c.Create(ctx, kc); err != nil {
		t.Fatal(err)
	}
	key := types.NamespacedName{Namespace: ns.Name, Name: "kv"}

	t.Run("objects appear", func(t *testing.T) {
		sts := &appsv1.StatefulSet{}
		eventually(t, func() error { return c.Get(ctx, key, sts) })
		if *sts.Spec.Replicas != BootstrapMembers {
			t.Errorf("replicas %d, want %d (bootstrap first)", *sts.Spec.Replicas, BootstrapMembers)
		}
		if sts.Spec.ServiceName != "kv-peer" || sts.Spec.PodManagementPolicy != appsv1.ParallelPodManagement ||
			sts.Spec.UpdateStrategy.Type != appsv1.OnDeleteStatefulSetStrategyType {
			t.Errorf("statefulset spec %+v", sts.Spec)
		}
		ctr := sts.Spec.Template.Spec.Containers[0]
		if ctr.Image != "keel-kv:v1" || ctr.ReadinessProbe == nil || ctr.ReadinessProbe.HTTPGet.Path != "/readyz" {
			t.Errorf("container %+v", ctr)
		}
		if got := sts.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests[corev1.ResourceStorage]; got.String() != "1Gi" {
			t.Errorf("storage %s (CRD default)", got.String())
		}
		if len(sts.OwnerReferences) != 1 || sts.OwnerReferences[0].Kind != "KVCluster" || !*sts.OwnerReferences[0].Controller {
			t.Errorf("owner refs %+v", sts.OwnerReferences)
		}

		peer := &corev1.Service{}
		eventually(t, func() error { return c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: "kv-peer"}, peer) })
		if peer.Spec.ClusterIP != corev1.ClusterIPNone || !peer.Spec.PublishNotReadyAddresses {
			t.Errorf("headless service %+v", peer.Spec)
		}
		cs := &corev1.Service{}
		eventually(t, func() error { return c.Get(ctx, key, cs) })
		if cs.Spec.ClusterIP == "" || cs.Spec.ClusterIP == corev1.ClusterIPNone || cs.Spec.Ports[0].Port != ClientPort {
			t.Errorf("client service %+v", cs.Spec)
		}
		pdb := &policyv1.PodDisruptionBudget{}
		eventually(t, func() error { return c.Get(ctx, key, pdb) })
		if pdb.Spec.MinAvailable.IntValue() != 3 {
			t.Errorf("pdb minAvailable %v, want quorum of 5 = 3", pdb.Spec.MinAvailable)
		}
		got := &keelv1.KVCluster{}
		eventually(t, func() error {
			if err := c.Get(ctx, key, got); err != nil {
				return err
			}
			if got.Status.Phase == "" {
				return errNotYet
			}
			return nil
		})
		// No pods run here, so after creation the cluster has no quorum.
		if got.Status.Phase != keelv1.PhaseCreating && got.Status.Phase != keelv1.PhaseDegraded {
			t.Errorf("phase %q", got.Status.Phase)
		}
	})

	t.Run("image change updates the template only", func(t *testing.T) {
		cur := &keelv1.KVCluster{}
		if err := c.Get(ctx, key, cur); err != nil {
			t.Fatal(err)
		}
		cur.Spec.Image = "keel-kv:v2"
		if err := c.Update(ctx, cur); err != nil {
			t.Fatal(err)
		}
		sts := &appsv1.StatefulSet{}
		eventually(t, func() error {
			if err := c.Get(ctx, key, sts); err != nil {
				return err
			}
			if sts.Spec.Template.Spec.Containers[0].Image != "keel-kv:v2" {
				return errNotYet
			}
			return nil
		})
		if *sts.Spec.Replicas != BootstrapMembers {
			t.Errorf("replicas changed to %d without a quorum", *sts.Spec.Replicas)
		}
	})

	t.Run("no update when nothing changed", func(t *testing.T) {
		// Server-side defaults in the pod template must not cause an update
		// on every reconcile (the reconciler requeues every 200 ms here).
		sts := &appsv1.StatefulSet{}
		if err := c.Get(ctx, key, sts); err != nil {
			t.Fatal(err)
		}
		rv := sts.ResourceVersion
		time.Sleep(1500 * time.Millisecond)
		if err := c.Get(ctx, key, sts); err != nil {
			t.Fatal(err)
		}
		if sts.ResourceVersion != rv {
			t.Errorf("statefulset resourceVersion changed %s -> %s with no spec change", rv, sts.ResourceVersion)
		}
	})
}

type notYet struct{}

func (notYet) Error() string { return "not yet" }

var errNotYet error = notYet{}

func eventually(t *testing.T, f func() error) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		err := f()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func ptrTrue() *bool { return ptr.To(true) }
