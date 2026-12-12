// Command keel-operator runs the KVCluster controller.
package main

import (
	"flag"
	"os"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	keelv1 "github.com/tonywonguf/keel/api/v1alpha1"
	"github.com/tonywonguf/keel/internal/controller"
	"github.com/tonywonguf/keel/internal/kvclient"
)

func main() {
	var (
		metricsAddr   string
		probeAddr     string
		leaderElect   bool
		maxLag        uint64
		kvTimeout     time.Duration
		requeueBusy   time.Duration
		requeueSteady time.Duration
		toolsImage    string
		kvExtraArgs   string
	)
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "Address of the metrics endpoint; 0 turns it off.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "Address of the health probe endpoint.")
	flag.BoolVar(&leaderElect, "leader-elect", false, "Use leader election so that only one operator replica is active.")
	flag.Uint64Var(&maxLag, "max-applied-lag", controller.DefaultMaxAppliedLag, "Entries a member may lag behind the leader commit index and still count as caught up.")
	flag.DurationVar(&kvTimeout, "kv-timeout", 10*time.Second, "HTTP timeout of one call to the keel-kv admin API (the reconciler also uses shorter per-call deadlines).")
	flag.DurationVar(&requeueBusy, "requeue-busy", controller.DefaultRequeueBusy, "Requeue delay while a cluster changes.")
	flag.DurationVar(&requeueSteady, "requeue-steady", controller.DefaultRequeueSteady, "Requeue delay of a settled cluster.")
	flag.StringVar(&toolsImage, "tools-image", controller.DefaultToolsImage, "Image with a static /bin/busybox; an init container copies it in as the shell of the keel-kv start script.")
	flag.StringVar(&kvExtraArgs, "kv-extra-args", "", "Extra flags for every keel-kv process, for example --allow-crash in tests. A change restarts the pods (rolling upgrade).")
	opts := zap.Options{}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	setupLog := ctrl.Log.WithName("setup")

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(keelv1.AddToScheme(scheme))

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         leaderElect,
		LeaderElectionID:       "keel-operator.keel.tonywonguf.dev",
	})
	if err != nil {
		setupLog.Error(err, "create manager")
		os.Exit(1)
	}
	r := &controller.KVClusterReconciler{
		Client:        mgr.GetClient(),
		Scheme:        mgr.GetScheme(),
		KV:            kvclient.NewHTTPClient(kvTimeout),
		MaxAppliedLag: maxLag,
		RequeueBusy:   requeueBusy,
		RequeueSteady: requeueSteady,
		ToolsImage:    toolsImage,
		KVExtraArgs:   kvExtraArgs,
	}
	if err := r.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "set up controller")
		os.Exit(1)
	}
	utilruntime.Must(mgr.AddHealthzCheck("healthz", healthz.Ping))
	utilruntime.Must(mgr.AddReadyzCheck("readyz", healthz.Ping))
	setupLog.Info("starting keel-operator")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "run manager")
		os.Exit(1)
	}
}
