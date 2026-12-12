package controller

import (
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	keelv1 "github.com/tonywonguf/keel/api/v1alpha1"
)

const (
	// ClientPort is the HTTP port of keel-kv (client API, admin API, probes, metrics).
	ClientPort = 8080
	// PeerPort is the raft peer port of keel-kv.
	PeerPort = 2380
	// BootstrapMembers is the number of members that start the cluster. Every
	// pod with an ordinal at or above this number joins a running cluster.
	// The minimum replica count is 3, so these members always exist.
	BootstrapMembers = 3
	// DataDir is the mount path of the data volume.
	DataDir = "/data"
	// ContainerName is the name of the keel-kv container.
	ContainerName = "kv"
	// DefaultToolsImage provides a static shell for the start script. The
	// keel-kv image is distroless and has no shell of its own. It must be a
	// static busybox: the default busybox tag is the glibc variant, whose
	// dynamic binary fails in the distroless image with "exec /keel-tools/sh:
	// no such file or directory" (found by the kind e2e test).
	DefaultToolsImage = "busybox:1.37-musl"
	// toolsDir holds the shell that the init container copies in.
	toolsDir = "/keel-tools"
	// kvUID is the nonroot user of the distroless keel-kv image. fsGroup
	// gives it write access to the data volume.
	kvUID = 65532

	labelName      = "app.kubernetes.io/name"
	labelInstance  = "app.kubernetes.io/instance"
	labelManagedBy = "app.kubernetes.io/managed-by"
	// RevisionLabel is the label that the StatefulSet controller sets on each pod.
	RevisionLabel = "controller-revision-hash"
)

// startScript computes the flags of keel-kv from the pod name, because all
// pods of a StatefulSet share one template. Pod <name>-<i> gets --id=<i+1>.
// It runs under the busybox shell that the "tools" init container copies in,
// because the keel-kv image is distroless and has no shell.
// Pods 0..2 bootstrap with peers 1..3. A pod with ordinal i >= 3 joins with
// --join and peers 1..i+1 (the members that exist when it is added, because
// the operator adds members in ordinal order, one at a time).
const startScript = `set -e
ORD="${POD_NAME##*-}"
ID=$((ORD + 1))
BOOT=3
JOIN=""
N="$BOOT"
if [ "$ORD" -ge "$BOOT" ]; then
  JOIN="--join"
  N="$ID"
fi
PEERS=""
i=0
while [ "$i" -lt "$N" ]; do
  if [ -n "$PEERS" ]; then PEERS="$PEERS,"; fi
  PEERS="${PEERS}$((i + 1))=http://${KEEL_CLUSTER}-${i}.${KEEL_CLUSTER}-peer.${POD_NAMESPACE}.svc:2380"
  i=$((i + 1))
done
exec keel-kv --id="$ID" --client-addr=:8080 --peer-addr=:2380 --peers "$PEERS" --data-dir=/data $JOIN $KEEL_EXTRA_ARGS
`

// Labels returns the labels of all objects of a cluster.
func Labels(kc *keelv1.KVCluster) map[string]string {
	return map[string]string{
		labelName:      "keel-kv",
		labelInstance:  kc.Name,
		labelManagedBy: "keel-operator",
	}
}

func selectorLabels(kc *keelv1.KVCluster) map[string]string {
	return map[string]string{labelName: "keel-kv", labelInstance: kc.Name}
}

// PeerServiceName is the name of the headless Service.
func PeerServiceName(kc *keelv1.KVCluster) string { return kc.Name + "-peer" }

// PodName is the name of the pod with the given ordinal.
func PodName(kc *keelv1.KVCluster, ordinal int32) string {
	return fmt.Sprintf("%s-%d", kc.Name, ordinal)
}

func podHost(kc *keelv1.KVCluster, ordinal int32) string {
	return fmt.Sprintf("%s.%s.%s.svc", PodName(kc, ordinal), PeerServiceName(kc), kc.Namespace)
}

// PeerURL is the raft peer URL of the member with the given raft id.
func PeerURL(kc *keelv1.KVCluster, id uint64) string {
	return fmt.Sprintf("http://%s:%d", podHost(kc, int32(id)-1), PeerPort)
}

// DNSEndpoint is the admin API base URL of the pod with the given ordinal.
func DNSEndpoint(kc *keelv1.KVCluster, ordinal int32) string {
	return fmt.Sprintf("http://%s:%d", podHost(kc, ordinal), ClientPort)
}

// Quorum is the majority of n members.
func Quorum(n int32) int32 { return n/2 + 1 }

func headlessService(kc *keelv1.KVCluster, svc *corev1.Service) {
	svc.Labels = Labels(kc)
	svc.Spec.ClusterIP = corev1.ClusterIPNone
	svc.Spec.PublishNotReadyAddresses = true
	svc.Spec.Selector = selectorLabels(kc)
	svc.Spec.Ports = []corev1.ServicePort{
		{Name: "peer", Port: PeerPort, TargetPort: intstr.FromInt32(PeerPort), Protocol: corev1.ProtocolTCP},
		{Name: "client", Port: ClientPort, TargetPort: intstr.FromInt32(ClientPort), Protocol: corev1.ProtocolTCP},
	}
}

func clientService(kc *keelv1.KVCluster, svc *corev1.Service) {
	svc.Labels = Labels(kc)
	svc.Spec.Type = corev1.ServiceTypeClusterIP
	svc.Spec.Selector = selectorLabels(kc)
	svc.Spec.Ports = []corev1.ServicePort{
		{Name: "client", Port: ClientPort, TargetPort: intstr.FromInt32(ClientPort), Protocol: corev1.ProtocolTCP},
	}
}

func podDisruptionBudget(kc *keelv1.KVCluster, pdb *policyv1.PodDisruptionBudget, minAvailable int32) {
	pdb.Labels = Labels(kc)
	pdb.Spec.MinAvailable = ptr.To(intstr.FromInt32(minAvailable))
	pdb.Spec.Selector = &metav1.LabelSelector{MatchLabels: selectorLabels(kc)}
}

// podOptions are operator-wide settings of every keel-kv pod.
type podOptions struct {
	// ToolsImage provides the static shell. Default: DefaultToolsImage.
	ToolsImage string
	// ExtraArgs are appended to the keel-kv command line (env KEEL_EXTRA_ARGS),
	// for example --allow-crash in the e2e test.
	ExtraArgs string
}

// podTemplate is the pod template of the StatefulSet. A change here changes the
// StatefulSet update revision and so starts a rolling upgrade.
func podTemplate(kc *keelv1.KVCluster, opts podOptions) corev1.PodTemplateSpec {
	toolsImage := opts.ToolsImage
	if toolsImage == "" {
		toolsImage = DefaultToolsImage
	}
	env := []corev1.EnvVar{
		{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
		{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}},
		{Name: "KEEL_CLUSTER", Value: kc.Name},
	}
	if opts.ExtraArgs != "" {
		env = append(env, corev1.EnvVar{Name: "KEEL_EXTRA_ARGS", Value: opts.ExtraArgs})
	}
	return corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels: Labels(kc),
			Annotations: map[string]string{
				"prometheus.io/scrape": "true",
				"prometheus.io/port":   fmt.Sprint(ClientPort),
				"prometheus.io/path":   "/metrics",
			},
		},
		Spec: corev1.PodSpec{
			TerminationGracePeriodSeconds: ptr.To[int64](30),
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot: ptr.To(true),
				RunAsUser:    ptr.To[int64](kvUID),
				RunAsGroup:   ptr.To[int64](kvUID),
				FSGroup:      ptr.To[int64](kvUID),
			},
			InitContainers: []corev1.Container{{
				Name:         "tools",
				Image:        toolsImage,
				Command:      []string{"cp", "/bin/busybox", toolsDir + "/sh"},
				VolumeMounts: []corev1.VolumeMount{{Name: "tools", MountPath: toolsDir}},
			}},
			Volumes: []corev1.Volume{{
				Name:         "tools",
				VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
			}},
			Containers: []corev1.Container{{
				Name:    ContainerName,
				Image:   kc.Spec.Image,
				Command: []string{toolsDir + "/sh", "-c", startScript},
				Env:     env,
				Ports: []corev1.ContainerPort{
					{Name: "client", ContainerPort: ClientPort, Protocol: corev1.ProtocolTCP},
					{Name: "peer", ContainerPort: PeerPort, Protocol: corev1.ProtocolTCP},
				},
				ReadinessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{
						HTTPGet: &corev1.HTTPGetAction{Path: "/readyz", Port: intstr.FromInt32(ClientPort)},
					},
					PeriodSeconds:    5,
					FailureThreshold: 3,
				},
				Resources: kc.Spec.Resources,
				VolumeMounts: []corev1.VolumeMount{
					{Name: "data", MountPath: DataDir},
					{Name: "tools", MountPath: toolsDir, ReadOnly: true},
				},
			}},
		},
	}
}

func storageSize(kc *keelv1.KVCluster) resource.Quantity {
	if kc.Spec.Storage.Size.IsZero() {
		return resource.MustParse("1Gi")
	}
	return kc.Spec.Storage.Size
}

// newStatefulSet builds the StatefulSet of a new cluster. It starts with the
// bootstrap members; the operator adds the rest one at a time.
func newStatefulSet(kc *keelv1.KVCluster, opts podOptions) *appsv1.StatefulSet {
	replicas := min(kc.Spec.Replicas, BootstrapMembers)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: kc.Name, Namespace: kc.Namespace, Labels: Labels(kc)},
		Spec: appsv1.StatefulSetSpec{
			Replicas:            ptr.To(replicas),
			ServiceName:         PeerServiceName(kc),
			Selector:            &metav1.LabelSelector{MatchLabels: selectorLabels(kc)},
			PodManagementPolicy: appsv1.ParallelPodManagement,
			Template:            podTemplate(kc, opts),
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: "data", Labels: selectorLabels(kc)},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					StorageClassName: kc.Spec.Storage.StorageClassName,
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: storageSize(kc)},
					},
				},
			}},
		},
	}
	setMutableStatefulSetFields(kc, sts, opts)
	return sts
}

// setMutableStatefulSetFields sets the fields that the operator keeps in sync on
// every reconcile. It never touches replicas: the scale logic owns them.
func setMutableStatefulSetFields(kc *keelv1.KVCluster, sts *appsv1.StatefulSet, opts podOptions) {
	sts.Labels = Labels(kc)
	sts.Spec.Template = podTemplate(kc, opts)
	sts.Spec.UpdateStrategy = appsv1.StatefulSetUpdateStrategy{Type: appsv1.OnDeleteStatefulSetStrategyType}
	sts.Spec.PersistentVolumeClaimRetentionPolicy = &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
		WhenScaled:  appsv1.DeletePersistentVolumeClaimRetentionPolicyType,
		WhenDeleted: appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
	}
}
