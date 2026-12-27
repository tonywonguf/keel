CONTROLLER_GEN = go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.23.0
SETUP_ENVTEST = go run sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.25.3
# Kubernetes version of the envtest binaries. Same minor version as k8s.io/api in go.mod.
ENVTEST_K8S = 1.37.0
ENVTEST_ASSETS = $(CURDIR)/bin/k8s/$(ENVTEST_K8S)-$(shell go env GOOS)-$(shell go env GOARCH)

.PHONY: generate manifests envtest test lint

# Regenerate zz_generated.deepcopy.go.
generate:
	$(CONTROLLER_GEN) object paths=./api/...

# Regenerate the CRD and the ClusterRole from the kubebuilder markers.
manifests:
	$(CONTROLLER_GEN) rbac:roleName=keel-operator crd paths=./... output:crd:artifacts:config=config/crd/bases output:rbac:artifacts:config=config/rbac

# Download kube-apiserver and etcd for envtest into ./bin.
envtest: $(ENVTEST_ASSETS)

$(ENVTEST_ASSETS):
	$(SETUP_ENVTEST) use $(ENVTEST_K8S) -p path --bin-dir ./bin

test: envtest
	KUBEBUILDER_ASSETS="$(ENVTEST_ASSETS)" go test -race -count=1 ./...

lint:
	test -z "$(shell gofmt -l .)"
	go vet ./...
