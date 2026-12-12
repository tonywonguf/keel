CONTROLLER_GEN = go run sigs.k8s.io/controller-tools/cmd/controller-gen@latest
SETUP_ENVTEST = go run sigs.k8s.io/controller-runtime/tools/setup-envtest@latest

.PHONY: generate manifests envtest test lint

# Regenerate zz_generated.deepcopy.go.
generate:
	$(CONTROLLER_GEN) object paths=./api/...

# Regenerate the CRD and the ClusterRole from the kubebuilder markers.
manifests:
	$(CONTROLLER_GEN) rbac:roleName=keel-operator crd paths=./... output:crd:artifacts:config=config/crd/bases output:rbac:artifacts:config=config/rbac

# Download kube-apiserver and etcd for envtest into ./bin.
envtest:
	$(SETUP_ENVTEST) use -p path --bin-dir ./bin

test:
	KUBEBUILDER_ASSETS="$(shell $(SETUP_ENVTEST) use -p path --bin-dir ./bin)" go test -race -count=1 ./...

lint:
	test -z "$(shell gofmt -l .)"
	go vet ./...
