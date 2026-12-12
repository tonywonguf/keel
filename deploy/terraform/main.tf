# A local kind cluster with kube-prometheus-stack, the keel operator, its
# monitors and the Grafana dashboard.
#
# The cluster is a terraform_data resource that runs the kind CLI, not the
# tehcyx/kind provider. The kind CLI is the tool that the e2e test already
# uses with rootless podman on the test host. The provider embeds its own copy
# of the kind library, which would be a second, untested path, and it adds a
# provider download. terraform_data is built in, so the cluster step needs no
# provider at all. Only the helm provider is downloaded.

locals {
  repo_root  = abspath("${path.module}/../..")
  kubeconfig = abspath("${path.module}/kubeconfig")
  env = {
    KIND_EXPERIMENTAL_PROVIDER = var.kind_provider
    KUBECONFIG                 = local.kubeconfig
  }
  path_prefix = "export PATH=${var.tool_path}:$PATH"
}

resource "terraform_data" "kind_cluster" {
  input = {
    name       = var.cluster_name
    provider   = var.kind_provider
    kubeconfig = local.kubeconfig
    path       = local.path_prefix
    config     = abspath("${path.module}/${var.kind_config}")
  }

  provisioner "local-exec" {
    command = "${self.input.path}; kind create cluster --name ${self.input.name} --config ${self.input.config} --kubeconfig ${self.input.kubeconfig} --wait 180s"
    environment = {
      KIND_EXPERIMENTAL_PROVIDER = self.input.provider
      # See the comment in the file: the k8s-file log driver for the nodes.
      CONTAINERS_CONF_OVERRIDE = "${local.repo_root}/test/e2e/kind-containers.conf"
    }
  }

  provisioner "local-exec" {
    when        = destroy
    command     = "${self.input.path}; kind delete cluster --name ${self.input.name} --kubeconfig ${self.input.kubeconfig}; rm -f ${self.input.kubeconfig}"
    environment = { KIND_EXPERIMENTAL_PROVIDER = self.input.provider }
  }
}

# Build the keel images from test/e2e/.stage and load them into the cluster.
resource "terraform_data" "images" {
  triggers_replace = [terraform_data.kind_cluster.id]

  provisioner "local-exec" {
    command     = "${local.path_prefix}; ${local.repo_root}/test/e2e/images.sh ${var.cluster_name}"
    environment = local.env
  }
}

resource "helm_release" "kube_prometheus_stack" {
  depends_on = [terraform_data.kind_cluster]

  name             = "kps"
  repository       = "https://prometheus-community.github.io/helm-charts"
  chart            = "kube-prometheus-stack"
  version          = var.kube_prometheus_stack_version
  namespace        = "monitoring"
  create_namespace = true
  timeout          = 900
  values           = [file("${path.module}/values/kube-prometheus-stack.yaml")]
}

resource "terraform_data" "operator" {
  depends_on       = [terraform_data.images]
  triggers_replace = [terraform_data.kind_cluster.id]

  provisioner "local-exec" {
    command     = "${local.path_prefix}; kubectl apply -k ${local.repo_root}/test/e2e/operator && kubectl wait --for=condition=Established crd/kvclusters.keel.tonywonguf.dev --timeout=60s && kubectl -n keel-system rollout status deployment/keel-operator --timeout=300s"
    environment = local.env
  }
}

resource "terraform_data" "monitoring" {
  depends_on = [helm_release.kube_prometheus_stack, terraform_data.operator]
  triggers_replace = [
    terraform_data.kind_cluster.id,
    filesha256("${local.repo_root}/deploy/grafana/keel.json"),
  ]

  provisioner "local-exec" {
    command     = <<-EOT
      ${local.path_prefix}
      set -e
      kubectl apply -k ${local.repo_root}/config/monitoring
      kubectl -n monitoring create configmap keel-dashboard \
        --from-file=keel.json=${local.repo_root}/deploy/grafana/keel.json \
        --dry-run=client -o yaml \
        | kubectl label --local -f - grafana_dashboard=1 -o yaml \
        | kubectl apply -f -
    EOT
    interpreter = ["/bin/bash", "-c"]
    environment = local.env
  }
}

resource "terraform_data" "sample_cluster" {
  count            = var.create_sample_cluster ? 1 : 0
  depends_on       = [terraform_data.operator]
  triggers_replace = [terraform_data.kind_cluster.id]

  provisioner "local-exec" {
    command     = "${local.path_prefix}; kubectl apply -f ${local.repo_root}/test/e2e/manifests/namespace.yaml -f ${local.repo_root}/test/e2e/manifests/kvcluster.yaml"
    environment = local.env
  }
}
