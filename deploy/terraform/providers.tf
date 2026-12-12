# The helm provider reads the kubeconfig that the kind step writes. Helm
# connects to the cluster only when it installs the release, after the
# cluster exists (depends_on), so a plan on an empty state works.
provider "helm" {
  kubernetes = {
    config_path = local.kubeconfig
  }
}
