variable "cluster_name" {
  description = "Name of the kind cluster."
  type        = string
  default     = "keel-tf"
}

variable "kind_provider" {
  description = "Value of KIND_EXPERIMENTAL_PROVIDER: podman or docker."
  type        = string
  default     = "podman"
}

variable "tool_path" {
  description = "Directory with kind and kubectl. It goes first in PATH for every command."
  type        = string
  default     = "$HOME/.local/bin"
}

variable "kube_prometheus_stack_version" {
  description = "Chart version of prometheus-community/kube-prometheus-stack."
  type        = string
  default     = "94.7.1"
}

variable "create_sample_cluster" {
  description = "Create a 3-member KVCluster in namespace keel-e2e."
  type        = bool
  default     = true
}

variable "kind_config" {
  description = "kind cluster config, relative to this module. kind.yaml has one node; see the comment in it."
  type        = string
  default     = "kind.yaml"
}
