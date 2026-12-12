output "kubeconfig" {
  description = "Kubeconfig of the kind cluster."
  value       = local.kubeconfig
}

output "grafana" {
  description = "How to reach Grafana (anonymous viewer access, local only)."
  value       = "KUBECONFIG=${local.kubeconfig} kubectl -n monitoring port-forward svc/kps-grafana 3000:80, then http://localhost:3000/d/keel"
}

output "prometheus" {
  description = "How to reach Prometheus."
  value       = "KUBECONFIG=${local.kubeconfig} kubectl -n monitoring port-forward svc/kps-kube-prometheus-stack-prometheus 9090:9090"
}
