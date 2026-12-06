output "ecr_repository" {
  value = aws_ecr_repository.tide.repository_url
}

output "public_ips" {
  value = { for k, h in aws_instance.host : k => h.public_ip }
}

output "bench_ssh" {
  description = "Agent forwarding lets the bench host reach the other hosts with your key."
  value       = "ssh -A ec2-user@${aws_instance.host["bench"].public_ip}"
}

output "prometheus_url" {
  value = "http://${aws_instance.host["bench"].public_ip}:9090"
}

output "dashboard_url" {
  value = "https://${var.region}.console.aws.amazon.com/cloudwatch/home?region=${var.region}#dashboards:name=${aws_cloudwatch_dashboard.tide.dashboard_name}"
}
