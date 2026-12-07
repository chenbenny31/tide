# CloudWatch side of TIDE observability: every container logs JSON to one log
# group (one stream per host, via the awslogs Docker driver), saved Logs
# Insights queries for the events E3 reconstructs, and a dashboard with host CPU
# so a saturated t3.small is visible next to a result.

resource "aws_cloudwatch_log_group" "tide" {
  name              = "/tide"
  retention_in_days = 14
}

locals {
  queries = {
    "role-changes"              = <<-Q
      fields @timestamp, id, role, term, leader_id
      | filter msg = "raft_role_changed"
      | sort @timestamp asc
    Q
    "replica-lifecycle"         = <<-Q
      fields @timestamp, id, msg, replica_id, generation
      | filter msg in ["replica_started", "replica_stopped"]
      | sort @timestamp asc
    Q
    "stale-generation"          = <<-Q
      fields @timestamp, id, replica_id, have, got
      | filter msg = "stale_generation_rejected"
      | sort @timestamp asc
    Q
    "admission-rejects-per-10s" = <<-Q
      filter msg = "admission_rejected"
      | stats count(*) as rejects by bin(10s), replica_id, reason
    Q
    "warnings-and-errors"       = <<-Q
      fields @timestamp, id, msg, @message
      | filter level in ["WARN", "ERROR"]
      | sort @timestamp desc
    Q
    "one-request"               = <<-Q
      fields @timestamp, id, msg, @message
      | filter request_id = "q0001"
      | sort @timestamp asc
    Q
  }
}

resource "aws_cloudwatch_query_definition" "tide" {
  for_each        = local.queries
  name            = "tide/${each.key}"
  log_group_names = [aws_cloudwatch_log_group.tide.name]
  query_string    = each.value
}

resource "aws_cloudwatch_dashboard" "tide" {
  dashboard_name = "tide"
  dashboard_body = jsonencode({
    widgets = [
      {
        type = "metric", x = 0, y = 0, width = 12, height = 6
        properties = {
          title   = "CPU utilization by host"
          region  = var.region
          stat    = "Maximum"
          period  = 60
          metrics = [for k, h in aws_instance.host : ["AWS/EC2", "CPUUtilization", "InstanceId", h.id, { label = k }]]
        }
      },
      {
        type = "metric", x = 12, y = 0, width = 12, height = 6
        properties = {
          title   = "Network out by host (bytes)"
          region  = var.region
          stat    = "Sum"
          period  = 60
          metrics = [for k, h in aws_instance.host : ["AWS/EC2", "NetworkOut", "InstanceId", h.id, { label = k }]]
        }
      },
      {
        type = "log", x = 0, y = 6, width = 24, height = 6
        properties = {
          title  = "Raft role changes"
          region = var.region
          query  = "SOURCE '${aws_cloudwatch_log_group.tide.name}' | ${replace(trimspace(local.queries["role-changes"]), "\n", " ")}"
          view   = "table"
        }
      },
      {
        type = "log", x = 0, y = 12, width = 24, height = 6
        properties = {
          title  = "Admission rejects per 10 s"
          region = var.region
          query  = "SOURCE '${aws_cloudwatch_log_group.tide.name}' | ${replace(trimspace(local.queries["admission-rejects-per-10s"]), "\n", " ")}"
          view   = "bar"
        }
      },
    ]
  })
}
