# TIDE on AWS: seven t3.small instances in one public subnet, with the private
# IPs fixed by config/tide.aws.yaml. Roughly $0.15/hour while running; run
# `terraform destroy` after each experiment session.

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { Project = "tide", Course = "cs6650" }
  }
}

locals {
  # Must match config/tide.aws.yaml and deploy/prometheus/prometheus.aws.yml.
  hosts = {
    s1      = { role = "scheduler", ip = "10.42.1.11" }
    s2      = { role = "scheduler", ip = "10.42.1.12" }
    s3      = { role = "scheduler", ip = "10.42.1.13" }
    node-a  = { role = "agent", ip = "10.42.1.21" }
    node-b  = { role = "agent", ip = "10.42.1.22" }
    gateway = { role = "gateway", ip = "10.42.1.30" }
    bench   = { role = "bench", ip = "10.42.1.40" }
  }
  image = "${aws_ecr_repository.tide.repository_url}:${var.image_tag}"
}

data "aws_availability_zones" "available" {
  state = "available"
}

data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

# ---------- network ----------

resource "aws_vpc" "tide" {
  cidr_block           = "10.42.0.0/16"
  enable_dns_hostnames = true
  tags                 = { Name = "tide" }
}

resource "aws_internet_gateway" "tide" {
  vpc_id = aws_vpc.tide.id
}

# Public subnet so instances can reach ECR and CloudWatch without a NAT gateway
# (a NAT would cost more than all seven instances).
resource "aws_subnet" "tide" {
  vpc_id                  = aws_vpc.tide.id
  cidr_block              = "10.42.1.0/24"
  availability_zone       = data.aws_availability_zones.available.names[0]
  map_public_ip_on_launch = true
  tags                    = { Name = "tide" }
}

resource "aws_route_table" "tide" {
  vpc_id = aws_vpc.tide.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.tide.id
  }
}

resource "aws_route_table_association" "tide" {
  subnet_id      = aws_subnet.tide.id
  route_table_id = aws_route_table.tide.id
}

resource "aws_security_group" "tide" {
  name        = "tide"
  description = "TIDE cluster: all traffic inside the VPC, SSH and Prometheus from the operator"
  vpc_id      = aws_vpc.tide.id

  ingress {
    description = "intra-cluster (raft, http, sse, metrics)"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = [aws_vpc.tide.cidr_block]
  }
  ingress {
    description = "ssh from operator"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = var.operator_cidrs
  }
  ingress {
    description = "prometheus UI on bench from operator"
    from_port   = 9090
    to_port     = 9090
    protocol    = "tcp"
    cidr_blocks = var.operator_cidrs
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# ---------- image registry ----------

resource "aws_ecr_repository" "tide" {
  name                 = "tide"
  image_tag_mutability = "MUTABLE"
  force_delete         = true
}

resource "aws_ecr_lifecycle_policy" "tide" {
  repository = aws_ecr_repository.tide.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep the last 10 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 10 }
      action       = { type = "expire" }
    }]
  })
}

# ---------- IAM: pull from ECR, write CloudWatch Logs, SSM shell ----------

resource "aws_iam_role" "node" {
  name = "tide-node"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "ecr" {
  role       = aws_iam_role.node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly"
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy" "logs" {
  name = "tide-logs"
  role = aws_iam_role.node.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["logs:CreateLogStream", "logs:PutLogEvents", "logs:DescribeLogStreams"]
      Resource = "${aws_cloudwatch_log_group.tide.arn}:*"
    }]
  })
}

resource "aws_iam_instance_profile" "node" {
  name = "tide-node"
  role = aws_iam_role.node.name
}

# ---------- instances ----------

resource "aws_key_pair" "operator" {
  key_name   = "tide-operator"
  public_key = file(pathexpand(var.ssh_public_key_path))
}

resource "aws_instance" "host" {
  for_each = local.hosts

  ami                    = data.aws_ssm_parameter.al2023.value
  instance_type          = var.instance_type
  subnet_id              = aws_subnet.tide.id
  private_ip             = each.value.ip
  vpc_security_group_ids = [aws_security_group.tide.id]
  iam_instance_profile   = aws_iam_instance_profile.node.name
  key_name               = aws_key_pair.operator.key_name

  # t3 credits: unlimited so a long replay is not throttled mid-run, which would
  # show up as latency that has nothing to do with the policy under test.
  credit_specification {
    cpu_credits = "unlimited"
  }

  root_block_device {
    volume_size = 16
    volume_type = "gp3"
  }

  user_data = templatefile("${path.module}/templates/user_data.sh.tftpl", {
    role       = each.value.role
    id         = each.key
    image      = local.image
    region     = var.region
    log_group  = aws_cloudwatch_log_group.tide.name
    tidectl    = file("${path.module}/../tidectl.sh")
    prometheus = file("${path.module}/../../prometheus/prometheus.aws.yml")
  })
  user_data_replace_on_change = true

  tags = { Name = "tide-${each.key}", Role = each.value.role }
}
