variable "region" {
  type    = string
  default = "us-west-2"
}

variable "instance_type" {
  type    = string
  default = "t3.small"
}

variable "image_tag" {
  description = "Tag of the tide image in ECR that every host runs (see deploy/aws/push_image.sh)."
  type        = string
  default     = "latest"
}

variable "operator_cidrs" {
  description = "CIDRs allowed to SSH and open Prometheus, e.g. [\"203.0.113.7/32\"]."
  type        = list(string)
}

variable "ssh_public_key_path" {
  type    = string
  default = "~/.ssh/id_ed25519.pub"
}
