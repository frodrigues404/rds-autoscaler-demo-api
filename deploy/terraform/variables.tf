variable "region" {
  description = "AWS region of the database."
  type        = string
  default     = "us-east-1"
}

variable "name" {
  description = "RDS instance identifier; also names the other resources."
  type        = string
  default     = "orders-demo"
}

variable "instance_class" {
  description = "Initial class: the baseline of the autoscaler policy. The autoscaler changes it afterwards; Terraform ignores that drift."
  type        = string
  default     = "db.m7g.large"
}

variable "engine_version" {
  description = "PostgreSQL major version."
  type        = string
  default     = "17"
}

variable "multi_az" {
  description = "Multi-AZ keeps a class change down to a failover (about a minute). The autoscaler refuses to scale up a Single-AZ instance by default."
  type        = bool
  default     = true
}

variable "allocated_storage" {
  description = "Storage in GiB (gp3)."
  type        = number
  default     = 50
}

variable "maintenance_window" {
  description = "Weekly maintenance window (UTC), where the autoscaler scales down."
  type        = string
  default     = "sun:06:00-sun:06:30"
}

variable "allowed_cidr" {
  description = "CIDR allowed to reach the database on 5432. Empty = your current public IP (/32)."
  type        = string
  default     = ""
}

variable "performance_insights" {
  description = "Performance Insights (7 days free). Turn off on small burstable classes, where it may not be offered."
  type        = bool
  default     = true
}
