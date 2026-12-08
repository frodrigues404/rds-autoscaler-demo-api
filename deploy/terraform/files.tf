# Files for the rest of the demo: the API connection settings and the
# autoscaler policy of this database.

resource "local_sensitive_file" "env" {
  filename        = "${path.module}/../../.env"
  file_permission = "0600"
  # target_session_attrs=read-write: after a failover, never stay connected
  # to a node that is not the writable primary.
  content = <<-EOT
    DATABASE_URL=postgres://app:${random_password.db.result}@${aws_db_instance.this.address}:5432/orders?sslmode=require&target_session_attrs=read-write
    DB_INSTANCE_ID=${aws_db_instance.this.identifier}
    AWS_REGION=${var.region}
  EOT
}

resource "local_file" "scaler_policy" {
  filename        = "${path.module}/../../scaler-policy/${var.name}.json"
  file_permission = "0644"
  # Demo rules: faster than the autoscaler defaults (CPU >= 85% for 20 min)
  # so the scale up shows within the load test. Starts in simulation.
  content = <<-EOT
    {
      "db_instance_id": "${aws_db_instance.this.identifier}",
      "enabled": true,
      "mode": "simulation",
      "baseline_class": "${var.instance_class}",
      "max_steps_up": 2,
      "max_steps_down": 2,
      "apply_immediately": true,
      "cooldown_minutes": 15,
      "scale_up": {
        "cpu": [
          {"above_pct": 80, "minutes": 10},
          {"above_pct": 95, "minutes": 5}
        ],
        "memory": [
          {"above_pct": 90, "minutes": 15}
        ],
        "connections": [
          {"above_pct": 90, "minutes": 5}
        ]
      },
      "scale_down": {
        "cpu": {"below_pct": 30, "minutes": 120},
        "connections": {"below_pct": 50, "minutes": 120},
        "swap": {"max_mb": 64, "minutes": 120},
        "free_memory": {"above_pct": 25, "minutes": 120}
      }
    }
  EOT
}
