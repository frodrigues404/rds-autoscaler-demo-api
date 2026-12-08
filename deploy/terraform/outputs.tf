output "db_instance_id" {
  value = aws_db_instance.this.identifier
}

output "endpoint" {
  value = aws_db_instance.this.address
}

output "region" {
  value = var.region
}

output "allowed_cidr" {
  value = local.allowed_cidr
}
