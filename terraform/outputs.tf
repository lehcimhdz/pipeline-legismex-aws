output "rds_endpoint" {
  description = "Endpoint completo (host:puerto) para usar en la connection string de Airflow"
  value       = aws_db_instance.airflow.endpoint
}

output "rds_host" {
  description = "Hostname del RDS (sin puerto)"
  value       = aws_db_instance.airflow.address
}

output "airflow_db_connection" {
  description = "Connection string lista para AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"
  value       = "postgresql+psycopg2://${var.db_username}:${var.db_password}@${aws_db_instance.airflow.endpoint}/airflow"
  sensitive   = true
}
