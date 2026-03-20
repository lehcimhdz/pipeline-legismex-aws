variable "aws_region" {
  description = "Región AWS"
  type        = string
  default     = "us-east-2"
}

variable "vpc_id" {
  description = "ID del VPC donde vive el EC2"
  type        = string
  default     = "vpc-0356fd4757c4ccfb8"
}

variable "ec2_private_ip" {
  description = "IP privada del EC2 que corre Airflow"
  type        = string
  default     = "172.31.41.48"
}

variable "db_username" {
  description = "Usuario master de RDS"
  type        = string
  default     = "airflow"
}

variable "db_password" {
  description = "Contraseña master de RDS"
  type        = string
  sensitive   = true
}
