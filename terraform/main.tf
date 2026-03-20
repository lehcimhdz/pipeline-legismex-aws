terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

# Obtiene todas las subnets del VPC (RDS requiere mínimo 2 AZs en el subnet group)
data "aws_subnets" "vpc_subnets" {
  filter {
    name   = "vpc-id"
    values = [var.vpc_id]
  }
}

# Security group: solo permite PostgreSQL desde la IP privada del EC2
resource "aws_security_group" "rds" {
  name        = "legismex-rds-sg"
  description = "PostgreSQL access from Airflow EC2"
  vpc_id      = var.vpc_id

  ingress {
    from_port   = 5432
    to_port     = 5432
    protocol    = "tcp"
    cidr_blocks = ["${var.ec2_private_ip}/32"]
    description = "Airflow EC2"
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name    = "legismex-rds-sg"
    Project = "legismex"
  }
}

# Subnet group para RDS
resource "aws_db_subnet_group" "airflow" {
  name       = "legismex-airflow-subnet-group"
  subnet_ids = data.aws_subnets.vpc_subnets.ids

  tags = {
    Name    = "legismex-airflow-subnet-group"
    Project = "legismex"
  }
}

# Instancia RDS PostgreSQL
resource "aws_db_instance" "airflow" {
  identifier        = "legismex-airflow"
  engine            = "postgres"
  engine_version    = "15"
  instance_class    = "db.t3.micro"
  allocated_storage = 20
  storage_type      = "gp2"

  db_name  = "airflow"
  username = var.db_username
  password = var.db_password

  db_subnet_group_name   = aws_db_subnet_group.airflow.name
  vpc_security_group_ids = [aws_security_group.rds.id]

  publicly_accessible = false
  multi_az            = false

  # Backups automáticos diarios, retenidos 7 días
  backup_retention_period = 7
  backup_window           = "03:00-04:00"
  maintenance_window      = "Mon:04:00-Mon:05:00"

  # Protección contra borrado accidental
  deletion_protection       = true
  skip_final_snapshot       = false
  final_snapshot_identifier = "legismex-airflow-final-snapshot"

  tags = {
    Name    = "legismex-airflow"
    Project = "legismex"
  }
}
