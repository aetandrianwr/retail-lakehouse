# Private network for the MySQL source and JDBC Glue jobs.
resource "aws_vpc" "source" {
  cidr_block           = "10.42.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
}
resource "aws_subnet" "private" {
  count             = 2
  vpc_id            = aws_vpc.source.id
  cidr_block        = cidrsubnet(aws_vpc.source.cidr_block, 8, count.index)
  availability_zone = data.aws_availability_zones.available.names[count.index]
}
resource "aws_route_table" "private" {
  vpc_id = aws_vpc.source.id
}
resource "aws_route_table_association" "private" {
  count          = 2
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private.id
}
resource "aws_security_group" "glue" {
  name_prefix = "${var.project}-glue-"
  vpc_id      = aws_vpc.source.id
  ingress {
    from_port = 0
    to_port   = 0
    protocol  = "-1"
    self      = true
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}
resource "aws_security_group" "mysql" {
  name_prefix = "${var.project}-mysql-"
  vpc_id      = aws_vpc.source.id
  ingress {
    from_port       = 3306
    to_port         = 3306
    protocol        = "tcp"
    security_groups = [aws_security_group.glue.id]
  }
}
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.source.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.private.id]
}
resource "aws_vpc_endpoint" "api" {
  for_each            = toset(["glue", "logs", "sts"])
  vpc_id              = aws_vpc.source.id
  service_name        = "com.amazonaws.${var.region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  private_dns_enabled = true
  subnet_ids          = [aws_subnet.private[0].id]
  security_group_ids  = [aws_security_group.glue.id]
}
resource "aws_db_subnet_group" "source" {
  name       = "${var.project}-mysql"
  subnet_ids = aws_subnet.private[*].id
}
resource "random_password" "mysql" {
  length  = 32
  special = false
}
resource "aws_db_instance" "source" {
  identifier                      = "${var.project}-mysql"
  engine                          = "mysql"
  engine_version                  = var.db_engine_version
  engine_lifecycle_support        = "open-source-rds-extended-support-disabled"
  instance_class                  = var.db_instance_class
  allocated_storage               = 20
  storage_type                    = "gp3"
  storage_encrypted               = true
  db_name                         = "classicmodels"
  username                        = "project_admin"
  password                        = random_password.mysql.result
  port                            = 3306
  publicly_accessible             = false
  multi_az                        = false
  db_subnet_group_name            = aws_db_subnet_group.source.name
  vpc_security_group_ids          = [aws_security_group.mysql.id]
  backup_retention_period         = 0
  skip_final_snapshot             = true
  delete_automated_backups        = true
  deletion_protection             = false
  apply_immediately               = true
}
resource "aws_glue_connection" "mysql" {
  name            = "${var.project}-mysql"
  connection_type = "JDBC"
  connection_properties = {
    JDBC_CONNECTION_URL = "jdbc:mysql://${aws_db_instance.source.endpoint}/classicmodels?sslMode=REQUIRED"
    USERNAME            = aws_db_instance.source.username
    PASSWORD            = random_password.mysql.result
    JDBC_ENFORCE_SSL    = "true"
  }
  physical_connection_requirements {
    availability_zone      = aws_subnet.private[0].availability_zone
    subnet_id              = aws_subnet.private[0].id
    security_group_id_list = [aws_security_group.glue.id]
  }
}
