terraform {
  required_version = ">= 1.5, < 2.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { Project = var.project }
  }
}

data "aws_caller_identity" "current" {}
data "aws_availability_zones" "available" { state = "available" }
data "aws_partition" "current" {}

variable "region" {
  type    = string
  default = "us-east-1"
}
variable "project" {
  type    = string
  default = "retail-lakehouse"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,21}[a-z0-9]$", var.project))
    error_message = "Use 4-23 lowercase letters, numbers, or hyphens, starting with a letter."
  }
}
variable "operator_arn" {
  type        = string
  description = "Stable IAM user or role ARN of the project operator (not an STS session ARN)."
}
variable "db_instance_class" {
  type    = string
  default = "db.t4g.micro"
}
variable "db_engine_version" {
  type    = string
  default = "8.4"
}
locals {
  account = data.aws_caller_identity.current.account_id
  prefix  = "${var.project}-${local.account}-${var.region}"
  catalog_prefix = replace(var.project, "-", "_")
  curated_db      = "${local.catalog_prefix}_curated_zone"
  presentation_db = "${local.catalog_prefix}_presentation_zone"
}
