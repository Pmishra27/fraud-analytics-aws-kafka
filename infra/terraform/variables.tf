variable "project_name" {
  description = "Project name prefix"
  type        = string
  default     = "fraud-analytics"
}

variable "region" {
  description = "AWS region"
  type        = string
  default     = "ap-south-1"
}

variable "vpc_cidr" {
  type        = string
  default     = "10.30.0.0/16"
}

variable "public_subnets" {
  type        = list(string)
  default     = ["10.30.1.0/24","10.30.2.0/24"]
}

variable "private_subnets" {
  type        = list(string)
  default     = ["10.30.11.0/24","10.30.12.0/24"]
}
