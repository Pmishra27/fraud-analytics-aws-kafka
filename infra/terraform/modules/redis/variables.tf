variable "project_name" { type=string }
variable "subnet_ids" { type=list(string) }
variable "vpc_id" { type=string }
variable "sg_id" { type=string default=null }
