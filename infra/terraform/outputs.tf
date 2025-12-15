output "vpc_id" { value = module.vpc.vpc_id }
output "private_subnet_ids" { value = module.vpc.private_subnet_ids }
output "public_subnet_ids" { value = module.vpc.public_subnet_ids }
output "s3_data_bucket" { value = module.s3.data_bucket }
output "msk_bootstrap_brokers" { value = module.msk.bootstrap_brokers }
output "redis_endpoint" { value = module.redis.primary_endpoint }
output "ecr_repo_url" { value = module.ecr.repository_url }
