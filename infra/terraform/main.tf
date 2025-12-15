module "vpc" {
  source          = "./modules/vpc"
  project_name    = var.project_name
  vpc_cidr        = var.vpc_cidr
  public_subnets  = var.public_subnets
  private_subnets = var.private_subnets
}

module "s3" {
  source       = "./modules/s3"
  project_name = var.project_name
}

module "redis" {
  source          = "./modules/redis"
  project_name    = var.project_name
  subnet_ids      = module.vpc.private_subnet_ids
  vpc_id          = module.vpc.vpc_id
}

module "ecr" {
  source       = "./modules/ecr"
  project_name = var.project_name
}

module "msk" {
  source             = "./modules/msk"
  project_name       = var.project_name
  subnet_ids         = module.vpc.private_subnet_ids
  security_group_id  = module.vpc.default_sg_id
}
