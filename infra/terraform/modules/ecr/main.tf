resource "aws_ecr_repository" "serving" {
  name = "${var.project_name}-serving"
  image_scanning_configuration { scan_on_push = true }
  force_delete = true
}
output "repository_url" { value = aws_ecr_repository.serving.repository_url }
