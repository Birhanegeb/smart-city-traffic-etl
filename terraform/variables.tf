variable "aws_region" {
  description = "AWS deployment region"
  default     = "eu-central-1"
}


variable "instance_type" {
  description = "EC2 instance size"
  default     = "t3.small"
}


variable "public_key_path" {
  default = "~/.ssh/smart-city-key.pub"
}


variable "repo_url" {
  description = "GitHub repository"
  default     = "https://github.com/Birhanegeb/smart-city-traffic-etl.git"
}


variable "allowed_cidr" {
  description = "Your public IP in CIDR form (e.g. 203.0.113.7/32), the only source allowed to reach SSH, Airflow and Superset"
  type        = string

  validation {
    condition     = can(cidrhost(var.allowed_cidr, 0)) && !endswith(var.allowed_cidr, "/0")
    error_message = "allowed_cidr must be a valid CIDR block such as 203.0.113.7/32, and must not open the ports to the whole internet."
  }
}
