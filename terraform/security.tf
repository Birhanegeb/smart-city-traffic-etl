resource "aws_security_group" "traffic_sg" {

  name = "smart-city-traffic-sg"

  # SSH
  ingress {
    from_port = 22
    to_port   = 22
    protocol  = "tcp"

    cidr_blocks = [
      var.allowed_cidr
    ]
  }

  # Airflow
  ingress {
    from_port = 8080
    to_port   = 8080
    protocol  = "tcp"

    cidr_blocks = [
      var.allowed_cidr
    ]
  }

  # Superset
  ingress {
    from_port = 8088
    to_port   = 8088
    protocol  = "tcp"

    cidr_blocks = [
      var.allowed_cidr
    ]
  }

  egress {
    from_port = 0
    to_port   = 0
    protocol  = "-1"

    cidr_blocks = [
      "0.0.0.0/0"
    ]
  }
}