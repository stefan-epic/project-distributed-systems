# AWS deployment for the AWS Academy Learner Lab (us-east-1): every store node and every gateway
# on its own EC2 instance, the store nodes spread over three availability zones, and a bench
# instance that runs the load generator, Prometheus, Grafana and the web server for the client.
# The instances build the same Docker images as Docker Compose from the source in an S3 bucket.
#   terraform init && terraform apply      then see the outputs and README.md
#   terraform destroy

terraform {
  required_providers {
    aws     = { source = "hashicorp/aws", version = "~> 6.0" }
    archive = { source = "hashicorp/archive", version = "~> 2.7" }
    tls     = { source = "hashicorp/tls", version = "~> 4.0" }
  }
}

provider "aws" {
  region = "us-east-1"
}

variable "instance_type" {
  type    = string
  default = "t3.medium"
}

variable "bench_instance_type" {
  type    = string
  default = "t3.large"
}

# who may open the game, Grafana and ssh; e.g. "203.0.113.7/32" for one address
variable "allowed_cidr" {
  type    = string
  default = "0.0.0.0/0"
}

locals {
  azs = ["us-east-1a", "us-east-1b", "us-east-1c"]
  # host number = last part of the fixed private IP in the default subnet of the zone
  nodes = {
    store1   = { kind = "store", az = "us-east-1a", host = 11 }
    store2   = { kind = "store", az = "us-east-1b", host = 12 }
    store3   = { kind = "store", az = "us-east-1c", host = 13 }
    store4   = { kind = "store", az = "us-east-1a", host = 14 }
    store5   = { kind = "store", az = "us-east-1b", host = 15 }
    gateway1 = { kind = "gateway", az = "us-east-1a", host = 21 }
    gateway2 = { kind = "gateway", az = "us-east-1b", host = 22 }
  }
  ip       = { for id, n in local.nodes : id => cidrhost(data.aws_subnet.zone[n.az].cidr_block, n.host) }
  bench_ip = cidrhost(data.aws_subnet.zone["us-east-1c"].cidr_block, 30)
  seeds    = join(",", [for id in ["store1", "store2", "store3"] : "${id}=http://${local.ip[id]}:7000"])

  container_env = {
    store = { for id, n in local.nodes : id => join("\n", [
      "NODE_ID=${id}",
      "NODE_URL=http://${local.ip[id]}:7000",
      "DATA_DIR=/data",
      "WAL_SYNC=fsync",
      "N=3",
      "SEEDS=${local.seeds}",
    ]) if n.kind == "store" }
    gateway = { for id, n in local.nodes : id => join("\n", [
      "GATEWAY_ID=${id}",
      "STORE_URLS=${join(",", [for s in ["store1", "store2", "store3"] : "http://${local.ip[s]}:7000"])}",
      "STORE_W=2",
      "VARIANT=strict",
      "PEERS=${join(",", [for g in ["gateway1", "gateway2"] : "${g}|ws://${aws_eip.gateway[g].public_ip}:8080|http://${local.ip[g]}:8080/health"])}",
    ]) if n.kind == "gateway" }
  }

  hosts = merge(
    { for id, n in local.nodes : id => { ip = local.ip[id] } if n.kind == "store" },
    { for g in ["gateway1", "gateway2"] : g => { ip = local.ip[g], public = aws_eip.gateway[g].public_ip } },
  )
}

data "aws_subnet" "zone" {
  for_each          = toset(local.azs)
  availability_zone = each.key
  default_for_az    = true
}

data "aws_ami" "al2023" {
  most_recent = true
  owners      = ["amazon"]
  filter {
    name   = "name"
    values = ["al2023-ami-2023*-x86_64"]
  }
}

resource "aws_security_group" "nlam" {
  name = "nlam"

  ingress {
    description = "ssh"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [var.allowed_cidr]
  }
  ingress {
    description = "gateways (WebSocket)"
    from_port   = 8080
    to_port     = 8080
    protocol    = "tcp"
    cidr_blocks = [var.allowed_cidr]
  }
  ingress {
    description = "client web server"
    from_port   = 8000
    to_port     = 8000
    protocol    = "tcp"
    cidr_blocks = [var.allowed_cidr]
  }
  ingress {
    description = "Grafana"
    from_port   = 3000
    to_port     = 3000
    protocol    = "tcp"
    cidr_blocks = [var.allowed_cidr]
  }
  ingress {
    description = "everything between the instances of this group"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    self        = true
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# The gateways need fixed public addresses: they tell the browsers where to reconnect
resource "aws_eip" "gateway" {
  for_each = toset(["gateway1", "gateway2"])
  domain   = "vpc"
  tags     = { Name = "nlam-${each.key}" }
}

resource "aws_eip_association" "gateway" {
  for_each      = aws_eip.gateway
  instance_id   = aws_instance.node[each.key].id
  allocation_id = each.value.id
}

# Key for ssh from the bench instance to the other instances (stack.ts, svc.sh)
resource "tls_private_key" "internal" {
  algorithm = "ED25519"
}

data "archive_file" "src" {
  type        = "zip"
  source_dir  = "${path.module}/../.."
  output_path = "${path.module}/.build/src.zip"
  excludes = [
    ".git/**", "node_modules/**", "**/node_modules/**", "report/**", "results/**",
    "deploy/aws/.build/**", "deploy/aws/.terraform/**", "deploy/aws/terraform.tfstate*", "deploy/aws/.terraform.lock.hcl",
    "**/data/**", "**/*.wal",
  ]
}

resource "aws_s3_bucket" "src" {
  bucket_prefix = "nlam-src-"
  force_destroy = true
}

resource "aws_s3_object" "src" {
  bucket = aws_s3_bucket.src.id
  key    = "src.zip"
  source = data.archive_file.src.output_path
  etag   = data.archive_file.src.output_md5
}

resource "aws_instance" "node" {
  for_each               = local.nodes
  ami                    = data.aws_ami.al2023.id
  instance_type          = var.instance_type
  key_name               = "vockey"
  iam_instance_profile   = "LabInstanceProfile"
  subnet_id              = data.aws_subnet.zone[each.value.az].id
  private_ip             = local.ip[each.key]
  vpc_security_group_ids = [aws_security_group.nlam.id]
  tags                   = { Name = "nlam-${each.key}" }
  depends_on             = [aws_s3_object.src]

  user_data_replace_on_change = true
  user_data = replace(templatefile("${path.module}/node.sh.tftpl", {
    service       = each.key
    kind          = each.value.kind
    port          = each.value.kind == "store" ? 7000 : 8080
    docker_opts   = each.value.kind == "store" ? "--cap-add NET_ADMIN -v /data:/data" : ""
    container_env = local.container_env[each.value.kind][each.key]
    bucket        = aws_s3_bucket.src.id
    ssh_key       = tls_private_key.internal.public_key_openssh
    svc_sh        = base64encode(file("${path.module}/svc.sh"))
  }), "\r", "")
}

resource "aws_instance" "bench" {
  ami                    = data.aws_ami.al2023.id
  instance_type          = var.bench_instance_type
  key_name               = "vockey"
  iam_instance_profile   = "LabInstanceProfile"
  subnet_id              = data.aws_subnet.zone["us-east-1c"].id
  private_ip             = local.bench_ip
  vpc_security_group_ids = [aws_security_group.nlam.id]
  tags                   = { Name = "nlam-bench" }
  depends_on             = [aws_s3_object.src]

  root_block_device {
    volume_size = 20
  }

  user_data_replace_on_change = true
  user_data = replace(templatefile("${path.module}/bench.sh.tftpl", {
    bucket        = aws_s3_bucket.src.id
    ssh_key       = tls_private_key.internal.private_key_openssh
    hosts_json    = jsonencode(local.hosts)
    client_config = join(",", [for g in ["gateway1", "gateway2"] : "${aws_eip.gateway[g].public_ip}:8080"])
    prometheus = yamlencode({
      global = { scrape_interval = "1s", scrape_timeout = "900ms" }
      scrape_configs = [for kind, port in { gateway = 8080, store = 7000 } : {
        job_name = kind
        # instance keeps the service name, as in Docker Compose
        static_configs = [for id, n in local.nodes : { targets = ["${local.ip[id]}:${port}"], labels = { instance = "${id}:${port}" } } if n.kind == kind]
      }]
    })
  }), "\r", "")
}

output "bench" {
  value = "ssh -i labsuser.pem ec2-user@${aws_instance.bench.public_ip}"
}

output "game" {
  value = "http://${aws_instance.bench.public_ip}:8000"
}

output "grafana" {
  value = "http://${aws_instance.bench.public_ip}:3000"
}

output "private_ips" {
  value = merge(local.ip, { bench = local.bench_ip })
}
