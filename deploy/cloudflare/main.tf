terraform {
  required_version = ">= 1.6"
  required_providers {
    cloudflare = {
      source  = "cloudflare/cloudflare"
      version = "~> 5.0"
    }
  }
}

# CLOUDFLARE_API_TOKEN is read by the provider. No credentials in input files.
variable "account_id" { type = string }
variable "zone_id" { type = string }
variable "zone" {
  type = string
  validation {
    condition     = can(regex("^[a-z0-9.-]+$", var.zone))
    error_message = "Use the DNS zone without a scheme."
  }
}
variable "name" {
  type    = string
  default = "cosmos-indexer"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,36}[a-z0-9]$", var.name))
    error_message = "Choose a short lower case name."
  }
}
variable "monitor_interval" {
  type    = number
  default = 60
  validation {
    condition     = var.monitor_interval >= 10
    error_message = "Verify the minimum monitor interval for your Cloudflare plan."
  }
}
variable "metros" {
  description = "Hostnames are inventory labels. Each gets a separate tunnel."
  type        = map(list(string))
  validation {
    condition = length(var.metros) > 1 && alltrue([
      for ids in values(var.metros) : length(ids) > 0
    ]) && length(distinct(flatten(values(var.metros)))) == length(flatten(values(var.metros)))
    error_message = "Use at least two metros with globally unique hosts."
  }
}
variable "priorities" {
  description = "Cloudflare region codes to ordered metro lists. Include a default list."
  type        = map(list(string))
  validation {
    condition = contains(keys(var.priorities), "default") && alltrue([
      for p in values(var.priorities) : length(p) > 1 && length(distinct(p)) == length(p)
    ])
    error_message = "Every route needs a primary and at least one distinct backup."
  }
}
variable "manage_zone_policy" {
  description = "Only enable on a dedicated zone. There is one entrypoint per phase per zone."
  type        = bool
  default     = false
}
variable "publish" {
  description = "Expose the public archive and load balancer after testing nodes and zone rules."
  type        = bool
  default     = false
}
variable "external_policy_ready" {
  description = "An existing zone owner has installed equivalent rules separately."
  type        = bool
  default     = false
}

locals {
  api    = "edge.${var.zone}"
  cdn    = "assets.${var.zone}"
  auth   = "access.${var.zone}"
  hosts  = toset(flatten(values(var.metros)))
  routes = { for region, order in var.priorities : region => [for metro in order : cloudflare_load_balancer_pool.metro[metro].id] }
}

resource "cloudflare_r2_bucket" "store" {
  for_each   = toset(["checkpoints", "public"])
  account_id = var.account_id
  name       = "${var.name}-${each.key}"
  lifecycle { prevent_destroy = true }
}

resource "cloudflare_r2_custom_domain" "assets" {
  count       = var.publish ? 1 : 0
  account_id  = var.account_id
  zone_id     = var.zone_id
  domain      = local.cdn
  bucket_name = cloudflare_r2_bucket.store["public"].name
  enabled     = true
  min_tls     = "1.2"
  depends_on  = [cloudflare_ruleset.cache]
}

resource "cloudflare_zero_trust_tunnel_cloudflared" "host" {
  for_each   = local.hosts
  account_id = var.account_id
  name       = "${var.name}-${each.key}"
  config_src = "cloudflare"
}

resource "cloudflare_zero_trust_tunnel_cloudflared_config" "host" {
  for_each   = cloudflare_zero_trust_tunnel_cloudflared.host
  account_id = var.account_id
  tunnel_id  = each.value.id
  config = {
    ingress = [
      { hostname = local.api, path = "^/metrics.*", service = "http_status:404" },
      { hostname = local.api, path = "^/(healthz|v1/.*)$", service = "http://127.0.0.1:8080" },
      { service = "http_status:404" }
    ]
  }
}

resource "cloudflare_load_balancer_monitor" "ready" {
  account_id     = var.account_id
  description    = "${var.name} ordered replication readiness"
  allow_insecure = false
  header         = { Host = [local.api] }
  type           = "https"
  method         = "GET"
  port           = 443
  path           = "/healthz"
  expected_codes = "200"
  interval       = var.monitor_interval
  timeout        = 3
  retries        = 1
}

resource "cloudflare_load_balancer_pool" "metro" {
  for_each        = var.metros
  account_id      = var.account_id
  name            = "${var.name}-${each.key}"
  monitor         = cloudflare_load_balancer_monitor.ready.id
  minimum_origins = 1
  enabled         = true
  origins = [for id in each.value : {
    name    = id
    address = "${cloudflare_zero_trust_tunnel_cloudflared.host[id].id}.cfargotunnel.com"
    header  = { host = [local.api] }
    enabled = true
  }]
  depends_on = [cloudflare_zero_trust_tunnel_cloudflared_config.host]
}

resource "cloudflare_load_balancer" "edge" {
  count           = var.publish ? 1 : 0
  zone_id         = var.zone_id
  name            = local.api
  proxied         = true
  enabled         = true
  steering_policy = "geo"
  default_pools   = local.routes["default"]
  fallback_pool   = local.routes["default"][0]
  region_pools    = { for code, pools in local.routes : code => pools if code != "default" }
  lifecycle {
    precondition {
      condition     = var.manage_zone_policy || var.external_policy_ready
      error_message = "Configure WAF, rate limits and cache isolation first."
    }
  }
  depends_on = [cloudflare_ruleset.firewall, cloudflare_ruleset.rate, cloudflare_ruleset.cache, cloudflare_zone_setting.h3]
}

output "tunnels" {
  description = "Issue a per-host token through the dashboard or API. Keep tokens out of state."
  value       = { for host, tunnel in cloudflare_zero_trust_tunnel_cloudflared.host : host => tunnel.id }
}
output "buckets" { value = { for kind, bucket in cloudflare_r2_bucket.store : kind => bucket.name } }
