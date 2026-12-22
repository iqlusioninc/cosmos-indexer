# Optional second read route for the popup while a pool is being drained.
# Uses the existing tunnels, health checks and pools in a different order.
variable "read_backup" {
  type        = bool
  default     = false
  description = "Allow the SDK to retry sync and stream reads on a separate hostname."
}

locals {
  backup = "backup.${var.zone}"
  backup_routes = {
    for code, order in local.routes : code => concat(slice(order, 1, length(order)), [order[0]])
  }
  read_hosts = var.read_backup ? [local.api, local.backup] : [local.api]
  auth_match = "http.host eq ${jsonencode(local.auth)}"
  api_match  = "http.host in {${join(" ", [for host in local.read_hosts : jsonencode(host)])}}"
}

resource "cloudflare_load_balancer" "backup" {
  count           = var.publish && var.read_backup ? 1 : 0
  zone_id         = var.zone_id
  name            = local.backup
  proxied         = true
  enabled         = true
  steering_policy = "geo"
  default_pools   = local.backup_routes["default"]
  fallback_pool   = local.backup_routes["default"][0]
  region_pools    = { for code, pools in local.backup_routes : code => pools if code != "default" }
  depends_on      = [cloudflare_load_balancer.edge]
}
