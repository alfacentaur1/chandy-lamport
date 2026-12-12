# Caddy with the Cloudflare DNS module, for Let's Encrypt certificates
# through the DNS-01 challenge (VIEWER_TLS=cloudflare): the viewer can
# then have a real certificate on a private IP. Build and use it:
#   docker build -t chandy-caddy-cloudflare deploy/caddy
#   VIEWER_IMAGE=chandy-caddy-cloudflare   (in .env)
FROM caddy:2-builder AS builder
RUN xcaddy build --with github.com/caddy-dns/cloudflare

FROM caddy:2
COPY --from=builder /usr/bin/caddy /usr/bin/caddy
