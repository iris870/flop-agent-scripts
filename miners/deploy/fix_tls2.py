f = "/opt/flop-miner/docker-compose.tls.yml"
s = open(f).read()

# 1. command 改为 caddy run --config（Caddyfile 方式，支持多域名）
old_cmd = '"caddy", "reverse-proxy", "--from", "<miner-host-redacted>,<miner-host-redacted>", "--to", "127.0.0.1:${SESSION_HOST_PORT:-8645}"'
new_cmd = '"caddy", "run", "--config", "/etc/caddy/Caddyfile"'
assert old_cmd in s, "NOT FOUND: old command line"
s = s.replace(old_cmd, new_cmd)

# 2. volumes 加 Caddyfile 挂载
old_vol = '    volumes:\n      - tls-data:/data\n'
new_vol = '    volumes:\n      - tls-data:/data\n      - ./Caddyfile:/etc/caddy/Caddyfile:ro\n'
assert old_vol in s, "NOT FOUND: volumes block"
s = s.replace(old_vol, new_vol)

open(f, "w").write(s)
print("OK: tls.yml -> Caddyfile mode")
