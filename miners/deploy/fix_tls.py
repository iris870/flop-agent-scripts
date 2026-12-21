f = "/opt/flop-miner/docker-compose.tls.yml"
s = open(f).read()
old = '"${SESSION_PUBLIC_HOST:?set the public DNS name of this miner\'s session endpoint}"'
new = '"<miner-host-redacted>,<miner-host-redacted>"'
assert old in s, "NOT FOUND: original --from fragment"
s = s.replace(old, new)
open(f, "w").write(s)
print("OK: tls.yml -> dual domain")
