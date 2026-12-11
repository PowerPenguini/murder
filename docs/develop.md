# Developing Murder

## Releases

A tag `v*` pushed to GitHub runs the Release workflow: the checks CI runs,
then `murder` for Linux on amd64 and arm64 (`murder version` names the
tag), `install.sh`, and `SHA256SUMS` of the three, published as the
release, each file attested as built by the workflow from the tag (the
README says how to check one: name the workflow and the tag, as an
attestation of the repository alone may come from another workflow or
branch). It also installs the build with its own `install.sh` before
publishing. Run by hand (Actions, Release, Run workflow), it builds the
same files and keeps them as the run's artifact, publishing nothing.

```bash
git tag v0.1.0 && git push origin v0.1.0
```

## Tests

```bash
go test ./...                                   # unit tests
go test -tags docker -count=1 ./integration     # full tenant lifecycle on the local Docker engine
go test -tags 'docker pebble' -count=1 -run Pebble ./integration   # a tenant's domain's certificate from Pebble
test/vm/go-test.sh ./internal/volume            # ZFS driver tests inside a throwaway VM
make -C test/hetzner up deploy cluster smoke TOKEN_FILE=path   # a real cluster on Hetzner Cloud
make -C test/hetzner down                       # delete it (servers bill by the hour)
```

**The Hetzner cluster:** three nodes in three locations (fsn1, nbg1,
hel1) on one private network, each with a volume for its ZFS pool, and the
test app as tenant `t-<node>` on each. `smoke` reads every tenant through
every edge; `nodes.sh load SECONDS` keeps reading while you run `nodes.sh
upgrade`, `make spare` (a fourth, bigger node) and `murder cluster
replace`, or switch a node off. The token file holds a Hetzner Cloud
project token with read and write access.

**What the Docker test does:** it builds a tiny scratch image and runs a tenant
through Murder's real components:
- create, then route through the edge;
- write data, then change the image and keep the data;
- restart the agent and adopt the container;
- suspend and resume;
- archive, restore with the data, purge.

**Plugins.** The tests of `internal/plugins` build Murder's plugins
(`plugins/openai`, `plugins/here`, `plugins/gus`), `internal/plugins/testdata/plugin`
and `examples/plugins/anthropic` with the Go they run with, and run them
as their containers would, on sockets below `/tmp` (a unix socket's path
holds 108 bytes), the edge between a tenant and a provider of the test's.
The plugin test below builds the test plugin into an image, with its
manifest as its label, and `plugins/openai` from `plugins/Dockerfile`, as
a release does. The test of the sockets' tmpfs mounts as root; CI runs it in a
privileged container:

```bash
CGO_ENABLED=0 go test -c -o pluginhost.test ./internal/pluginhost
docker run --rm --privileged --tmpfs /run -e MURDER_TEST_MOUNTS=1 -e TMPDIR=/run \
  -v "$PWD/pluginhost.test:/pluginhost.test:ro" busybox /pluginhost.test -test.run Tmpfs -test.v
```

With `MURDER_TEST_GUS=1`, a test of `internal/plugins` logs in to GUS's
own test service and finds GUS by its NIP, through the edge.

**The plugin test** has a tenant's container reach a plugin at its
network's gateway. A host firewall of its own, such as ufw, may drop that:
the test then skips. Set `MURDER_IT_PLUGINS_PORT` to a port it lets in to
run it.

**What the Pebble test does:** it runs Pebble (Let's Encrypt's ACME test
server) and pebble-challtestsrv (its DNS, every name at the loopback) in
Docker on the host's network, and a tenant on Docker as above. It adds a
domain through the API, and a pass of the leader's manager checks its DNS,
orders its certificate, which Pebble validates over HTTP-01 at the edge's
plain port, and stores it. The edge, following the agent's routes, serves
it by SNI (checked against Pebble's root), the request reaches the tenant
over HTTPS, and plain HTTP redirects. A second manager, as a new leader,
then renews it with the account the state holds, and the edge serves the
new certificate; removing the domain stops routing it.
