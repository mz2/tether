# Tether on Kubernetes

Run one private Tether relay in a Juju Kubernetes model with Juju 3.6.4 or
later. The charm needs a PostgreSQL relation, a relay image and a digest of
the application bearer token. It creates no ingress. Keep the application
unexposed and restrict TCP port 6420 to the intended callers.

**Use exactly one relay per database.** Each room has one in-memory owner.
Two relays could overwrite each other's snapshots. The charm stops serving
when it detects multiple units. Separate deployments need separate databases.

## Use a tested build

The Kubernetes charm workflow builds native AMD64 and ARM64 pairs on relevant
pushes to main, version tags and manual runs. Each artifact is named
`tether-<commit>-<architecture>` and kept for 14 days. The workflow never
pushes to a registry or Charmhub.

Download the artifact for your cluster from the workflow run. In the
extracted directory verify the checksums, load the tested image, then tag
and push it to a registry the cluster can read. For ARM64 substitute
`arm64` for `amd64` in the filenames and image tag.

```sh
sha256sum -c SHA256SUMS
docker load -i tether-relay_amd64.tar.gz
IMAGE="registry.example.org/internal/tether:git-$(cat revision.txt)-amd64"
docker tag "$(cat image.txt)" "$IMAGE"
docker push "$IMAGE"
```

Continue with [deployment](#deploy-in-the-intended-kubernetes-model) in
the same directory.

## Build the image and charm

Use the same checkout for both. Older images can ignore the database file
and start in memory. Choose a registry your cluster can pull from and a build
host matching the target architecture. Run from the repository root.

```sh
IMAGE="registry.example.org/internal/tether:$(git rev-parse --short HEAD)"
docker build -f relay/Dockerfile -t "$IMAGE" .
docker push "$IMAGE"

cd charm
charmcraft fetch-libs
charmcraft pack --platform amd64
```

For ARM64, use `arm64` in the pack command and charm filename. For a private
registry, arrange pull access in the target cluster before deploying. For
production, use an immutable image reference from the registry.

## Deploy in the intended Kubernetes model

Generate a random token outside the repository. Only the hex digest goes
into Juju config. Run with shell tracing off.

```sh
token_file=$(mktemp "${TMPDIR:-/tmp}/tether-token.XXXXXXXX")
openssl rand -hex 32 | tr -d '\n' > "$token_file"
test "$(wc -c < "$token_file")" -eq 64 && digest=$(sha256sum "$token_file" | cut -d' ' -f1)
```

Import the file's exact contents into the application backend's secret
store, then remove the temporary file with `rm -- "$token_file"`.

Check the selected model with `juju status`. Reuse an existing PostgreSQL
provider or deploy [Canonical's PostgreSQL K8s charm](https://canonical.com/data/postgresql/docs/latest/explanation/interfaces-and-endpoints/)
as `pg`. Only the database charm needs `--trust` in this example. Set
`ARCH` to match both the bundle and the target nodes. On an ARM64-only
cluster, an implicit AMD64 constraint can leave PostgreSQL pending.

```sh
ARCH=amd64  # or arm64
juju deploy postgresql-k8s pg --channel 16/stable --trust --constraints "arch=$ARCH"
juju deploy "./tether-k8s_${ARCH}.charm" tether --constraints "arch=$ARCH" \
  --resource relay-image="$IMAGE" --config token-sha256="$digest"
juju integrate tether:database pg:database
juju status --relations
# Once the database and relay units are active
juju ssh --container relay tether/0 wget -qO- http://127.0.0.1:6420/ready
```

The charm requests a database named after the Juju application, replacing
hyphens with underscores. The relay creates the `rooms` table. Plan database
backups and test restoring them before putting the service into use.

The charm follows the provider's TLS setting. It verifies the server using
the relation CA or system trust store when TLS is advertised. For deployments
that require encrypted database traffic, enable TLS on the provider and add
`--config require-database-tls=true` to **the initial Tether deploy**. This
blocks startup if the provider offers plaintext only. With PostgreSQL K8s
16/stable, integrate `pg:client-certificates` with your certificate provider's
`certificates` endpoint. PostgreSQL's peer certificates cover a separate
connection. Keep using a TLS proxy or encrypted mesh for the application
connection to the relay.

## Connect and operate

- The relay listens on HTTP at `tether:6420` within the namespace. Use a
  trusted internal HTTPS/WSS proxy or encrypted service mesh, and restrict
  access with network policy. Forward `Authorization` and WebSocket upgrades.
  Keep the raw credential on the application backend. It grants access to
  **all rooms**. See [application credentials](../relay/README.md#application-credentials).
- `GET /health` checks liveness. `GET /ready` returns 503 when the relay
  cannot read the rooms table. Both probes accept anonymous requests.
  During a database outage, existing rooms retry saves. Edits held only in
  memory can be lost on restart. Presence is ephemeral.
- The charm writes relation credentials to a mode 0400 file owned by the
  relay user. Endpoint, password and CA changes restart the relay. Losing the
  relation stops the relay and removes the file. Check `juju status` and
  `juju debug-log --include tether/0` if startup stalls.
- Rotate the application token by preparing the new backend secret and
  running `juju config tether token-sha256="$new_digest"`. Coordinate the
  cutover with the backend. The relay restarts and clients must reconnect.
  To adjust the per-room connection cap, use `juju config tether max-connections=16`
  (default 8).

## Validate a rollout

Use a disposable model with synthetic documents. These checks ran on
MicroK8s 1.34 with Juju 3.6.31, PostgreSQL K8s 16/stable and the ARM64 bundle.

1. Check that the service is a ClusterIP. Call `GET /ready` and expect 200.
   An unauthenticated `PUT /actors` should return 401.
2. Connect with a test application, write a distinctive document and
   disconnect. Wait for a successful save before restarting anything.
3. Rotate the application token. Verify that the old credential gets 401
   and that a fresh client using the new credential can read the document.
4. Replace the relay pod in the test namespace. Wait for a different pod
   UID and a successful readiness check. Read the stored document again
   with a fresh client to rule out a cached copy.
5. In a test model that starts with plaintext PostgreSQL, require TLS and
   check that the unit blocks. Integrate the client certificate provider
   and wait for recovery. Verify that the document is still readable.
6. In the disposable model only, remove the database relation. Check that
   the relay stops and `/app/data/postgres.json` disappears. Wait for the
   old relation to disappear from `juju status --relations` before integrating
   again. Verify readiness and document contents with the new credentials.

## Test locally

From this directory, with Python 3.12 and Charmcraft installed, run the
operator tests. The pinned interface library matches the database relation
used by `postgresql-k8s` 16/stable.

```sh
charmcraft fetch-libs
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-dev.txt
ruff check src tests
ruff format --check src tests
pytest -q tests/test_charm.py
```

To test the release command and configuration with PostgreSQL 16, Docker
and OpenSSL, run the following from the same directory. The test uses a
temporary network, checks bearer authentication, writes a Loro update during
an outage and verifies the restored document after restarting the relay.

```sh
docker build -f ../relay/Dockerfile -t tether-charm-test:local ..
TETHER_TEST_IMAGE=tether-charm-test:local pytest -q tests/test_image.py
```
