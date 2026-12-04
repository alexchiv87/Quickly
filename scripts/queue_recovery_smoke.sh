#!/usr/bin/env bash
# Exercise the checkout's recovery routes with the image's runtime dependencies.
# No app lifespan, scheduler, provider calls, credentials or published ports.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="${1:-quickly-under-test:local}"
POSTGRES_IMAGE=postgres@sha256:23799e521dee9265a8b388ecf3bc0f1eaa34b95be67f5a76af4f8f6adb44c720
TMP=$(mktemp -d)
DB="quickly-recovery-db-${TMP##*/}"
APP="quickly-recovery-test-${TMP##*/}"
DB_CREATED=0

cleanup() {
	local rc=$?
	# Foreground docker run normally removes APP; interruption can leave it alive.
	if docker container inspect "$APP" >/dev/null 2>&1; then
		docker rm -f "$APP" >/dev/null || rc=1
	fi
	if [ "$DB_CREATED" = 1 ]; then
		docker rm -f "$DB" >/dev/null || rc=1
	fi
	rm -rf "$TMP"
	exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Mount a frozen, credentials-free source snapshot; never mount a checkout's .git
# or local .env. The boot gate separately exercises the built image itself.
cp -a "$ROOT/app" "$ROOT/tests" "$ROOT/smoke_test" "$TMP/"
mkdir "$TMP/logs"
DB_CREATED=1 # A lost docker acknowledgement must still enter cleanup.
docker run --rm -d --name "$DB" --network none --read-only \
	--memory 256m --cpus 1 --pids-limit 64 \
	--tmpfs /var/lib/postgresql/data:rw,nosuid,size=96m \
	--tmpfs /var/run/postgresql:rw,nosuid,size=4m --tmpfs /tmp:rw,nosuid,size=4m \
	-e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=growth_probe \
	"$POSTGRES_IMAGE" >/dev/null
ready=0
for _ in {1..30}; do
	if docker exec "$DB" pg_isready -U postgres -d growth_probe >/dev/null 2>&1; then
		ready=1
		break
	fi
	sleep 0.5
done
[ "$ready" = 1 ] || { echo "queue-recovery: disposable PostgreSQL did not become ready" >&2; exit 1; }

docker run --rm -i --name "$APP" \
	--network "container:$DB" --read-only --cap-drop ALL \
	--user "$(id -u):$(id -g)" --security-opt no-new-privileges \
	--memory 512m --cpus 1 --pids-limit 64 \
	--tmpfs /tmp:rw,nosuid,size=8m --tmpfs /candidate/logs:rw,nosuid,size=1m,mode=1777 \
	--mount "type=bind,src=$TMP,dst=/candidate,readonly" --workdir /candidate \
	-e TEST_DATABASE_URL=postgresql+asyncpg://postgres@127.0.0.1:5432/growth_probe \
	-e DATABASE_URL=postgresql+asyncpg://postgres@127.0.0.1:5432/growth_probe \
	-e TEST_MODE=true -e QUICKLY_TELEMETRY=false \
	-e QUICKLY_SECRET_KEY=synthetic-isolated-test-only \
	-e QUICKLY_ENCRYPTION_KEY=synthetic-isolated-test-only \
	-e PYTHONPATH=/candidate -e PYTHONDONTWRITEBYTECODE=1 \
	--entrypoint python "$IMAGE" -B - <<'PY'
import unittest

suite = unittest.defaultTestLoader.loadTestsFromNames((
    "tests.test_campaign_queue_recovery", "tests.test_ai_provider_availability",
))
result = unittest.TextTestRunner(verbosity=2).run(suite)
if not result.testsRun or result.skipped:
    raise SystemExit("queue-recovery: an empty or skipped contract is not a passing gate")
raise SystemExit(0 if result.wasSuccessful() else 1)
PY
