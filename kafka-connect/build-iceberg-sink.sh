#!/usr/bin/env bash
# Builds the official Apache Iceberg Kafka Connect sink runtime from the
# Apache source release and installs it into kafka-connect/plugins/.
#
# Apache does not publish the runtime ZIP to Maven Central; the documented
# installation path is to build it from source:
#   https://iceberg.apache.org/docs/latest/kafka-connect/
#
# Requirements: bash, curl, sha512sum, unzip or python3, Docker. Java/Gradle are NOT
# needed on the host: the build runs in an eclipse-temurin:21-jdk container.
#
# Usage (from the project root, in WSL or Linux):
#   bash kafka-connect/build-iceberg-sink.sh
set -euo pipefail

ICEBERG_VERSION="1.12.0"
PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PLUGIN_DIR="${PROJECT_ROOT}/kafka-connect/plugins"
BUILD_DIR="${BUILD_DIR:-$HOME/csc5355-iceberg-build}"
SRC="apache-iceberg-${ICEBERG_VERSION}"
URL="https://archive.apache.org/dist/iceberg/${SRC}"

mkdir -p "${BUILD_DIR}" "${PLUGIN_DIR}"
cd "${BUILD_DIR}"

# 1. Download the source release and verify the Apache-published SHA-512.
[ -f "${SRC}.tar.gz" ] || curl -fsSLO "${URL}/${SRC}.tar.gz"
curl -fsSLO "${URL}/${SRC}.tar.gz.sha512"
expected="$(awk '{print $1}' "${SRC}.tar.gz.sha512" | head -1)"
actual="$(sha512sum "${SRC}.tar.gz" | cut -d' ' -f1)"
[ "${expected}" = "${actual}" ] || { echo "SHA-512 mismatch"; exit 1; }
echo "SHA-512 verified"

# 2. Extract. Source releases omit the Gradle wrapper JAR; fetch the version
#    that the release's own gradlew script references.
[ -d "${SRC}" ] || tar xzf "${SRC}.tar.gz"
cd "${SRC}"
[ -f gradle/wrapper/gradle-wrapper.jar ] || curl -fsSL -o gradle/wrapper/gradle-wrapper.jar \
  "$(grep -o 'https://raw.githubusercontent.com/gradle/gradle/[^ ]*gradle-wrapper.jar' gradlew | head -1)"

# 3. Build only the plain (non-Hive) Kafka Connect runtime distribution.
docker run --rm --memory=3g --cpus=2 \
  -v "$PWD":/src -v csc5355-gradle-cache:/root/.gradle -w /src \
  eclipse-temurin:21-jdk \
  ./gradlew --no-daemon --max-workers=2 \
    -DsparkVersions= -DflinkVersions= -DkafkaVersions=3 \
    -x test -x integrationTest \
    :iceberg-kafka-connect:iceberg-kafka-connect-runtime:distZip

# 4. Install into the plugin directory mounted by compose.yaml.
ZIP="kafka-connect/kafka-connect-runtime/build/distributions/iceberg-kafka-connect-runtime-${ICEBERG_VERSION}.zip"
rm -rf "${PLUGIN_DIR}/iceberg-kafka-connect-runtime-${ICEBERG_VERSION}"
if command -v unzip >/dev/null 2>&1; then
  unzip -q "${ZIP}" -d "${PLUGIN_DIR}"
else
  # Fallback for minimal distros (e.g. stock Ubuntu on WSL) without unzip.
  python3 -c 'import sys, zipfile; z = zipfile.ZipFile(sys.argv[1]); assert z.testzip() is None; z.extractall(sys.argv[2])' \
    "${ZIP}" "${PLUGIN_DIR}"
fi
echo "Installed: ${PLUGIN_DIR}/iceberg-kafka-connect-runtime-${ICEBERG_VERSION}"
ls "${PLUGIN_DIR}/iceberg-kafka-connect-runtime-${ICEBERG_VERSION}"
