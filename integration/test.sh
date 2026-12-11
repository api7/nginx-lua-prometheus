#!/bin/bash

set -x -e -u -o pipefail

base_dir="$(cd "$(dirname "$0")"; pwd -P)"
openresty_version=1.31.9.1
image="openresty/openresty:${openresty_version}-2-bookworm@sha256:4e9c3324d331ce8ddb5359c7573db3415cbc539cfc65017b11ebcf1547483824"

cd "${base_dir}"

container=$(docker run -d -p 127.0.0.1:18001:18001 -p 127.0.0.1:18002:18002 \
  -v "${base_dir}/../:/nginx-lua-prometheus:ro" "${image}" \
  openresty -c /nginx-lua-prometheus/integration/nginx.conf)
function cleanup {
  docker logs --tail 30 "${container}" || true
  docker rm -f "${container}" >/dev/null
}
trap cleanup EXIT

version=$(docker exec "${container}" openresty -v 2>&1)
[[ "${version}" == "nginx version: openresty/${openresty_version}" ]]
go run test.go
