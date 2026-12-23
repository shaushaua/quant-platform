#!/usr/bin/env bash
set -euo pipefail

MDL_SDK_URL="${MDL_SDK_URL:-https://quant-mdl-data.oss-cn-hangzhou.aliyuncs.com/vendor/libmdl_api.so}"
MDL_CLIENT_URL="${MDL_CLIENT_URL:-https://quant-mdl-data.oss-cn-hangzhou.aliyuncs.com/vendor/mdl_forward_2.13.232_linux.tar.gz}"
MDL_SDK_OSS_URI="${MDL_SDK_OSS_URI:-oss://quant-mdl-data/vendor/libmdl_api.so}"
MDL_CLIENT_OSS_URI="${MDL_CLIENT_OSS_URI:-oss://quant-mdl-data/vendor/mdl_forward_2.13.232_linux.tar.gz}"

mkdir -p vendor/mdl-sdk/libs/linux vendor/mdl-client

download_artifact() {
  local path="$1"
  local url="$2"
  local oss_uri="$3"
  local name="$4"

  if [ -f "${path}" ]; then
    return 0
  fi

  echo "[vendor] downloading ${name}"
  if curl -fSL -o "${path}" "${url}"; then
    return 0
  fi

  rm -f "${path}"
  if command -v ossutil >/dev/null 2>&1; then
    echo "[vendor] curl failed; trying ossutil: ${oss_uri}"
    if ossutil cp "${oss_uri}" "${path}"; then
      return 0
    fi
  fi

  cat >&2 <<EOF
[vendor] failed to download ${name}
  URL: ${url}
  OSS: ${oss_uri}

If the OSS object is private, either:
  1. configure ossutil on this build machine and retry; or
  2. export ${name}_URL to a signed URL/public URL; or
  3. upload the file locally to ${path}.
EOF
  return 1
}

download_artifact \
  vendor/mdl-sdk/libs/linux/libmdl_api.so \
  "${MDL_SDK_URL}" \
  "${MDL_SDK_OSS_URI}" \
  "MDL_SDK"

download_artifact \
  vendor/mdl-client/mdl_forward_2.13.232_linux.tar.gz \
  "${MDL_CLIENT_URL}" \
  "${MDL_CLIENT_OSS_URI}" \
  "MDL_CLIENT"

test -f vendor/mdl-sdk/libs/linux/libmdl_api.so
test -f vendor/mdl-sdk/libs/linux/libjson.a
test -f vendor/mdl-client/mdl_forward_2.13.232_linux.tar.gz

# ── 交易员 minagg 策略(v5.13.3-rc2, 128MB 不入库, OSS vendor/ 前缀) ──
# 构建 sha 由 Dockerfile strategy-assembly 阶段 sha256sum -c 钉死。
STRATEGY_OSS_DIR="${STRATEGY_OSS_DIR:-oss://quant-mdl-data/vendor/strategy/eileen_min_agg_batch2}"
STRATEGY_HTTP_DIR="${STRATEGY_HTTP_DIR:-https://quant-mdl-data.oss-cn-hangzhou.aliyuncs.com/vendor/strategy/eileen_min_agg_batch2}"

mkdir -p vendor/strategy/eileen_min_agg_batch2
for f in eileen_min_agg_batch2.py FEATURES.txt result_schema.arrow verify_loaded_version.py MANIFEST.json; do
  download_artifact \
    "vendor/strategy/eileen_min_agg_batch2/${f}" \
    "${STRATEGY_HTTP_DIR}/${f}" \
    "${STRATEGY_OSS_DIR}/${f}" \
    "STRATEGY_${f}"
done

test -f vendor/strategy/eileen_min_agg_batch2/eileen_min_agg_batch2.py

# ── 交易员 minagg 流式生产器(minagg_stream_v2 rc1, 70MB/92 文件不入库) ──
# 清单=包自带 SHA256SUMS.txt: 先拉清单, 逐文件下载, 再整包 sha256sum -c 校验。
# 镜像内由 Dockerfile 对 SHA256SUMS.txt 本体 sha 钉版(换版=OSS 覆盖+改那行)。
STREAM_OSS_DIR="${STREAM_OSS_DIR:-oss://quant-mdl-data/vendor/strategy/minagg_stream_v2}"
STREAM_HTTP_DIR="${STREAM_HTTP_DIR:-https://quant-mdl-data.oss-cn-hangzhou.aliyuncs.com/vendor/strategy/minagg_stream_v2}"
STREAM_SHA256SUMS_SHA="${STREAM_SHA256SUMS_SHA:-4c5ea8a02333100efd33c4b868419e33a26d5482a6527d4d523f21517b2e7bb2}"

mkdir -p vendor/strategy/minagg_stream_v2
download_artifact \
  vendor/strategy/minagg_stream_v2/SHA256SUMS.txt \
  "${STREAM_HTTP_DIR}/SHA256SUMS.txt" \
  "${STREAM_OSS_DIR}/SHA256SUMS.txt" \
  "STREAM_SHA256SUMS"

# 工作树缓存是旧版清单时(RC 升级, download_artifact 按存在即跳过不会重拉):
# 清空整个目录重拉 —— RC 间文件集不同, 禁止混目录(包 README 要求)。
actual_sha="$(sha256sum vendor/strategy/minagg_stream_v2/SHA256SUMS.txt | awk '{print $1}')"
if [ "${actual_sha}" != "${STREAM_SHA256SUMS_SHA}" ]; then
  echo "[vendor] SHA256SUMS sha 变更(RC 升级): ${actual_sha} -> 清缓存重拉"
  rm -rf vendor/strategy/minagg_stream_v2
  mkdir -p vendor/strategy/minagg_stream_v2
  download_artifact \
    vendor/strategy/minagg_stream_v2/SHA256SUMS.txt \
    "${STREAM_HTTP_DIR}/SHA256SUMS.txt" \
    "${STREAM_OSS_DIR}/SHA256SUMS.txt" \
    "STREAM_SHA256SUMS"
  actual_sha="$(sha256sum vendor/strategy/minagg_stream_v2/SHA256SUMS.txt | awk '{print $1}')"
  if [ "${actual_sha}" != "${STREAM_SHA256SUMS_SHA}" ]; then
    echo "[vendor] SHA256SUMS.txt sha mismatch after refresh: ${actual_sha} != ${STREAM_SHA256SUMS_SHA}" >&2
    exit 1
  fi
fi

# SHA256SUMS 行格式: <sha256>  <相对路径>(可能带 ./ 前缀, 含子目录如 oss_minute_fields/xxx.so)
grep -v 'SHA256SUMS.txt' vendor/strategy/minagg_stream_v2/SHA256SUMS.txt | awk '{print $2}' | while read -r f; do
  f="${f#./}"                      # "./README_DEV.md" → "README_DEV.md"(OSS key 无 ./ 段)
  case "${f}" in
    ""|../*|*/../*) echo "[vendor] 非法路径 ${f}" >&2; exit 1 ;;
  esac
  download_artifact \
    "vendor/strategy/minagg_stream_v2/${f}" \
    "${STREAM_HTTP_DIR}/${f}" \
    "${STREAM_OSS_DIR}/${f}" \
    "STREAM_${f}"
done

(cd vendor/strategy/minagg_stream_v2 && sha256sum -c SHA256SUMS.txt --quiet)
test -f vendor/strategy/minagg_stream_v2/libcalc.so
