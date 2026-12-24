# Stage 0: Build C++ native-mdl-collector (cached by Docker unless native_mdl_collector/ changes)
FROM 172.24.99.176:5000/quant-platform/backtest-base:latest AS cpp-builder

RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make && rm -rf /var/lib/apt/lists/*

# Copy MDL C++ SDK headers + static libs (small, tracked in git)
COPY vendor/mdl-sdk/ /opt/mdl-sdk/

RUN chmod +x /opt/mdl-sdk/libs/linux/libmdl_api.so

# Copy native collector source
COPY native_mdl_collector/ /app/native_mdl_collector/

RUN mkdir -p /app/native_mdl_collector/build && \
    cd /app/native_mdl_collector/build && \
    cmake .. -DMDL_SDK_ROOT=/opt/mdl-sdk && \
    make -j$(nproc)

# Stage: 校验交易员 minagg 策略。128MB 大文件不进 git —— 由 make 前置的
# scripts/ensure_mdl_vendor.sh 从 OSS vendor/ 前缀拉到 vendor/strategy/
# (gitignore, 工作树缓存), 这里只做 sha256 钉版(= MANIFEST entry_SHA256,
# v5.13.3-rc2)。策略换版 = OSS 覆盖上传 + 改本行哈希。
FROM 172.24.99.176:5000/quant-platform/backtest-base:latest AS strategy-assembly
COPY vendor/strategy/eileen_min_agg_batch2/ /assemble/
RUN echo "bb4ccf854ebc522e830ae813191154eeb16f0a7877dc23cb25c9bd3a0d754c04  /assemble/eileen_min_agg_batch2.py" | sha256sum -c

# Stage 1: Final native runtime image
FROM 172.24.99.176:5000/quant-platform/backtest-base:latest

LABEL description="Native combined engine: feeder_client + C++ MDL collector + Python factor computation"

WORKDIR /app

# jemalloc is installed in this runtime image for the native collector and Python engine.
# zstd: SHM raw archive compression (50GB mmap → tar.zst, 比 gzip 快 5-10x).
RUN apt-get update \
    && apt-get install -y --no-install-recommends libjemalloc2 zstd \
    && rm -rf /var/lib/apt/lists/*

# Install MDL Linux client (feeder_client sidecar) from local vendor cache.
COPY vendor/mdl-client/mdl_forward_2.13.232_linux.tar.gz /tmp/
RUN mkdir -p /opt/mdl-client \
    && tar xzf /tmp/mdl_forward_2.13.232_linux.tar.gz -C /opt/mdl-client \
    && chmod +x /opt/mdl-client/feeder_client \
    && rm -f /tmp/mdl_forward_2.13.232_linux.tar.gz

# Copy C++ native-mdl-collector binary and MDL SDK shared library (from cpp-builder stage)
RUN mkdir -p /opt/native-mdl-collector/bin /opt/native-mdl-collector/lib
COPY --from=cpp-builder /app/native_mdl_collector/build/native-mdl-collector /opt/native-mdl-collector/bin/
COPY --from=cpp-builder /opt/mdl-sdk/libs/linux/libmdl_api.so /opt/native-mdl-collector/lib/
RUN chmod +x /opt/native-mdl-collector/bin/native-mdl-collector

# Copy entrypoint script (starts feeder_client then Python engine)
COPY docker/entrypoint-combined.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh

# ── Python 依赖层(必须在 COPY quant_platform/ 之前!) ─────────────
# 依赖层放在代码 COPY 之后会导致: 每次改代码 → 代码层失效 → pip 层
# 跟着失效 → 600MB 依赖全量重下(还叠加 xgboost 2.x 的 nvidia 硬依赖,
# 2026-11-06 构建卡死实例)。放在前面后, 只有依赖清单变化才重下,
# 日常改代码的构建跳过本层(秒级)。
#
# Inference dependencies (for trader-provided inference modules)
# paramiko: optional SFTP utilities
# lightgbm/xgboost: model artifacts deserialization (tree_model_inference)
# cvxpy: position optimizer inside calc_predict_tree_model.so (USE_OPTIMIZER=True)
# polars: required by .so for lazy frame operations
#
# xgboost 必须 --no-deps: 2.x manylinux wheel 把 nvidia-nccl/cublas(~1GB,
# GPU 专用, CPU 推理完全不用)声明成硬依赖。ldd libxgboost.so 证实主库
# NEEDED 表无任何 NVIDIA 库(仅 pthread/dl/libgomp/libstdc++/libc)。
# 其真实运行依赖 numpy/scipy 由本层显式提供。
# 阿里云镜像: 打包机在阿里云内网, 直连 pypi.org 慢且时段性断流。
RUN pip install --no-cache-dir -i https://mirrors.aliyun.com/pypi/simple/ \
        "lightgbm>=4.0,<5" "cvxpy>=1.4,<2" \
        "joblib>=1.3,<2" "cloudpickle>=2.2,<4" "scikit-learn>=1.3,<2" "paramiko>=3.0,<4" \
        "polars>=1.0,<2" "scipy>=1.10"

# xgboost 223MB 大轮子: 阿里云 pypi 是公网 CDN, 慢速涓流在非 TTY 下无进度条
# 看着像卡死(2026-12-17 两次实锤), pip 单连接断了就得整包重来。改 curl 断点
# 续传(-C -)+重试后本地安装; 版本与 sha 钉死(取自阿里云索引自带的哈希)。
RUN curl -fL --retry 5 --retry-delay 3 --connect-timeout 15 \
        --speed-time 30 --speed-limit 10240 -C - \
        -o /tmp/xgboost-2.1.4-py3-none-manylinux_2_28_x86_64.whl \
        "https://mirrors.aliyun.com/pypi/packages/e4/3c/e3a93bfa7e8693c825df5ec02a40f7ff5f0950e02198b1e85da9315a8d47/xgboost-2.1.4-py3-none-manylinux_2_28_x86_64.whl" && \
    echo "8df6da72963969ab2bf49a520c3e147b1e15cbeddd3aa0e3e039b3532c739339  /tmp/xgboost-2.1.4-py3-none-manylinux_2_28_x86_64.whl" | sha256sum -c && \
    pip install --no-cache-dir --no-deps /tmp/xgboost-2.1.4-py3-none-manylinux_2_28_x86_64.whl && \
    rm -f /tmp/xgboost-2.1.4-py3-none-manylinux_2_28_x86_64.whl

# eileen 推理包(2026-12-16 eileen_dev_linux_cp311 的 .so)依赖: torch + polars-ols。
# torch 必须 CPU 版: +cpu 后缀的 wheel 不在 pypi/阿里云镜像(pypi 的 torch 完整版
# ~900MB 捆绑 CUDA + nvidia 硬依赖, CPU 推理完全不用)。
# 源的三次教训(2026-12-17 一晚):
#   1. download.pytorch.org 官方源: 阿里云内网大文件断流, 191.8MB 卡死;
#   2. 交大镜像 --find-links: 目录页 JS 渲染, pip 抓不到链接(No matching
#      distribution, 2.2s 快速失败);
#   3. 解法 = 直连 wheel URL: pip 跟 301 到国内 CDN(s3.jcloud.sjtu),
#      已验证 200 + Content-Length 191794682 + ranged GET 正常。
# torch 本体 --no-deps 装好后, 其纯 python 依赖从阿里云补齐。
# 版本对齐包内 check_runtime.py 测试基线(torch 2.13.0+cpu / polars-ols 0.3.5);
# 其余共享依赖(numpy 2.4.6/pandas 2.3.3/polars 1.41.0/scipy 1.17.1 等)
# 基础镜像已带, 不要升级 —— 包 README 明令禁止批量升级共享依赖。
# 若交大镜像 URL 失效: wheel 放 vendor/wheels/(git 单文件上限 100MB, 需 split
# 分片) 改 pip install --no-deps 本地装, 依赖照旧走阿里云。
RUN pip install --no-cache-dir --no-deps \
        "https://mirror.sjtu.edu.cn/pytorch-wheels/cpu/torch-2.13.0%2Bcpu-cp311-cp311-manylinux_2_28_x86_64.whl" && \
    pip install --no-cache-dir -i https://mirrors.aliyun.com/pypi/simple/ \
        "sympy>=1.13" "networkx>=3.0" "jinja2>=3.1" "fsspec>=2024.1" \
        "filelock>=3.13" "typing-extensions>=4.10" && \
    pip install --no-cache-dir -i https://mirrors.aliyun.com/pypi/simple/ \
        "polars-ols==0.3.5"

# Copy latest framework code over the base image copy.
# (含 quant_platform/inference/eileen/ —— eileen 推理包 .so+配置随代码层进镜像)
COPY quant_platform/ ./quant_platform/

# RC6.1 盘前自检脚本(entrypoint 开机自动执行, 失败只拦驱动不拖老链路)
COPY scripts/rc6/ /app/scripts/rc6/

# minagg 策略(v5.13.3-rc2, MINAGG_STRATEGY_PATH 默认路径 /app/strategy/) + 配套文件
COPY --from=strategy-assembly /assemble/ /app/strategy/

# minagg 流式生产器(minagg_stream_v2 rc1, 交易员 2026-12-17 包): OSS vendor 拉到
# vendor/strategy/minagg_stream_v2/(ensure_mdl_vendor.sh, gitignored)。钉版方式 =
# 包自带 SHA256SUMS.txt 的 sha256(换版 = OSS 覆盖整个前缀 + 改本行 + 脚本里的
# STREAM_SHA256SUMS_SHA)。进镜像后整包完整性再 sha256sum -c 一次。
COPY vendor/strategy/minagg_stream_v2/ /app/strategy/minagg_stream/
RUN echo "de1c220b3bec496edc38ccaee941d6b48170b44b566c799ffaa87b61bf423f94  /app/strategy/minagg_stream/SHA256SUMS.txt" | sha256sum -c && \
    cd /app/strategy/minagg_stream && sha256sum -c SHA256SUMS.txt --quiet

ENV LD_LIBRARY_PATH=/opt/native-mdl-collector/lib:/opt/mdl-client
ENV LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libjemalloc.so.2
ENV MALLOC_ARENA_MAX=1

# MDL client log directory
RUN mkdir -p /data/quant/mdl_logs/client

ENTRYPOINT ["/app/entrypoint.sh"]
