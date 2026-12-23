# RC6.1 平台接入与盘前自检

本目录与仓库根目录中的策略包配套使用。平台基线为 `shaushaua/quant-platform@f31dc0e95fdbf55e2f39e73655c466b417aa2950`。使用本目录的完整补丁一次即可，不要叠加 RC6 或旧取证补丁。已有现场修改时请从基线新开分支应用并提交，再将该提交合并到最新平台开发分支，核对冲突后通过平台 PR 集成。

## 部署顺序

1. 在 Linux 独立构建目录检出 EileenFeatureV2 的 `master`。以下命令从策略仓库根目录执行。先将 `PLATFORM` 设为一份干净的 quant-platform 检出的绝对路径。脚本只复制策略清单内的 93 个运行文件，不复制 Git 历史、本文档或补丁。请保留本次构建提交号。

```bash
set -euo pipefail
: "${PLATFORM:?set PLATFORM to the quant-platform checkout}"
STRATEGY=$(git rev-parse --show-toplevel)
cd "$STRATEGY"
git rev-parse HEAD
HANDOFF="$STRATEGY/platform/RC6.1"
echo "19b7162c45f3d14db1da74a80fe43b0840df56a4223ffb1ca747b32373b05ff4  SHA256SUMS.txt" | sha256sum -c -
sha256sum -c SHA256SUMS.txt --quiet
cd "$PLATFORM"
git switch -c platform/minagg-rc6-1 f31dc0e95fdbf55e2f39e73655c466b417aa2950
git apply --check "$HANDOFF/minagg-platform-f31dc0e-rc6.1-stable.patch"
git apply "$HANDOFF/minagg-platform-f31dc0e-rc6.1-stable.patch"
git diff --check
dest=vendor/strategy/minagg_stream_v2
test ! -e "$dest"
mkdir -p "$dest"
(cd "$STRATEGY" && cut -c67- SHA256SUMS.txt | tar -cf - SHA256SUMS.txt -T -) | tar -xf - -C "$dest"
(cd "$dest" && sha256sum -c SHA256SUMS.txt --quiet)
```

2. 在新构建目录重建 combined 镜像，包含带 SDK 的 native_mdl_collector、引擎、驱动和 RC6.1。Linux x86_64，CPython 3.11，TZ=Asia/Shanghai。若 CI 走对象存储，先将校验通过的解压内容放入新的版本目录，切换 STREAM_OSS_DIR 和 STREAM_HTTP_DIR，移除旧的 STREAM_SHA256SUMS_SHA 覆盖。勿提交 vendor 二进制到平台仓库。
3. 采集器、引擎和驱动统一打开 MINAGG_STREAM_ENABLED=1。新交易日盘前成套启动，使用独立可写的 NATIVE_SHM_DIR、MINAGG_STREAM_ROOT、EILEEN_LIVE_WINDOWS 和 FACTOR_OUTPUT_PATH。每个 SHM 分片会在同目录的 .minagg-cuts 下分配 4096 字节，约 1.5 万分片另需 60 MiB 加文件系统开销，须支持 posix_fallocate。保证同一挂载视图、系统时钟同步，V1 输出目录允许写 .csv.ready。旧 SHM 无冻结记录，不能接续使用。
4. 不盘中热替换，不混用 RC5 状态。回滚也要切回整套旧镜像和对应独立数据目录。此次不含自动重启。合并上线前用完整镜像、真实到达顺序和全市场规模做影子回放，覆盖启动、暂停、重启、午休和收盘，记录从标签到可读的总延迟和积压，逐分钟检查股票数、326 列与空值掩码。若超过 30 秒目标或出现缺档，保留日志并暂停发布。

## 七项改动和故障验收

1. 到每个标签的冻结时点再查暂停开关。暂停仅跳过该档并记录 PAUSED，恢复后继续等待后续档，跳过档不自动补算。
2. 采集器按本机提交时间封存各分片 T+481ms 以前的行数，恰在边界及之后的提交留给后档。独立冻结线程和并行读取避免初始化或 V1 等待改变计数。该时钟与交易所事件时间不同，旧流程晚读混入的数据可能造成新旧实盘输出差异。
3. 策略 Producer 收发共享整轮超时预算，分阶段回收。半包、阻塞发送、无响应 worker 均应限时失败，拒发残缺分钟。
4. 引擎完成 V1 CSV 后原子发布并写 .csv.ready。校验行数和 SHA256，通过后才发布 V1 窗口。
5. V1 与 V2 分开发布。V2 按固定相邻档生成左闭右开窗口，重启核对实际窗口文件。模拟 V1 失败后仍须看到 094500_103000.parquet。失败记录告警并汇总。
6. 拒绝持续奇数 generation、头部变化、文件替换和无效冻结记录。遇错核对挂载、交易日、采集器版本及 .minagg-cuts，不能用当前总行数代替历史前缀。
7. 启动器、驱动、spawn worker 绑定生命周期，记录 PID、阶段、退出状态和信号，异常时回收。检查 minagg_stream.log 的 stage、worker_status、rc 和 kind。启动器自身被 SIGKILL 无法写最后一条日志，需保留容器或父进程退出记录。退出码本身无法证明具体原生库是根因。


## 本次额外覆盖的故障

- 同一 worker 同一市场全部没有成交时，保留空表中的股票分组键。整批三路输入都空时，使用本批股票代码识别市场。只修复结构和市场识别，保留原有字段计算和缺失规则。混合分桶、整批空输入、仅快照、下一分钟恢复成交均已回放。

- 读取新分片时，短暂缺失的冻结记录或尚在初始化的文件头只按相同标签有限重读。持续无效仍会停止发布。
- 延迟扫描遇到溢出分片，按冻结行数同步移除尾部为零的额外分片引用，至少保留首分片。下一分钟可以继续向原分片追加，已到数据不丢不重。
- 手动重启优先沿用当日 universe.json，无需重新联网取池。已冻结的未产出分钟复用 snapshots。已开始冻结但未写完快照的分钟，按 capturing 记录从同一采集器的历史冻结记录读取。恢复时重新核对 V1 和 V2，允许 V1 文件稍后落盘。
- 全天结束后仍能处理带冻结依据的待办。主动暂停或停机期间从未开始冻结的档位不会按当前总行数补齐，缺分钟的窗口仍拒绝发布。请保存当日原始 SHM、.minagg-cuts、会话目录和日志，禁止手动改计数或清空状态。
- 本版没有自动拉起驱动。容器在运行不代表驱动存活。进程消失时先保留日志和父进程退出记录，确认单实例锁已释放，使用同一版本、目录、交易日和原采集器挂载，由平台按既有流程单次恢复。

## 盘前检查

在构建好的隔离候选容器内，使用实际运行账户、同样的依赖和与线上同类的独立挂载。确认环境变量已实际生效，切到 /app。把本目录只读挂载到 /handoff，执行以下检查。脚本不启动行情、订单或生产驱动，仅在输出目录内生成独立临时探针并拉起一个测试 worker。若自检未通过，保留既有稳定链路并停止本次切换。

```bash
cd /app
bash /handoff/rc6-preflight.sh
```

退出码必须为 0 且结尾出现 `RC6_PREFLIGHT_OK`。该检查覆盖策略清单、采集器和平台版本标记、时区、Python ABI、编译库导入、输出目录、预分配、硬链接、文件锁和 spawn 握手。还要单独确认首日 OSS 股票池、行情订阅、容器资源、账户隔离和完整镜像的压力回放。自检通过不代表全市场压测已达标。

- 开盘前确认仅有一套驱动、股票池规模合理、采集器没有 CUTS_UNAVAILABLE，三路数据有相应 .minagg-cuts 文件。若当日已有线上采集器使用同一路径，切勿就地换版。
- 09:31:00.481 之后检查 stage=frozen、stage=produce 和分钟产出，验证股票数与 universe 一致。首分钟实际输出会晚于冻结时点。若 backlog 连续上升，保留每分钟采集、冻结、产出耗时，禁止再启第二个驱动。
- 09:45 后检查 v1/094500.parquet、v2/000000_094500.parquet。10:30 后检查 v1/103000.parquet、v2/094500_103000.parquet。前两段 V2 分别为 14 和 45 个分钟截面。缺失窗口禁止交给实盘决策。
- 明日优先隔离影子运行，保持既有交易链路和执行开关不变。若计划将影子结果接到订单，需另行完成验收授权。

## 离线回放结果

- 沪深各 40 只，40 workers，模拟 10:06 冻结后故障并以 10:06:10 为模拟时间重新启动，恢复期禁止 OSS 取池。241 个标签共 19,280 行，6,285,280 个特征值，含 1,265,932 个空值，重复主键为 0。与连续运行 RC5 的 241 个分钟文件逐字节一致，5 组 V1 和 V2 均经下游 PublishedWindows 读回，V2 与参考投影一致。
- 另跑 512 只沪深股票、40 workers、14:39–14:43，834,560 个特征值，含 110,658 个空值。5 个分钟文件逐字节一致。
- 使用 2024-01-02 已有样本，行情只截至 14:43 档，之后验证空增量收尾。时钟和到达计数为模拟回放，V1 为测试数据，使用实际策略编译库和平台驱动。C++ 采集写入器单独测试，连续滚动两个分片复现旧版 REVISED_INPUT，新补丁累计读取 1、3、5 笔。启动和进程故障测试以相同平台代码在隔离环境进行。自检本地使用编译后的写入器测试程序和精简的引擎依赖。测试未接完整 MDL SDK 生产镜像、实时网络或订单，未测全市场时延。故障注入轮含预期非零退出，恢复成功轮退出 0。详见 regression.json。
- 采集器用本机时钟记录提交边界。特征公式未改，冻结边界修正可能影响此前误纳入迟到数据的分钟。原现场无痕退出仍缺直接根因证据。

## SHA256

- 稳定性补丁 `e4c4a0b135367718ebf09f155af279f2f853e70796eeb4a16ded074ba382135d`
- 自检脚本 `6631bc7d7d065e7c9e1705d0e2e6d46ee1887b83f83bd0b553ef86ef4d4d029b`
- SHA256SUMS.txt `19b7162c45f3d14db1da74a80fe43b0840df56a4223ffb1ca747b32373b05ff4`
