# training-model-patch-loader-validator

面向“base 分片 + 增量 patch 分片 + current pointer”的模型加载完整性、原子版本切换、
真实 `mmap` 引用生命周期和多节点并发验收系统。项目只用 Python 标准库，提供可运行的
严格加载内核、故意保留的旧版危险加载路径、真实文件大小夹具、独立子进程节点和 JSON
验收报告。

它直接针对题面中的三类事故：

- patch 尚未完成校验，独立的单分片 current 指针已经逐个切换；
- 一个节点按分片读取到“部分 base、部分 patch”的混合权重，且没有跨分片清单一致性门；
- patch 回滚后，旧 `mmap` 仍引用已被替换的分片；在途引用未释放时不能 `munmap`，
  引用归零并离开当前集合后必须确认映射消失。

## 核心不变量

任何被节点当作当前模型加载的集合，都必须同时满足：

1. `current.json` 是一次原子 `rename` 发布的单一指针，指向一个不可变 bundle manifest；
2. manifest 列出该模型版本的全部逻辑分片，包含 `shard_id`、角色（`base`/`patch`）、
   真实文件大小、SHA-256、内容寻址对象路径和稳定指纹；
3. 每个分片在打开 `mmap` 前完成大小与摘要校验，节点还会通过映射扫描重算摘要；
4. 任一清单缺失、摘要不符、大小不符或映射不完整，整组加载失败并关闭已打开映射，
   不会返回部分权重；
5. 回滚是把单一 current 指针原子指回已验证的完整旧 manifest；旧 patch 映射按引用计数
   延迟回收，引用归零且不再属于 active 集合后才关闭，并通过 `/proc/self/maps` 复核。

验收不是只检查函数返回值：默认标准档生成 **256 MiB 真实分片文件**，启动 **4 个独立
Python 进程**，使用屏障同时加载，并在 3 轮重复加载期间并发执行 v1→v2→v1→v2→v1
指针切换；另有 512 MiB / 8 节点压力档和一个真实 `mmap` 持有-回滚-释放子进程场景。

## 快速运行

```bash
# 默认标准验收：256 MiB base、8 分片、4 节点、3 轮切换竞赛
python3 validate.py acceptance

# 更快的 128 MiB 验收档
python3 validate.py acceptance --profile quick

# 512 MiB base、8 节点、4 轮竞赛
python3 validate.py acceptance --profile full

# 单元测试 + 真实多进程端到端测试 + quick 验收
bash run_checks.sh

# 仅运行测试
python3 -m unittest discover -s tests -v
```

常用参数：

```bash
python3 validate.py acceptance \
  --profile standard \
  --workdir .acceptance-work/manual \
  --report artifacts/manual-report.json \
  --nodes 6 \
  --shards 12 \
  --shard-mib 32 \
  --patch-shards 3 \
  --timeout 10 \
  --memory-ratio 1.2
```

所有验收门禁通过时进程退出码为 `0`；任一硬性门禁失败则退出码为 `1`，并写出 JSON 报告。

## 实测门禁

本机环境为 Ubuntu 26.04、Python 3.14.4、16 CPU、约 7.4 GiB 内存；结果会随并行负载
波动，但门禁保留明确阈值和原始指标。

| 验收档 | 真实旧模型大小 | 并发节点 | 单节点最大加载耗时 | 节点峰值 RSS / 旧模型 | 结果 |
| --- | ---: | ---: | ---: | ---: | --- |
| `standard` | 268,435,456 B（256 MiB，8×32 MiB） | 4 | 0.165774 s | 291,598,336 B，比值 1.0863 | 8/8 门禁通过 |
| `full` | 536,870,912 B（512 MiB，8×64 MiB） | 8 | 0.518985 s | 560,025,600 B，比值 1.0431 | 8/8 门禁通过 |

两个档位均记录：

- `mixed=0`、`invalid=0`、`latency=0`、`memory=0`；
- 严格节点观察到的 bundle 指纹只可能是权威 v1 或完整 v2；
- 旧式部分切换负对照被检出为 `partial-mixed`；
- 缺少分片的候选 manifest 被 `BundleIncompleteError` 拒绝；
- 回滚后 2 个（标准档）或 3 个（full 档）已替换 patch 映射在引用释放后关闭，
  `/proc/self/maps` 残留路径为 `[]`。

对应报告保留在：

- `reports/standard-256mib-report.json`
- `reports/full-512mib-report.json`

`load_seconds` 是节点进程内从加载完整 manifest、校验全部真实文件/映射到返回
`LoadedBundle` 的时间，不包含进程启动和夹具生成；峰值 RSS 取自每个节点进程的
`resource.getrusage(RUSAGE_SELF).ru_maxrss`。

## 目录结构

```text
model_patch_loader/
  errors.py        # 稳定错误码与 BundleIncompleteError
  util.py          # 原子写、fsync、SHA-256、RSS 与 /proc/self/maps 工具
  manifest.py      # ShardArtifact / BundleManifest / CurrentPointer / ModelSpec
  store.py         # 内容寻址对象库、manifest 原子存储、真实文件导入与校验
  pointer.py       # current.json 原子发布、flock、回滚
  mmap_view.py     # 只读真实 mmap、分片摘要扫描和关闭
  loader.py        # StrictModelLoader、LoadedBundle、ReferenceRegistry、ShardHandle
  legacy.py        # 危险的逐分片指针/NaiveShardLoader 与混合集检测
  node.py          # 独立节点进程：load / hold-generation
  acceptance.py    # 真实夹具、屏障并发、切换竞赛、负对照、mmap 生命周期和报告
  cli.py           # validate.py acceptance 命令与 profile
tests/
  helpers.py       # 小型真实夹具构造
  test_protocol.py # 原子指针、完整加载、回滚、坏清单、引用释放、负对照
  test_acceptance_e2e.py
validate.py        # 仓库根命令入口
run_checks.sh      # 编译、测试、quick 验收
```

## 磁盘协议

验收工作目录布局如下：

```text
<workdir>/cluster/
  store/
    objects/<digest 前两位>/<sha256>   # 不可变分片对象
    manifests/bundle-v1-base.json     # 不可变完整清单
    manifests/bundle-v2-patch.json
  models/training-model/
    spec.json                         # 逻辑 shard id、旧模型大小等 SLO 基线
    current.json                      # 唯一当前版本指针（原子 rename）
    publish.lock
  legacy-pointers/<shard-id>.json     # 仅用于复现旧事故的负对照
<workdir>/source/base|patch/          # 生成的真实源分片
<workdir>/waves/<scenario>/
  barrier/ready-<node> 与 go         # 多进程同时开始
  results/<node>.json                 # 每节点指纹、耗时、RSS、分片明细
  logs/<node>.log
```

`current.json` 不直接保存一堆可独立变化的分片路径，而是保存一个指针：

```json
{
  "model": "training-model",
  "version": "v2-patch",
  "generation_id": "bundle-v2-patch",
  "manifest_path": "store/manifests/bundle-v2-patch.json",
  "manifest_digest": "<manifest 文件 SHA-256>",
  "bundle_fingerprint": "<canonical manifest SHA-256>",
  "shard_set_fingerprint": "<逐 shard 身份集合 SHA-256>",
  "change_kind": "publish",
  "change_id": "patch-v2-fully-verified"
}
```

节点读取指针后会重新读取 manifest，核对 `manifest_digest`、`bundle_fingerprint`、
`shard_set_fingerprint` 和 `spec.shard_ids`，然后逐片核对文件大小与 SHA-256。
只有全部通过才调用 `mmap`；映射后还会按 1 MiB 块扫描映射内容并重算摘要。

Base 与 patch 的组合方式是“逻辑分片集合 + 不可变引用”：v1 的 8 个逻辑分片全部指向
base 对象；v2 中需要增量更新的逻辑分片指向新的 patch 对象，未变化分片继续指向同一
base 内容对象。这样 patch 是增量分片集，而 current pointer 发布的永远是完整逻辑集合。

## 并发与故障场景

### 1. 多节点健康并发加载

每个节点是独立 Python 子进程，通过屏障文件等待所有节点就绪后同时加载。父进程比较
所有结果中的 bundle fingerprint、shard-set fingerprint、逐片 digest/size、加载耗时和
峰值 RSS。任何节点得到不同集合都会使验收失败。

### 2. 校验期间切换竞赛

4 个节点各自执行 3 次完整加载；父进程在屏障释放后交错发布 v2、回滚 v1、再次发布 v2、
最终回滚 v1。由于指针使用 `tmp + fsync + os.replace + 目录 fsync`，读者只能看到旧的
完整指针或新的完整指针，不会看到半个指针集。竞赛断言所有迭代指纹都属于权威版本集合。

### 3. 旧版逐分片切换负对照

`LegacyPointerStore` 为每个 shard 维护独立 JSON 指针，`NaiveShardLoader` 不做跨清单
一致性检查。验收先把全部 shard 初始化为 v1，再只把第一个 patch 目标切到未完成校验的
v2，另一个 patch 目标仍保留 base。检测器得到：

```text
status=partial-mixed
drifted_from_old=["shard-00"]
left_on_base=["shard-01"]
reason=PARTIAL_POINTER_SWITCH
```

这证明验收器能够真实复现并识别题面事故，而不是只断言正确路径。

### 4. 不完整候选失败关闭

验收构造一个缺少最后一个必需 shard 的 v2 manifest，并生成与其指纹一致的指针。严格
加载器在完整性检查阶段抛出 `BundleIncompleteError`，不会打开任何映射，也不会修改
current。

### 5. 回滚后的旧 mmap 释放

独立 `hold-generation` 子进程加载并持有 v2 的全部真实映射；父进程在 `/proc/<pid>/maps`
确认 patch 对象已映射后，把 current 回滚到 v1，再通过 stdin 发送 `release`。节点释放
全部句柄，`ReferenceRegistry.reap(active_v1_digests)` 只关闭“引用归零且不在当前 v1
集合”的 patch 映射，随后解析自身 `/proc/self/maps` 并报告残留路径。标准档结果为
`remaining_retired_paths=[]`。

## API 示例

```python
from model_patch_loader import StrictModelLoader

loader = StrictModelLoader("/path/to/cluster", "training-model")
with loader.load_current(node_id="node-1") as bundle:
    print(bundle.manifest.version, bundle.bundle_fingerprint)
    print(bundle.load_seconds, bundle.peak_rss_bytes)
    weight_head = bundle.mappings["shard-00"].read(0, 64)
    assert bundle.mappings["shard-00"].digest() == bundle.manifest.shards[0].digest
```

发布或回滚：

```python
from model_patch_loader import ArtifactStore, CurrentPointerStore

store = ArtifactStore("/path/to/cluster")
pointers = CurrentPointerStore("/path/to/cluster", "training-model")
pointer = pointers.publish_manifest(store, complete_manifest, change_kind="publish")
pointers.rollback_to(old_complete_pointer, reason="patch-validation-failed")
```

长生命周期进程可使用 `ReferenceRegistry` 和 `ShardHandle.release()` 做引用计数；
只有 `reference_count == 0` 且 digest 不在当前 manifest 中时才 `reap()` 关闭映射。

## 生产落地映射

- 不要把 `current["shard-0"] = new_generation` 这类逐分片赋值作为发布协议；版本切换
  必须是指向完整 manifest 的单一原子元数据切换。
- 分片文件使用内容寻址或不可变 generation 目录，禁止原地覆盖正在被 mmap 的文件；
  更新通过新文件 + 新 manifest + 原子指针完成。
- 发布前在暂存区完成真实大小、SHA-256、manifest 完整性和映射可读性检查；校验未完成
  时 current 保持旧版本。
- 节点加载失败必须 fail-closed：拒绝服务该版本或继续使用上一个完整版本，绝不拼接
  不同 generation 的分片。
- mmap 句柄纳入请求级 lease/引用计数；回滚只改指针，旧映射由在途请求释放后延迟
  unmap。可通过 `/proc/self/maps`、`fuser` 或生产节点的 fd 注册表验证消失。
- 跨节点共享文件系统依赖原子 `rename`；对象存储/控制面场景应把 manifest 作为带版本
  和 fencing token 的权威记录，并让所有节点校验同一指纹。
- 内存门禁应使用足够大的真实文件和节点进程 `VmHWM`/`ru_maxrss`；`mmap` 避免把权重
  复制到用户态堆，但顺序校验会建立文件页，测量应包含真实加载路径。

## 边界说明

本项目不连接真实 GPU、对象存储或训练框架，也不加载真实模型张量；分片字节是由种子
生成、大小精确的确定性权重样例。但文件创建、硬链接/复制、SHA-256、`mmap`、
`munmap`、`/proc/self/maps`、独立进程、屏障同步、原子 `rename` 和 RSS 计量都是
操作系统真实行为。它是可执行的安全协议参考内核与验收台；接入生产模型仓库时，应把
`ArtifactStore`/`CurrentPointerStore` 替换为实际存储和节点编排，同时保留清单、指纹、
fail-closed 和引用回收契约。
