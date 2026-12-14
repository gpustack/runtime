# Spec: Align Ascend A5 (950) Device Addressing, Host Mounts, and Topology Injection

Status: Building
Type: Feature

## Summary

Align Ascend A5 (`Ascend950PR` / `Ascend950DT`, CANN variant `"950"`) device injection in
`gpustack-runtime` across `Docker + Env`, `Docker + CDI` (shared with `Podman + CDI`), and
`Kubernetes + Env`. On Ascend A5, address `ASCEND_VISIBLE_DEVICES` and CDI `/dev/davinci<N>`
by the DCMI device (logic) ID instead of the physical ID while keeping physical IDs on earlier
Ascend generations. Extend read-only host-root conditional mounts to include `/etc/hixlep` (real
non-symlink directory) alongside `/etc/hccl_rootinfo.json` (version `"2.0"`) and `/lib/route.conf`,
enforce path-component overlap avoidance, mount `/usr/local/Ascend/driver` read-only in `Env`
modes, inject default `HCCL_TOPO_FILE_PATH` from DCMI V2 product queries, and fix two existing
CDI and `host_pid` defects. `Kubernetes + KDP` stays delegated to the cluster device plugin.

## Motivation

`gpustack-runtime` already supports DCMI V2 detection, Ascend A5 UB CDI mounts, host PID sharing,
and conditional mounting of `/etc/hccl_rootinfo.json` and `/lib/route.conf` in Docker `Env` and
CDI modes. Five gaps remain across the three non-KDP deployment modes (`Docker + Env`,
`Docker + CDI` / `Podman + CDI`, and `Kubernetes + Env`):

1. **Wrong A5 device numbering**: [deployer/__types__.py](../gpustack_runtime/deployer/__types__.py)
   and [cdi/ascend.py](../gpustack_runtime/deployer/cdi/ascend.py) map all Ascend devices to
   `physical_id`. On Ascend A2/A3/310P, `ascend-docker-runtime` takes a physical ID and converts it
   to a logic ID. On Ascend A5, `ascend-docker-runtime` and CDI take the DCMI device (logic) ID
   verbatim to open `/dev/davinci<N>`. When `physical_id != logic_id`, containers attach to the
   wrong NPU.
2. **Missing `/etc/hixlep` conditional mount and path-overlap check**: Ascend A5 separates on-die
   UB / UBG / UBoE (`ub_ctp:device`, `ub_rtp:device`, `uboe:device`) from Linux Host RoCE
   (`roce:host` over `/dev/infiniband`). On CANN 9.3 with Huawei 1825 NICs and newer HDK, Host RoCE
   auto-generates endpoints with no `/etc/hixlep` directory. On third-party NICs (such as CX7) or
   older HDKs, Host RoCE reads `/etc/hixlep/ub_endpoint_npu_<physical_id>.json`. Currently
   `resolve_a5_conditional_mounts()` omits `/etc/hixlep`, and
   [docker.py](../gpustack_runtime/deployer/docker.py) deduplicates mounts by exact target equality
   only, so an ancestor (`/etc`) or descendant (`/etc/hixlep/ub_endpoint_npu_0.json`) mount can
   collide.
3. **Missing `HCCL_TOPO_FILE_PATH` on Ascend A5**: HCCL on A5 requires `HCCL_TOPO_FILE_PATH`
   matching the node's carrier board or SuperPod shape (`/usr/local/Ascend/driver/topo/950/atlas_*.json`).
   [pydcmi/__init__.py](../gpustack_runtime/detector/pydcmi/__init__.py) does not yet bind the
   DCMI V2 mainboard ID and SuperPod info queries, so no deployer injects this variable.
4. **Incomplete `Env` mode parity (`Docker + Env` and `Kubernetes + Env`)**:
   - `ascend-docker-runtime` does not mount the full `/usr/local/Ascend/driver` tree (missing tools
     such as `hccn_tool`). `AscendGenerator` mounts it in CDI mode, but `Docker + Env` and
     `Kubernetes + Env` do not.
   - `Kubernetes + Env` (`policy=env`, no device plugin) omits A5 conditional host mounts and the
     incompatible ranktable warning, while `Docker + CDI` currently triggers the Env-only ranktable
     warning unnecessarily.
5. **Two existing defects**:
   - `device_to_cdi_device_node` in [cdi/__utils__.py](../gpustack_runtime/deployer/cdi/__utils__.py)
     swaps `path` (container path) and `host_path` (host path) when `container_path` is provided
     (breaking `/dev/davinci_manager_docker` to `/dev/davinci_manager`).
   - `workload_uses_ascend_a5` in [cdi/ascend.py](../gpustack_runtime/deployer/cdi/ascend.py) calls
     `r_v.split(",")` without converting non-string values to `str`, does not skip empty/`None`
     values before `get_device_arch_families()`, and treats zero-quantity KDP requests (`"0"`) as
     requesting A5 devices.

### Goals

- Target users: operators and workloads deploying Ascend A5 (`950PR`/`950DT`) or mixed Ascend
  workloads through `gpustack-runtime` on `Docker + Env`, `Docker + CDI` (`Podman + CDI`), and
  `Kubernetes + Env`.
- Address Ascend A5 devices by DCMI device (logic) ID in `ASCEND_VISIBLE_DEVICES` and CDI
  `/dev/davinci<N>` while preserving `physical_id` addressing on Ascend A2/A3/310P and preserving
  `GPUSTACK_RUNTIME_DETECT_PHYSICAL_INDEX_PRIORITY` behavior on `Device.index`.
- Conditionally mount `/etc/hccl_rootinfo.json` (version `"2.0"`), `/lib/route.conf`, and
  `/etc/hixlep` read-only via the host root on Ascend A5 across `Docker + Env`, `Docker + CDI`
  (`Podman + CDI`), and `Kubernetes + Env`, using path-component overlap detection.
- Conditionally mount `/usr/local/Ascend/driver` read-only via the host root on Ascend workloads in
  `Docker + Env` and `Kubernetes + Env` when present and non-overlapping.
- Resolve the A5 product shape from DCMI V2 and inject defaulted `HCCL_TOPO_FILE_PATH` as a
  container environment variable across `Docker + Env`, `Docker + CDI` (`Podman + CDI`), and
  `Kubernetes + Env` without overwriting caller-declared or mirrored environment variables.
- Keep `Kubernetes + KDP` (and containers directly requesting KDP resource keys such as
  `huawei.com/npu`) free of duplicate host mounts and `HCCL_TOPO_FILE_PATH` injection, leaving them
  to the cluster device plugin.
- Fix the `device_to_cdi_device_node` path swap and `workload_uses_ascend_a5` input handling bugs.
- Verify all behaviors with deterministic, hardware-free pytest unit tests and pass `make lint`,
  `make test`, and `make docs`.

### Non-Goals

- Changing `Kubernetes + KDP` allocation behavior (owned by the cluster device plugin).
- Injecting `HIXL` protocol variables (`ASCEND_GLOBAL_RESOURCE_CONFIG`, `ASCEND_LOCAL_COMM_RES`,
  `ASCEND_MF_TRANSFER_PROTOCOL`) or rewriting engine CLI flags; communication protocol selection
  stays with the workload caller.
- Injecting `/dev/infiniband` via `hostPath` in non-privileged `Kubernetes + Env` Pods (without a
  device plugin, `hostPath` does not grant cgroup device access; privileged Pods already see host
  devices).
- Provisioning `/etc/hccl_rootinfo.json`, `/lib/route.conf`, or `/etc/hixlep` on host nodes.
- Changing non-Ascend vendor detection or deployment behavior.

## Proposal

Unify Ascend A5 device addressing, host-root file inspection, driver-tree mounting, and HCCL
topology discovery in shared Ascend helpers, then wire them consistently into `Docker + Env`,
`Docker + CDI` (`Podman + CDI`), and `Kubernetes + Env`.

### Mode Coverage Matrix

| Capability | `Docker + Env` | `Docker + CDI` / `Podman + CDI` | `Kubernetes + Env` | `Kubernetes + KDP` |
| --- | --- | --- | --- | --- |
| A5 device ID (`ASCEND_VISIBLE_DEVICES` / `/dev/davinci<N>`) | DCMI `logic_id` | DCMI `logic_id` | DCMI `logic_id` | Delegated to KDP |
| A2/A3/310P device ID | `physical_id` | `physical_id` | `physical_id` | Delegated to KDP |
| A5 conditional mounts (`/etc/hccl_rootinfo.json` v2.0, `/lib/route.conf`, `/etc/hixlep`) | RO bind mount via `/host` with overlap check | RO CDI mount via `/host` | Per-container RO `hostPath` (`File`/`Directory`) via `/host` with overlap check | Delegated to KDP |
| Full `/usr/local/Ascend/driver` (all Ascend) | RO bind mount via `/host` with overlap check | Existing RO CDI mount | Per-container RO `hostPath` (`Directory`) via `/host` with overlap check | Delegated to KDP |
| A5 `HCCL_TOPO_FILE_PATH` | Default container env (post-mirror) | Default container env (post-mirror; not in CDI `containerEdits.env`) | Per-container default env (post-mirror) | Delegated to KDP |
| Incompatible v1/v1.2 ranktable warning on A5 | Warn once | Skip in CDI (v2.0 only) | Warn once (when `not kdp` and A5 requested) | Delegated to KDP |
| `host_pid` A5 derivation | Enabled when `host_pid=None` | Enabled when `host_pid=None` | Enabled when `host_pid=None` | Enabled when `host_pid=None` |

### User Stories

#### Story 1
As an operator deploying Ascend A5 workloads on `Docker + Env`, `Docker + CDI` (`Podman + CDI`), or
`Kubernetes + Env`, I want `gpustack-runtime` to inspect `/etc/hccl_rootinfo.json`, `/lib/route.conf`,
and `/etc/hixlep` through the read-only host root and mount only valid, non-overlapping entries
read-only, so that CANN 9.3 Host RoCE auto-generation, static `/etc/hixlep` Host RoCE, and UB / UBG
/ UBoE workloads all start without manual mount overrides or mount collisions.

#### Story 2
As a user scheduling Ascend A5 cards on hosts where `physical_id != logic_id`, I want
`ASCEND_VISIBLE_DEVICES` and CDI `/dev/davinci<N>` to use the DCMI device (logic) ID on A5 while
earlier Ascend generations keep `physical_id`, so that containers receive the exact NPU requested.

#### Story 3
As an operator running multi-card or SuperPod Ascend A5 workloads outside KDP, I want
`gpustack-runtime` to detect the A5 product shape via DCMI V2, inject defaulted
`HCCL_TOPO_FILE_PATH` without overriding container or mirrored env, and mount
`/usr/local/Ascend/driver` read-only when present, so that HCCL and `hccn_tool` work identically
across `Docker + Env`, `Docker + CDI`, and `Kubernetes + Env`.

#### Story 4
As a caller of `gpustack-runtime`, I want CDI device node renaming (`/dev/davinci_manager_docker`
to `/dev/davinci_manager`) and `workload_uses_ascend_a5` resource parsing to handle container paths,
integer values, empty strings, and zero-quantity requests accurately, so that CDI specs are valid
and `host_pid` never crashes or triggers on zero-NPU requests.

### Core Features & Acceptance Criteria

1. **Ascend A5 DCMI `logic_id` Addressing**
   - `AscendDetector` in [detector/ascend.py](../gpustack_runtime/detector/ascend.py) records
     `"logic_id"` in `Device.appendix` on both DCMI V1 and V2 paths so the logic ID remains
     available even when `GPUSTACK_RUNTIME_DETECT_PHYSICAL_INDEX_PRIORITY` is enabled.
   - Export `is_a5_arch_family(arch_family)` from [detector/ascend.py](../gpustack_runtime/detector/ascend.py)
     and re-export it from [cdi/ascend.py](../gpustack_runtime/deployer/cdi/ascend.py) so
     [deployer/__types__.py](../gpustack_runtime/deployer/__types__.py) does not import
     `deployer.cdi`.
   - `Deployer._detect_materials()` in [deployer/__types__.py](../gpustack_runtime/deployer/__types__.py)
     maps Ascend A5 (`is_a5_arch_family(arch_family)`) `runtime_values` to `logic_id` (falling back
     to `dev_index` only when `logic_id` is absent for synthetic callers) and keeps `physical_id`
     for non-A5 Ascend generations.
   - `AscendGenerator.generate()` in [cdi/ascend.py](../gpustack_runtime/deployer/cdi/ascend.py)
     evaluates `is_a5_arch_family()` **per device** (supporting mixed Ascend device lists): A5
     devices use `logic_id` (falling back to `dev.index` when `dev.index is not None`) for
     `/dev/davinci<N>` and `ConfigDevice.name`; non-A5 Ascend devices keep `physical_id`.
   - If an A5 device carries neither `logic_id` nor a non-`None` `dev.index`, or a non-A5 Ascend
     device lacks `physical_id`, CDI skips that device rather than guessing another device's node.

2. **A5 Conditional Host Mounts (`/etc/hccl_rootinfo.json`, `/lib/route.conf`, `/etc/hixlep`) and
   Path-Overlap Detection**
   - `resolve_a5_conditional_mounts()` in [cdi/ascend.py](../gpustack_runtime/deployer/cdi/ascend.py)
     evaluates three host paths independently through `ReadOnlyHostFS`
     ([deployer/__hostfs__.py](../gpustack_runtime/deployer/__hostfs__.py)):
     - `/etc/hccl_rootinfo.json`: regular non-symlink file, `<= 1 MiB`, valid JSON object with
       string `"version": "2.0"`.
     - `/lib/route.conf`: regular non-symlink file (resolving merged-usr `/lib -> /usr/lib` inside
       the host root).
     - `/etc/hixlep`: real non-symlink directory (`stat.S_ISDIR` on `lstat`).
   - Missing, symlinked, non-matching, or inaccessible entries are logged and skipped without
     failing workload creation. When `GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT` is empty or unavailable,
     all conditional mounts are skipped cleanly.
   - Add a shared POSIX path-component overlap helper (`mount_paths_overlap`) in
     [deployer/__hostfs__.py](../gpustack_runtime/deployer/__hostfs__.py) that returns `False` for
     empty/`None` paths, `True` when `"/"` is compared against an absolute path, and `True` when
     two normalized paths are equal or one is an ancestor of the other (for example `/etc` overlaps
     `/etc/hixlep`, and `/etc/hixlep/ub_endpoint_npu_0.json` overlaps `/etc/hixlep`, while
     `/etc/hixlep2` does not).
   - `Docker + Env` ([docker.py](../gpustack_runtime/deployer/docker.py)): mounts eligible paths
     read-only after `_mutate_create_options`, skipping any path that overlaps an existing container
     mount, mirrored mount, or normalized container file target (including inline `ContainerFile`
     entries). Gate `warn_incompatible_ascend_ranktable()` on `policy != "cdi"`.
   - `Docker + CDI` / `Podman + CDI` ([cdi/ascend.py](../gpustack_runtime/deployer/cdi/ascend.py)):
     emits read-only CDI mounts for all three eligible paths on A5 only.
   - `Kubernetes + Env` ([kubernetes.py](../gpustack_runtime/deployer/kubernetes.py)): tracks A5
     eligibility **per container** (for both `INIT` and `RUN` containers) strictly inside the
     mapped/automap resource branch when `not kdp` (never for direct KDP keys such as
     `huawei.com/npu` and never for non-Ascend sidecars). After `_mutate_create_pod`, mounts
     eligible paths read-only as `hostPath` volumes (`type="File"` for `/etc/hccl_rootinfo.json`
     and `/lib/route.conf`, `type="Directory"` for `/etc/hixlep`; never `FileOrCreate` or
     `DirectoryOrCreate`), using a dedicated collision-free Pod volume prefix (`ascend-host-<hash>`)
     appended to `pod.spec.volumes` only when at least one container mounts it, in deterministic
     order for `equal_pods`. Skips any path overlapping existing container `volumeMounts` or
     mirrored mounts, and invokes `warn_incompatible_ascend_ranktable()` once per process when
     `not kdp` and any container uses A5.
   - `Kubernetes + KDP` (`kdp` is `True`) and non-A5 Ascend generations never receive these A5
     conditional mounts from `gpustack-runtime`.

3. **Full `/usr/local/Ascend/driver` Read-Only Mount in `Env` Modes**
   - Add `resolve_ascend_driver_mount()` in [cdi/ascend.py](../gpustack_runtime/deployer/cdi/ascend.py)
     checking whether `/usr/local/Ascend/driver` exists on the host as a real non-symlink directory
     (`ReadOnlyHostFS.lstat` + `S_ISDIR`).
   - In `Docker + Env` and `Kubernetes + Env` (`not kdp`, per container inside the mapped/automap
     resource branch), when a container requests any Ascend device (A2, A3, 310P, or A5), mount
     `/usr/local/Ascend/driver` read-only after `_mutate_create_options` / `_mutate_create_pod` if
     present on the host and not overlapping any existing mount, mirrored mount, or normalized
     container file target (using `hostPath` `type="Directory"` and prefix `ascend-host-<hash>` in
     Kubernetes).
   - When the host root is unavailable or `/usr/local/Ascend/driver` is absent or symlinked, skip
     the mount without failing container creation.
   - `Docker + CDI` / `Podman + CDI` keeps its existing read-only `/usr/local/Ascend/driver` CDI
     mount. `Kubernetes + KDP` omits it (owned by the device plugin).

4. **Ascend A5 `HCCL_TOPO_FILE_PATH` Resolution and Default Injection**
   - Extend [pydcmi/__init__.py](../gpustack_runtime/detector/pydcmi/__init__.py) with:
     - `DCMI_MAIN_CMD_CHIP_INF = 12` and `DCMI_CINF_SUB_CMD_GET_SPOD_INFO = 1`.
     - Updated 48-byte `c_dcmi_spod_info` layout matching the A5 DCMI header (`sdid`, `scale_type`,
       `super_pod_id`, `server_id`, `chassis_id`, `super_pod_type`, `c_ubyte * 27` reserve).
     - `dcmiv2_get_mainboard_id(dev_id)` and `dcmiv2_get_device_info(dev_id, main_cmd, sub_cmd, buf)`
       / `dcmiv2_get_spod_info(dev_id)`.
   - Resolve the A5 product shape strictly on A5 devices (`is_a5_arch_family(arch_family)`) using
     the vendor's two-step rule:
     1. Read mainboard ID first: `0x68` maps to `card-1p`, `0x6c` maps to `card-4p`. If
        `dcmiv2_get_mainboard_id` fails (for example `DCMIError` or missing symbol), fall through
        to step 2.
     2. Read `spod_info.super_pod_type` on a successful query: `0 -> server-8p`, `1 -> pod-1d`,
        `2 -> pod-2d`, `3 -> server-16p`, `4 -> server-32p`, `5 -> card-1p`, `6 -> card-4p`.
   - Map known A5 product shapes to `HCCL_TOPO_FILE_PATH`:
     - `server-8p`: `/usr/local/Ascend/driver/topo/950/atlas_850_1.json`
     - `pod-1d`: `/usr/local/Ascend/driver/topo/950/atlas_950_1.json`
     - `pod-2d`: `/usr/local/Ascend/driver/topo/950/atlas_950_2.json`
     - `server-16p`: `/usr/local/Ascend/driver/topo/950/atlas_850_2.json`
     - `server-32p`: `/usr/local/Ascend/driver/topo/950/atlas_850_3.json`
     - `card-1p`: `/usr/local/Ascend/driver/topo/950/atlas_350_1.json`
     - `card-4p`: `/usr/local/Ascend/driver/topo/950/atlas_350_3.json`
   - If both queries fail, a symbol is missing, or the product code is unknown, log at info/debug
     level and omit `HCCL_TOPO_FILE_PATH` without failing detection or deployment.
   - Inject `HCCL_TOPO_FILE_PATH` as a default **container** environment variable (never inside CDI
     `containerEdits.env`) **after** `_mutate_create_options` / `_mutate_create_pod` for Ascend A5
     containers across `Docker + Env`, `Docker + CDI` (`Podman + CDI`), and `Kubernetes + Env`.
     Check key presence only so empty string `""`, Kubernetes `value_from`, container-declared env,
     and mirrored env are never overwritten. Omit it in `Kubernetes + KDP`, for direct KDP keys,
     and on non-A5 Ascend generations.

5. **CDI Device Node Swap and `workload_uses_ascend_a5` Fixes**
   - In [cdi/__utils__.py](../gpustack_runtime/deployer/cdi/__utils__.py), fix
     `device_to_cdi_device_node(path, container_path=...)` so `ConfigDeviceNode.path` is the
     container path (`container_path or dev.path`) and `ConfigDeviceNode.host_path` is the host
     path (`dev.path` when `container_path` is provided and differs from `dev.path`, else `None`).
   - In [cdi/ascend.py](../gpustack_runtime/deployer/cdi/ascend.py), update
     `workload_uses_ascend_a5()` so that:
     - Empty or `None` resource values are skipped before calling `get_device_arch_families()` (so
       an empty list never widens to `all_devices=True`).
     - Non-string resource values (such as `int` or `float`) are converted safely via `str(r_v)`
       before splitting.
     - Zero-quantity requests (`0`, `"0"`, `"0.0"`, `"0m"`) are ignored strictly in the
       device-plugin (`cdi_kind`) branch, while `0` / `"0"` on mapped or automap keys remains
       device index `0`.
   - Coerce resource values safely with `str(r_v)` before `.split(",")` in
     [docker.py](../gpustack_runtime/deployer/docker.py),
     [podman.py](../gpustack_runtime/deployer/podman.py), and
     [kubernetes.py](../gpustack_runtime/deployer/kubernetes.py).

### Notes / Constraints / Caveats

- **Ascend A5 communication plane boundary**: Ascend A5 runs HIXL / MemFabric over two hardware
  planes: on-die UB / UBG / UBoE (`ub_ctp:device`, `ub_rtp:device`, `uboe:device`) and Linux Host
  RoCE (`roce:host` over `/dev/infiniband`). Conditionally mounting `/etc/hixlep` read-only when
  present on the host does not interfere with UB / UBG / UBoE workloads, because HIXL only reads
  `/etc/hixlep` when an upper layer points `ascend_local_comm_res_path` or `local_comm_res_path` at
  it.
- **Host-root confinement**: All host filesystem probes for conditional mounts use
  `ReadOnlyHostFS` rooted at `GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT` (default `"/host"`). Never fall
  back silently to `"/"` when `"/host"` is absent, so a containerized deployer without `/host` never
  inspects its own container rootfs. Bare-metal operators can set
  `GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT=/` explicitly.
- **Kubernetes `Env` remote deployment safety**: In `Kubernetes + Env`, conditional mounts only
  emit when `GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT` is mounted and valid (such as a node-local worker
  Pod). Remote deployers without `/host` skip conditional host mounts cleanly; a deployer with
  `/host` mounted that intentionally targets a different node must set
  `GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT=""` to avoid probing local node paths for a remote node.
- **Static CDI mount overlap caveat**: `AscendGenerator.generate()` emits host-wide CDI mounts
  (including `/etc/hixlep` and `/usr/local/Ascend/driver`) without per-container overlap filtering,
  as CDI specs are generated per host rather than per container.
- **Container / Pod recreation behavior**: On `Kubernetes + Env`, adding new `hostPath` volumes,
  mounts, or `HCCL_TOPO_FILE_PATH` causes `equal_pods` to recreate an existing Pod once on
  re-deploy, so volume, mount, and env ordering must stay deterministic. On Docker and Podman
  (once PR #59 spec-hash recreation is present on `main`), adding mounts or `HCCL_TOPO_FILE_PATH`
  updates the spec hash for Ascend containers on subsequent `create_workload()` calls while leaving
  non-Ascend workloads untouched.
- **Public API stability**: Keep `detect_devices()`, `WorkloadPlan`, and `create_workload()`
  signatures unchanged.

### Boundaries

- **Always:**
  - Keep `from __future__ import annotations as __future_annotations__` at the top of every package
    module.
  - Use `ReadOnlyHostFS` with `lstat` (rejecting leaf symlinks) for every host-root mount probe.
  - Use `mount_paths_overlap()` (equal, ancestor, or descendant) after `_mutate_*` before appending
    any conditional mount in Docker and Kubernetes.
  - Keep `Kubernetes + KDP` (and direct KDP resource keys) free of runtime-side A5 host mounts,
    driver mounts, and `HCCL_TOPO_FILE_PATH`.
  - Keep `HCCL_TOPO_FILE_PATH` strictly as a post-mirror container env default (never in CDI
    `containerEdits.env`) that preserves caller-declared env, empty string `""`, `value_from`, and
    mirrored env.
  - Run `make lint`, `make test`, and `make docs` before completion.
- **Ask first:**
  - Changing any public dataclass field on `WorkloadPlan`, `Container`, or `Device`.
  - Adding new environment variables to `gpustack_runtime/envs.py`.
  - Changing `GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT`'s default or adding silent fallback to `"/"`.
- **Never:**
  - Use Kubernetes `FileOrCreate` or `DirectoryOrCreate` for `/etc/hccl_rootinfo.json`,
    `/lib/route.conf`, `/etc/hixlep`, or `/usr/local/Ascend/driver`.
  - Mount `/etc/hccl_rootinfo.json` on Ascend A5 without verifying regular non-symlink status,
    `1 MiB` size limit, and JSON `"version": "2.0"`.
  - Inject host `libnl*` into Ascend A5 CDI mounts.
  - Require real Ascend hardware or a live container runtime in unit tests.

### Risks and Mitigations

- **RO-mounting full `/usr/local/Ascend/driver` in `Env` modes may conflict with older or custom
  `ascend-docker-hook` releases if the hook attempts `mkdir` under a read-only mount (`EROFS`)** ->
  Matches the established Kubernetes device-plugin mount behavior tested with `ascend-docker-runtime`;
  operators on custom runtimes can disable host-root mounts cleanly via
  `GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT=""` or supply an explicit overlapping mount to yield.
- **Duplicate or conflicting mount on a container that already mounts `/etc`, `/usr/local/Ascend`,
  or a child file under `/etc/hixlep` (including inline `ContainerFile` targets)** -> Run
  `mount_paths_overlap()` after `_mutate_*` against all explicit mounts, mirrored mounts, and
  normalized `ContainerFile` targets before appending any conditional mount.
- **Multi-container Kubernetes Pod volume-name collision when Container A mounts a custom
  ConfigMap/RW volume at the same path Container B auto-mounts as RO `hostPath`** -> Use a
  dedicated `ascend-host-<hash>` volume name prefix and append each volume to `pod.spec.volumes`
  only if at least one container mounts it, in deterministic order.
- **DCMI V2 `dcmiv2_get_mainboard_id` or `dcmiv2_get_device_info` unsupported on an older driver or
  incomplete mock** -> Fall through from `dcmiv2_get_mainboard_id` errors to `spod_info`; treat
  query errors, missing symbols, and unknown product codes as non-fatal, log at debug/info level,
  and omit `HCCL_TOPO_FILE_PATH`.
- **`c_dcmi_spod_info` struct size mismatch or `_PrintableStructure` decode error on binary
  padding** -> Match the exact 48-byte C struct layout (`5 * c_uint + c_ubyte + 27 * c_ubyte`),
  keep `reserve` as `c_ubyte * 27`, and pass `ctypes.sizeof(info)` as the in-out buffer size.
- **Ascend A2/A3 regression from A5 `logic_id` change** -> Gate `logic_id` addressing per device
  strictly on `is_a5_arch_family()`, and keep existing Ascend 310P / 910B non-contiguous
  `physical_id` unit tests passing alongside new A5 `physical_id != logic_id` tests.
- **Breaking existing tests that asserted `/etc/hixlep` is excluded or mocked the old
  `device_to_cdi_device_node` field swap** -> Update those test expectations explicitly with clear
  contract comments during implementation.

## Design Details

### Commands

**Execution environment (confirmed):** Local workstation (no Ascend hardware or live
Docker/Podman/Kubernetes daemon required; verified locally with `uv run pytest`). Run from the
repository root:

```bash
make lint
make test
make docs
```

Targeted pytest runs during development:

```bash
uv run pytest -v \
  tests/gpustack_runtime/detector/test_ascend.py \
  tests/gpustack_runtime/deployer/test_hostfs.py \
  tests/gpustack_runtime/deployer/test_ascend_ranktable.py \
  tests/gpustack_runtime/deployer/test_visible_devices_ordering.py \
  tests/gpustack_runtime/deployer/test_host_pid.py \
  tests/gpustack_runtime/deployer/test_ascend_a5_host_mounts.py \
  tests/gpustack_runtime/deployer/test_kubernetes_ascend_a5.py
```

### Project Structure

| File | Responsibility |
| --- | --- |
| [gpustack_runtime/detector/pydcmi/__init__.py](../gpustack_runtime/detector/pydcmi/__init__.py) | DCMI V2 `mainboard_id` and `spod_info` bindings, `DCMI_MAIN_CMD_CHIP_INF` / `DCMI_CINF_SUB_CMD_GET_SPOD_INFO`, and 48-byte A5 `c_dcmi_spod_info` layout. |
| [gpustack_runtime/detector/ascend.py](../gpustack_runtime/detector/ascend.py) | Export `is_a5_arch_family()`, record `logic_id` in `Device.appendix`, and resolve A5 product shape / `HCCL_TOPO_FILE_PATH`. |
| [gpustack_runtime/deployer/__hostfs__.py](../gpustack_runtime/deployer/__hostfs__.py) | Shared `mount_paths_overlap()` helper alongside `ReadOnlyHostFS`. |
| [gpustack_runtime/deployer/__types__.py](../gpustack_runtime/deployer/__types__.py) | Generation-aware Ascend `runtime_values` (`logic_id` on A5, `physical_id` on non-A5) and A5 topology env material (importing `is_a5_arch_family` from `detector.ascend`). |
| [gpustack_runtime/deployer/cdi/__utils__.py](../gpustack_runtime/deployer/cdi/__utils__.py) | Fix `device_to_cdi_device_node` `path` vs `host_path` assignment. |
| [gpustack_runtime/deployer/cdi/ascend.py](../gpustack_runtime/deployer/cdi/ascend.py) | Per-device A5 `logic_id` CDI nodes, `/etc/hixlep` and `/usr/local/Ascend/driver` host-root resolvers, and `workload_uses_ascend_a5` fixes. |
| [gpustack_runtime/deployer/docker.py](../gpustack_runtime/deployer/docker.py) | CDI ranktable warning gate, overlap-safe A5 conditional & Ascend driver RO mounts, and post-mirror default `HCCL_TOPO_FILE_PATH` injection. |
| [gpustack_runtime/deployer/podman.py](../gpustack_runtime/deployer/podman.py) | Safe `str(r_v)` coercion and post-mirror default `HCCL_TOPO_FILE_PATH` injection for A5. |
| [gpustack_runtime/deployer/kubernetes.py](../gpustack_runtime/deployer/kubernetes.py) | Per-container `Kubernetes + Env` A5 conditional & Ascend driver `hostPath` mounts, ranktable warning, and post-mirror default `HCCL_TOPO_FILE_PATH` (keeping `KDP` untouched). |
| `tests/gpustack_runtime/` | Hardware-free unit tests covering all new and updated contracts, including proposed `tests/gpustack_runtime/deployer/test_kubernetes_ascend_a5.py`. |

### Code Style

Follow `AGENTS.md` Python conventions: `from __future__ import annotations as __future_annotations__`,
Google-style docstrings, explicit error handling, and short plain comments without decorative
symbols. Example from [gpustack_runtime/deployer/cdi/ascend.py](../gpustack_runtime/deployer/cdi/ascend.py):

```python
def is_a5_arch_family(arch_family: str | None) -> bool:
    """
    Report whether an Ascend architecture family belongs to the A5 (Ascend 950)
    generation.

    Args:
        arch_family:
            The Ascend SoC or architecture family name (e.g., ``"Ascend950PR"``).

    Returns:
        True if the architecture family maps to CANN variant ``"950"``.

    """
    return get_ascend_cann_variant(arch_family) == _A5_CANN_VARIANT
```

### Implementation Plan

Parallel entry frontier: `T1` and `T2` own disjoint paths and run concurrently; `T4` and `T5` own
disjoint deployer paths and run concurrently after `T3` (`{T1 ∥ T2} → T3 → {T4 ∥ T5}`).

- [x] **T1 · Add DCMI V2 product bindings, `logic_id`, `is_a5_arch_family`, and A5 `HCCL_TOPO_FILE_PATH` resolution**
      Blocked by: None
      Owns: `gpustack_runtime/detector/pydcmi/__init__.py`, `gpustack_runtime/detector/ascend.py`, `tests/gpustack_runtime/detector/test_ascend.py`
      Gate: review
      Acceptance: `pydcmi` defines `DCMI_MAIN_CMD_CHIP_INF = 12`, `DCMI_CINF_SUB_CMD_GET_SPOD_INFO = 1`, 48-byte `c_dcmi_spod_info` (`sdid`, `scale_type`, `super_pod_id`, `server_id`, `chassis_id`, `super_pod_type`, `c_ubyte * 27` reserve), `dcmiv2_get_mainboard_id(dev_id)`, and `dcmiv2_get_device_info` / `dcmiv2_get_spod_info(dev_id)`; `detector/ascend.py` exports `is_a5_arch_family()` and resolves A5 `HCCL_TOPO_FILE_PATH` using the two-step rule (mainboard `0x68`/`0x6c` with error fallthrough to `spod_info.super_pod_type` `0..6` -> 7 topology paths, gated strictly on A5, non-fatal on error, missing symbol, or unknown code); `AscendDetector` records `"logic_id"` on V1 and V2 (preserved when `GPUSTACK_RUNTIME_DETECT_PHYSICAL_INDEX_PRIORITY=True`) and `"hccl_topo_file_path"` on A5 V2 devices (queried once per detect pass); unit tests pin struct size/offsets, non-UTF-8 reserve stringification, all 7 product shapes, mainboard error fallthrough, unknown/error omission, and `logic_id` preservation.
      Verify: `uv run pytest -v tests/gpustack_runtime/detector/test_ascend.py && make lint`

- [ ] **T2 · Add `mount_paths_overlap()` in hostfs and fix `device_to_cdi_device_node()` path mapping**
      Blocked by: None
      Owns: `gpustack_runtime/deployer/__hostfs__.py`, `gpustack_runtime/deployer/cdi/__utils__.py`, `tests/gpustack_runtime/deployer/test_hostfs.py`
      Gate: review
      Acceptance: `deployer/__hostfs__.py` exports `mount_paths_overlap(a, b)` handling exact match, ancestor/descendant (including `"/"` vs absolute paths), sibling non-overlap (`/etc/hixlep2`), trailing slashes/`//`, and empty/`None` (`False`); `device_to_cdi_device_node(path, container_path=...)` in `deployer/cdi/__utils__.py` sets `ConfigDeviceNode.path = container_path or dev.path` and `host_path = dev.path` only when `container_path` differs from `dev.path` (else `None`); direct unmocked unit tests in `test_hostfs.py` cover all overlap edge cases and `device_to_cdi_device_node` mapping.
      Verify: `uv run pytest -v tests/gpustack_runtime/deployer/test_hostfs.py && make lint`

- [ ] **T3 · Align shared Deployer materials and Ascend CDI/host-mount helpers**
      Blocked by: T1, T2
      Owns: `gpustack_runtime/deployer/__types__.py`, `gpustack_runtime/deployer/cdi/ascend.py`, `tests/gpustack_runtime/deployer/test_ascend_ranktable.py`, `tests/gpustack_runtime/deployer/test_visible_devices_ordering.py`, `tests/gpustack_runtime/deployer/test_host_pid.py`
      Gate: review
      Acceptance: `deployer/__types__.py` imports `is_a5_arch_family` from `detector.ascend` (never `deployer.cdi`), maps Ascend A5 `runtime_values` to `logic_id` (falling back to `dev_index` only when `logic_id` is absent) while keeping `physical_id` on non-A5 Ascend, and exposes A5 `hccl_topo_file_path` on `DevicesMaterial` / `Deployer`; `cdi/ascend.py` re-exports `is_a5_arch_family`, selects `logic_id` vs `physical_id` per device in `AscendGenerator.generate()` (skipping devices without a valid ID and keeping `HCCL_TOPO_FILE_PATH` out of CDI `containerEdits.env`), extends `resolve_a5_conditional_mounts()` with real non-symlink directory `/etc/hixlep`, adds `resolve_ascend_driver_mount()` for real non-symlink directory `/usr/local/Ascend/driver`, and fixes `workload_uses_ascend_a5()` (`str(r_v)`, skip empty/`None` before `get_device_arch_families`, ignore zero-quantity KDP requests while keeping mapped-key `0` as index `0`); unit tests cover mixed A2+A5 CDI, `physical_id != logic_id` under `PHYSICAL_INDEX_PRIORITY` on/off, `/etc/hixlep` & driver symlink/file/dir checks, and `workload_uses_ascend_a5` edge cases.
      Verify: `uv run pytest -v tests/gpustack_runtime/deployer/test_ascend_ranktable.py tests/gpustack_runtime/deployer/test_visible_devices_ordering.py tests/gpustack_runtime/deployer/test_host_pid.py tests/gpustack_runtime/detector/test_ascend.py && make lint`

- [ ] **T4 · Wire Ascend A5 mounts, driver mount, overlap checks, CDI warning gate, and `HCCL_TOPO_FILE_PATH` in Docker and Podman deployers**
      Blocked by: T3
      Owns: `gpustack_runtime/deployer/docker.py`, `gpustack_runtime/deployer/podman.py`, `tests/gpustack_runtime/deployer/test_ascend_a5_host_mounts.py`
      Gate: review
      Acceptance: `DockerDeployer` gates `warn_incompatible_ascend_ranktable()` on `policy != "cdi"`, coerces resource values via `str(r_v)`, applies overlap-safe (`mount_paths_overlap`) read-only A5 conditional mounts (`/etc/hccl_rootinfo.json` v2.0, `/lib/route.conf`, `/etc/hixlep`) and Ascend `/usr/local/Ascend/driver` mount in `Env` mode after `_mutate_create_options` (checking explicit mounts, mirrored mounts, and normalized `ContainerFile` targets including inline files), and injects default `HCCL_TOPO_FILE_PATH` after `_mutate_create_options` in both `Env` and `CDI` modes only when the key is absent (preserving `""` and mirrored env); `PodmanDeployer` coerces `str(r_v)` and injects default `HCCL_TOPO_FILE_PATH` after `_mutate_create_options` with identical precedence; `test_ascend_a5_host_mounts.py` updates the legacy `/etc/hixlep` exclusion test and covers all mounts, ancestor/descendant/inline-file overlap suppression, 3-tier `HCCL_TOPO_FILE_PATH` precedence, and `Docker + CDI` warning suppression.
      Verify: `uv run pytest -v tests/gpustack_runtime/deployer/test_ascend_a5_host_mounts.py tests/gpustack_runtime/deployer/test_host_pid.py && make lint`

- [ ] **T5 · Wire `Kubernetes + Env` Ascend A5 mounts, driver mount, ranktable warning, and `HCCL_TOPO_FILE_PATH` (keeping `KDP` untouched)**
      Blocked by: T3
      Owns: `gpustack_runtime/deployer/kubernetes.py`, `tests/gpustack_runtime/deployer/test_kubernetes_ascend_a5.py`
      Gate: review
      Acceptance: `KubernetesDeployer` coerces `str(r_v)`, tracks per-container (`INIT` and `RUN`) Ascend driver, A5 conditional mounts, and A5 `HCCL_TOPO_FILE_PATH` strictly inside the mapped/automap resource branch when `not kdp` (never for direct KDP keys like `huawei.com/npu`, never for non-Ascend sidecars, never when `kdp` is `True`), warns once via `warn_incompatible_ascend_ranktable()` when `not kdp` and any container uses A5, and after `_mutate_create_pod` injects default `HCCL_TOPO_FILE_PATH` (preserving `""`, `value_from`, and mirrored env) plus overlap-safe read-only `hostPath` volumes (`type="File"` / `type="Directory"`, never `*OrCreate`, dedicated `ascend-host-<hash>` volume name prefix, added to `pod.spec.volumes` only if mounted, deterministic ordering for `equal_pods`); `test_kubernetes_ascend_a5.py` verifies all `Env` vs `KDP` boundaries, multi-container Pods (sidecar + INIT + ConfigMap/hostPath volume isolation), direct KDP key under `policy="env"`, mirrored mount/env yielding, 3-tier `HCCL_TOPO_FILE_PATH` precedence, ranktable warning, and `equal_pods` idempotency.
      Verify: `uv run pytest -v tests/gpustack_runtime/deployer/test_kubernetes_ascend_a5.py tests/gpustack_runtime/deployer/test_ascend_a5_host_mounts.py && make lint`

### Test Plan
[ ] I/we understand the owners of the involved components may require updates to existing tests to make this
code solid enough prior to committing the changes necessary to implement this enhancement.

#### Prerequisite testing updates
- Update `_FakeDCMIV2` in [tests/gpustack_runtime/detector/test_ascend.py](../tests/gpustack_runtime/detector/test_ascend.py) to support optional `dcmiv2_get_mainboard_id` and `dcmiv2_get_device_info` calls without breaking existing DCMI V2 tests.
- Update the legacy `/etc/hixlep` exclusion assertion in [tests/gpustack_runtime/deployer/test_ascend_a5_host_mounts.py](../tests/gpustack_runtime/deployer/test_ascend_a5_host_mounts.py) to reflect the converged read-only `/etc/hixlep` conditional mount contract.
- Keep existing Ascend A2/A3/310P non-contiguous `physical_id` fixtures in [tests/gpustack_runtime/deployer/test_visible_devices_ordering.py](../tests/gpustack_runtime/deployer/test_visible_devices_ordering.py) intact as regression guards.

#### Unit tests
All tests run locally with faked `pydcmi`, synthetic host-root temp directories, and faked Docker/Podman/Kubernetes clients (no real hardware or runtime daemon). Target >= 90% branch coverage on newly added/modified helpers across:
- `gpustack_runtime/detector` (`test_ascend.py`): `2026-12-14` - `>= 90%` (48-byte `c_dcmi_spod_info` ABI & non-UTF-8 reserve, 7 A5 product shapes, mainboard error fallthrough, unknown/error omission, `logic_id` under `PHYSICAL_INDEX_PRIORITY` on/off).
- `gpustack_runtime/deployer/__hostfs__` & `cdi/__utils__` (`test_hostfs.py`): `2026-12-14` - `>= 95%` (`mount_paths_overlap` edge cases, unmocked `device_to_cdi_device_node` `path`/`host_path` mapping).
- `gpustack_runtime/deployer/__types__` & `cdi/ascend` (`test_ascend_ranktable.py`, `test_visible_devices_ordering.py`, `test_host_pid.py`): `2026-12-14` - `>= 90%` (A5 `logic_id` vs non-A5 `physical_id`, mixed A2+A5 CDI, `/etc/hixlep` & driver dir/symlink/file/missing checks, `workload_uses_ascend_a5` int/empty/KDP-zero/mapped-zero cases).
- `gpustack_runtime/deployer/docker` & `podman` (`test_ascend_a5_host_mounts.py`): `2026-12-14` - `>= 90%` (Docker Env mounts + overlap suppression including inline `ContainerFile`, Ascend driver mount, 3-tier `HCCL_TOPO_FILE_PATH` precedence in Docker Env/CDI & Podman CDI, `Docker + CDI` ranktable warning suppression).
- `gpustack_runtime/deployer/kubernetes` (`test_kubernetes_ascend_a5.py`): `2026-12-14` - `>= 90%` (`Kubernetes + Env` mounts/warning/topo, `KDP` & direct-KDP-key omission, multi-container Pod isolation & volume name non-collision, mirrored mount/env yielding, `equal_pods` idempotency).

#### Integration tests
- Full repository suite (`make lint && make test && make docs`) verifying all existing and new tests pass together with zero lint or doc-build regressions.

#### e2e tests
None in CI (this repository's testing contract forbids requiring real Ascend 950 hardware or live container runtimes; live Ascend 950 verification against `ascend-docker-runtime >= 26.0` and CANN 9.3 runs out-of-band on hardware nodes).

## Alternatives

- **Mounts and addressing only (defer `HCCL_TOPO_FILE_PATH` and `Env` driver tree mount)**: Avoids
  adding DCMI V2 mainboard/SuperPod bindings, but leaves `Docker + Env`, `Docker + CDI`, and
  `Kubernetes + Env` inconsistent with KDP and requires manual user configuration for A5 HCCL
  topology and `hccn_tool`. Rejected in favor of full parity across all three modes.
- **Emit `HCCL_TOPO_FILE_PATH` inside CDI `containerEdits.env`**: Would apply automatically to
  standalone CDI consumers, but CDI `containerEdits.env` overwrites container-declared and mirrored
  env at OCI runtime time, violating the default-only precedence contract. Rejected in favor of
  post-mirror container env defaults in `DockerDeployer`, `PodmanDeployer`, and
  `KubernetesDeployer`.
- **Mount `/usr/local/Ascend/driver` on Ascend A5 only in `Env` modes**: Limits scope to A5, but
  leaves A2/A3 `Env` workloads without `hccn_tool` on hosts that do not ship `/etc/hccn.conf`.
  Rejected because the full driver tree is host-owned across all Ascend generations and matches
  both CDI mode and the Kubernetes device plugin.
- **Gate `/etc/hixlep` conditional mount on `Container.rdma == True`**: Would prevent mounting
  `/etc/hixlep` on non-RDMA A5 containers, but deviates from the device plugin contract and breaks
  callers that do not toggle `Container.rdma` when testing static `/etc/hixlep` files. Rejected
  because mounting `/etc/hixlep` read-only on presence does not affect UB / UBG / UBoE workloads.

## Open Questions

None. All scope, mode, and implementation design decisions are confirmed.
