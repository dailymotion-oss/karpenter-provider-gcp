# Proposal: Sysctls for GCE NodeClasses

- **Status**: Draft
- **Authors**: @regisbelson
- **Created**: 2026-12-08
- **Related Issues**: N/A

---

## Summary

GKE node pools can set Linux kernel parameters at boot through `linuxNodeConfig.sysctls`. Karpenter-GCP has no equivalent. A node that Karpenter launches gets whatever sysctls the bootstrap node pool has, and a `GCENodeClass` cannot change them.

This proposal adds `GCENodeClass.spec.linuxNodeConfig.sysctls`, a map of kernel parameter names to values. When it is set, the instance provider writes the `kube-env` entry that GKE writes for a node pool with sysctls, and the GKE node bootstrap applies them. The field name and shape mirror the GKE v1 node pool API field [`LinuxNodeConfig.sysctls`](https://docs.cloud.google.com/kubernetes-engine/docs/reference/rest/v1/LinuxNodeConfig).

The static hugepages proposal ([0008](0008-static-hugepages.md)) lists `sysctls` as future work for `linuxNodeConfig`.

---

## Motivation

### Problem Statement

Some workloads need node-wide kernel parameters that a pod cannot set for itself:

- Search and vector engines such as Vespa, Elasticsearch and Qdrant need `vm.max_map_count: 262144`. It is not a namespaced sysctl, so a pod `securityContext.sysctls` entry cannot set it.
- Proxies and gateways with many connections raise `net.core.somaxconn` and the TCP buffer sizes for the whole node.

On GKE the node pool sets them:

```yaml
linuxNodeConfig:
  sysctls:
    vm.max_map_count: "262144"
```

With Karpenter-GCP today, every node copies the `SYSCTL_OVERRIDES` entry of the bootstrap node pool. This has two problems:

- All NodeClasses of a cluster share one set of sysctls, because they share one bootstrap pool. A cluster cannot have a NodeClass for a search engine and another with the defaults.
- The sysctls of Karpenter nodes are set on an object that is not a Karpenter object. Changing them means changing the bootstrap node pool, and the Karpenter nodes do not drift.

The usual workarounds do not apply, for the reasons given in proposal 0008: `spec.metadata` rejects `kube-env` and `startup-script`, `GCENodeClass` has no `userData`, and a privileged DaemonSet applies the values after pods can already be scheduled on the node.

### Goals

- Apply a set of sysctls on every node that a `GCENodeClass` launches.
- Use the same boot mechanism as GKE node pools.
- Keep the API shape and field name of the GKE node pool API.
- Leave existing `GCENodeClass` objects, their nodes and their drift hashes unchanged.

### Non-Goals

- Checking names and values against the list of sysctls that GKE supports. See [Validation](#validation).
- Other `linuxNodeConfig` fields such as `cgroupMode` or `transparentHugepageEnabled`.
- The kubelet `allowedUnsafeSysctls` setting, which controls what pods may set.

---

## Proposal

### Overview

Before: Karpenter nodes have the sysctls of the bootstrap node pool. No `GCENodeClass` can change them.

After: an operator sets them on the class:

```yaml
apiVersion: karpenter.k8s.gcp/v1alpha1
kind: GCENodeClass
metadata:
  name: search
spec:
  imageSelectorTerms:
    - alias: ContainerOptimizedOS@latest
  linuxNodeConfig:
    sysctls:
      vm.max_map_count: "262144"
      net.core.somaxconn: "32768"
```

A class without `sysctls` behaves as it does today.

### Design Details

#### API

```go
type LinuxNodeConfig struct {
	// ...
	// Sysctls are the Linux kernel parameters that the node applies at boot.
	// Mirrors GKE node pool linux_node_config.sysctls.
	// +optional
	Sysctls map[string]SysctlValue `json:"sysctls,omitempty"`
}

type SysctlValue string
```

GKE uses `map<string, string>`, so the field does the same.

#### Bootstrap

A GKE node pool with `linuxNodeConfig.sysctls: {net.core.somaxconn: "32768"}` produces a node whose `kube-env` differs from a node pool without sysctls in one entry:

```yaml
# without sysctls
SYSCTL_OVERRIDES: ""
# with sysctls
SYSCTL_OVERRIDES: net.core.somaxconn=32768
```

This was read from the instance templates of two node pools of the same GKE 1.36 cluster.

A new `patchSysctlsKubeEnv` runs in `setupInstanceMetadata`, next to `patchHugepagesKubeEnv`:

- When `sysctls` has entries, it sets `SYSCTL_OVERRIDES` to the `name=value` pairs, sorted by name and joined with commas.
- When `sysctls` is omitted or empty, it leaves the entry of the source node pool as it is.

The entries replace the source entry as a whole. They are not merged with it, so the class alone decides the sysctls of its nodes.

#### Omitted field keeps the source value

`hugepages` and `swapConfig` do not inherit from the source node pool. This proposal keeps the source sysctls when the field is omitted, for one reason: clusters that run Karpenter-GCP today already get the bootstrap pool's sysctls on their nodes. Dropping them on upgrade would change the kernel settings of new nodes without any change to a `GCENodeClass`, and without drift, so a cluster would run a mix of old and new nodes.

The beta graduation proposal ([#786](https://github.com/karpenter-gcp/karpenter-provider-gcp/pull/786)) lists Linux sysctls as M05 and asks for "omission-preserving semantics" on such fields. If the maintainers prefer no inheritance, the change is one line (`UnsetKubeEnvEntry`) and a migration note. See [Open Questions](#open-questions).

#### Validation

Names and values end up in one comma-separated line of `kube-env`, so the CRD rejects anything that can break out of it:

- A name is two or more segments of `[a-z0-9_-]` separated by dots.
- A value is one or more tokens of `[A-Za-z0-9_.-]` separated by single spaces, at most 128 characters. Spaces are needed for parameters such as `net.ipv4.tcp_rmem: "4096 87380 6291456"`.
- At most 64 entries.

The CRD does not check names against the sysctls that GKE supports. GKE extends that list with new releases, and a copy in the provider would reject valid parameters until the next provider release. An unsupported name is passed to the node bootstrap as is.

#### Drift

`GCENodeClass.Hash()` uses `IgnoreZeroValue` and `ZeroNil`, so a class without `sysctls` keeps its hash. `GCENodeClassHashVersion` does not change. A change to `sysctls` changes the hash, so the nodes of that class drift and are replaced. Sysctls are only applied at boot, so this is the correct behavior.

#### Scheduling

Sysctls do not change node capacity. The instance type provider needs no change.

---

## Risks and Mitigations

| Risk                                                     | Likelihood | Impact                                                    | Mitigation                                                                                                                                                                                                 |
|----------------------------------------------------------|------------|-----------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| GKE changes the `SYSCTL_OVERRIDES` `kube-env` entry      | Low        | Nodes boot with default kernel parameters                 | Same kind of dependency as `HUGEPAGE_2M` and `SECONDARY_BOOT_DISKS`. A unit test pins the entry and an e2e test reads the value on the node.                                                               |
| The separator for several sysctls is not a comma         | Low        | Only the first sysctl, or none, is applied                | Only a single-entry node pool was observed. Confirm with a node pool that sets two sysctls before the implementation merges, and cover two sysctls in the e2e test. See [Open Questions](#open-questions). |
| An operator sets a sysctl that GKE does not support      | Medium     | The node bootstrap ignores it or fails                    | Document that names are not checked. The e2e test for an unsupported name records what the bootstrap does.                                                                                                 |
| A value breaks the `kube-env` YAML or adds another entry | Low        | A crafted `GCENodeClass` changes other bootstrap settings | The CRD patterns allow no comma, newline, quote, colon or `#`. Unit tests cover the rejected forms.                                                                                                        |

---

## Test Plan

### Unit Tests

- `buildInstance` with three sysctls writes them to `SYSCTL_OVERRIDES` sorted by name, and removes the sysctls of the source node pool.
- `buildInstance` with no `sysctls` keeps the `SYSCTL_OVERRIDES` entry of the source node pool.
- The CRD accepts `net.core.somaxconn` and rejects names without a dot, with uppercase letters, or with `=`, `,` or a newline.
- The CRD value pattern accepts `32768` and `4096 87380 6291456`, and rejects empty values and values with `,`, `"`, `:`, `#` or a newline.

### E2E / Integration Tests

- Launch a node from a class with `vm.max_map_count: "262144"` and `net.core.somaxconn: "32768"`, on ContainerOptimizedOS and Ubuntu. A pod on the node reads both values from `/proc/sys`.

---

## Alternatives Considered

### A privileged DaemonSet

A DaemonSet with `sysctl -w` needs no provider change. It runs after the node is ready, so pods can start before the values are set, unless a startup taint gates the node. It also needs a privileged pod on every node, which many clusters do not allow.

### Change the bootstrap node pool

This works today, but it applies to every NodeClass of the cluster, and existing Karpenter nodes do not drift.

### Merge with the source sysctls

The class entries could be added to the source entries. The result would depend on two objects, and removing a source sysctl for one class would need a way to express "unset". Replacing the entry is simpler to reason about.

---

## Open Questions

1. **Omitted field**: keep the source node pool's sysctls (this proposal) or clear them, as `hugepages` and `swapConfig` do? Open.
2. **Separator**: `SYSCTL_OVERRIDES` with several sysctls is assumed to be comma-separated, like `EXTRA_POD_SYSCTLS` in the same `kube-env`. To confirm on a node pool with two sysctls. Open.
