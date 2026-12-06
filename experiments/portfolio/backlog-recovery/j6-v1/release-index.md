# J6 registered evidence release index

**Status: published.** The pre-release [`j6-v1-evidence`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/tag/j6-v1-evidence) was published on 2026-12-06 with the owner's approval. Its target is `d7e25745bb380c49016a2bd70a34b52b2545cef1`.

| Campaign | Source | Public evidence pre-release |
| --- | --- | --- |
| `j6-v1` | Qualification [run `47641928215`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47641928215/attempts/1) and measurement [run `47643904280`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/actions/runs/47643904280/attempts/1), attempt 1, at `d7e25745bb380c49016a2bd70a34b52b2545cef1` | [`j6-v1-evidence`](https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/tag/j6-v1-evidence) |

## Assets

Each asset is the `j6.zip` packet extracted from the named Actions artifact, published under the asset name shown. It is the exact input of `scripts/j6_results.py`; the SHA-256 and byte count below were computed on the local copies and are the values the verifier accepted. GitHub's asset digests for the five published assets equal these `j6.zip` SHA-256 values, and the asset sizes equal the byte counts. The Actions artifact wrapper (a ZIP that contains `j6.zip`) has its own size and digest, recorded for traceability. All five Actions artifacts expire on 2027-03-06; the release assets are the durable copies. No asset exceeds the 2 GiB release asset limit, so nothing is split.

| Packet | Asset name | `j6.zip` bytes | `j6.zip` SHA-256 | Actions artifact (ID, name, bytes, digest) |
| --- | --- | ---: | --- | --- |
| qualification | `j6-v1--r47641928215--a1--qualification--artifact-15985380554.zip` | 148,385,036 | `dd2e5ef85861e364ca4d6c6853d91a8b20cb86b3169101afd1ebae26ba209464` | 15985380554, `j6-qualification-47641928215-1`, 148,390,152, `sha256:87bd344525c48c6b1938d4e6bb0dd3e2a82de734c6b2739f3c159734f8e7188f` |
| outage-1 | `j6-v1--r47643904280--a1--outage-1--artifact-15986340625.zip` | 151,542,312 | `80027769f065314149a2a7a2f4d385e7f8a68dcdf956be94f85e2b871301a3e5` | 15986340625, `j6-outage-1-47643904280-1`, 151,542,438, `sha256:76d3450f998c5c2e10c998bc6557d20f8db33d3720737d59a61d7d56fb755b0c` |
| outage-2 | `j6-v1--r47643904280--a1--outage-2--artifact-15986956772.zip` | 157,402,780 | `9b19be988d2345d8cd44884b151c6d18040cad2d15d9cd07120afd384923f925` | 15986956772, `j6-outage-2-47643904280-1`, 157,402,906, `sha256:cddba3b3c9296cf64384845ca02712c7c5cf3e7da221b469715f6f19d3ee2fc8` |
| outage-3 | `j6-v1--r47643904280--a1--outage-3--artifact-15987373222.zip` | 153,706,756 | `9465c252618c242f98e6410f638d77b29a342bd08259f2a19d6dcb3edadf6abf` | 15987373222, `j6-outage-3-47643904280-1`, 153,706,882, `sha256:0fa0bf2c5052b96bba037c52d1cdc3576c59e33d779211f60a55a0fbde2ebea8` |
| controls | `j6-v1--r47643904280--a1--controls--artifact-15988506850.zip` | 203,193,037 | `e128030b27f16d245cd93d80b9b31fa942bb65a02891610c13bc1091f3a7ad95` | 15988506850, `j6-controls-47643904280-1`, 203,193,163, `sha256:ecca6ca53ffe938c2995275222200145ead87d3765464892dd022c26d55dc4a3` |

The qualification artifact also contains `qualification.json` (SHA-256 `d8ca00a272739d078d7e2520f7e314e62192bef0749ad07b4808c2925cb475ea`), which is committed here unchanged.

## Verification

Download the five assets, compare each SHA-256 above, then run `python scripts/j6_results.py <qualification> <outage-1> <outage-2> <outage-3> <controls> --output results.md` at the tooling head. The output must equal the first part of [results.md](results.md) byte for byte (its SHA-256 is in [manifest.json](manifest.json)). The committed per-cell records can be checked offline against each packet's `index.json` with `tests/test_j6_evidence_v1.py`.

The owner approved publication of this pre-release.
