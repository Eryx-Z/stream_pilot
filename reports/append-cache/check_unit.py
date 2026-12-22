"""Exercise the deployed resolver with minimal representative groups, no model."""

import json
from types import SimpleNamespace

from vllm.v1.core.kv_cache_utils import (
    resolve_cache_hit_alignment_tokens,
    resolve_kv_cache_block_sizes,
)
from vllm.v1.core.single_type_kv_cache_manager import (
    CircularBufferManager,
    DFlashSlidingWindowManager,
    FullAttentionManager,
    MambaManager,
    SlidingWindowManager,
)


def group(cls, size=2176, **kwargs):
    manager = cls.config(**kwargs)
    return SimpleNamespace(
        block_size=size,
        dcp_sharded=False,
        manager_cls=cls,
        manager_config=manager,
        prefix_cacheable=cls.prefix_cacheable(manager),
        kv_cache_specs={},
    )


def resolve(window, unit):
    # Omit per-layer compression checks. A rejection here already suffices.
    groups = [group(MambaManager, enable_prefix_caching=True) for _ in range(4)]
    groups.extend([group(CircularBufferManager, 16), group(FullAttentionManager)])
    if window:
        groups.append(group(window, sliding_window=2048))
    layout = SimpleNamespace(kv_cache_groups=groups)
    config = SimpleNamespace(
        parallel_config=SimpleNamespace(decode_context_parallel_size=1),
        cache_config=SimpleNamespace(
            enable_prefix_caching=True, prefix_match_unit=unit
        ),
        kv_transfer_config=None,
    )
    result = {"window": window.__name__ if window else None, "requested": unit}
    try:
        scheduler, hashing = resolve_kv_cache_block_sizes(layout, config)
        alignment = resolve_cache_hit_alignment_tokens(
            layout, config, scheduler, hashing
        )
        result.update(scheduler=scheduler, hashing=hashing, alignment=alignment)
    except ValueError as e:
        result["rejected"] = str(e)
    return result


if __name__ == "__main__":
    rows = [
        resolve(cls, n)
        for cls in (DFlashSlidingWindowManager, SlidingWindowManager, None)
        for n in (None, 128)
    ]
    print(json.dumps(rows, sort_keys=True))
