"""Select the same ROCm architecture during setup and inference."""

import sys
from pathlib import Path

MARKER = Path(sys.prefix) / ".simple-memory-gfx"


def ranked_devices(cuda, targets):
    candidates = []
    for index in range(cuda.device_count()):
        props = cuda.get_device_properties(index)
        arch = getattr(props, "gcnArchName", "").partition(":")[0]
        if arch and (not targets or arch in targets):
            candidates.append(
                (not getattr(props, "is_integrated", False), props.total_memory, -index, arch)
            )
    for _, _, negative_index, arch in sorted(candidates, reverse=True):
        yield -negative_index, arch


def select_device(cuda, targets):
    return next(ranked_devices(cuda, targets), None)


def probe(targets):
    import torch

    if not torch.version.hip or not torch.cuda.is_available():
        raise RuntimeError("ROCm device unavailable")
    for index, arch in ranked_devices(torch.cuda, targets):
        try:
            check_gpu(torch, index)
        except RuntimeError as error:
            print(f"ROCm check failed on {arch}: {error}", file=sys.stderr)
            continue
        print("Verified ROCm on", torch.cuda.get_device_name())
        MARKER.write_text(f"{index}:{arch}", encoding="ascii")
        return
    raise RuntimeError("No working ROCm device")


def check_gpu(torch, index):
    torch.cuda.set_device(index)
    dtypes = [torch.float16]
    if torch.cuda.is_bf16_supported():
        dtypes.append(torch.bfloat16)
    for dtype in dtypes:
        x = torch.ones((32, 32), device="cuda", dtype=dtype)
        if not (x @ x).eq(32).all().item():
            raise RuntimeError("ROCm computation failed")
        # Exercise attention as well as matrix multiplication.
        q = x.view(1, 1, 32, 32)
        if not torch.nn.functional.scaled_dot_product_attention(q, q, q).isfinite().all().item():
            raise RuntimeError("ROCm attention failed")


if __name__ == "__main__":
    probe(sys.argv[1].split(",") if sys.argv[1] else [])
