## The gap (proven in production use)

Every adapter experiment currently requires a local dequant-merge-requant cycle (dequantize base to bf16, add B@A*alpha/r, requant to 4-bit) before the model can be served. On a 30B model that is ~5 minutes and ~18 GB of scratch per iteration, and it blocks rapid A/B of fine-tuning results.

## Proposal A: runtime adapter passthrough

Accept --adapter <path> pointing to a safetensors LoRA (lora_A/lora_B per module). At load time, dequantize the target modules once, fold in the delta, requant, and proceed exactly as today. Rank-16 delta compute is trivial; the cost is one extra pass at load.

## Proposal B: oxil merge CLI

A one-command merge (base + adapter -> merged 4-bit output dir) implementing the standard dequant->delta->requant path, so the merge step is canonical instead of every integrator hand-rolling it.

## Context

- MLX 0.33.0, affine group 64 / 4-bit.
- Mixed quant layouts exist in the wild (symmetric layers with no biases tensor); the merge path must handle both.
