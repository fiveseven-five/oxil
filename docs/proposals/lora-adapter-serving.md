## The gap (proven in production use)

Every adapter experiment currently requires a local dequant-merge-requant cycle (dequantize base to bf16, add B@A*alpha/r, requant to 4-bit) before the model can be served. On a 30B model that is ~5 minutes and ~18 GB of scratch per iteration, and it blocks rapid A/B of fine-tuning results.

## Proposal A: runtime adapter passthrough

Accept --adapter <path> pointing to a safetensors LoRA (lora_A/lora_B per module). At load time, dequantize the target modules once, fold in the delta, requant, and proceed exactly as today. Rank-16 delta compute is trivial; the cost is one extra pass at load.

## Proposal B: oxil merge CLI

A one-command merge (base + adapter -> merged 4-bit output dir) implementing the standard dequant->delta->requant path, so the merge step is canonical instead of every integrator hand-rolling it.

## Context

- MLX 0.33.0, affine group 64 / 4-bit.
- Mixed quant layouts exist in the wild (symmetric layers with no biases tensor); the merge path must handle both.


## Reference implementation (oxil_zap, proven 2026-12-28)

A working implementation of Proposal B exists and is verified:
`oxil_zap.py` (~1060 lines, no torch, numpy f32->bf16 serialization).

Proven on the Muse-Glimmer-1.5-30B pair:

- Zero-delta pass-through (scale 0): 2272 tensors, 19,514,005,504 bytes
  compared, 0 failures, byte-identical output in 14.6 s.
- Full merge (scale 1.0): 417 modules mapped, 416 layer merges + 1 raw-grid
  lm_head add, 102.8 s. lm_head/embed/norms/vision byte-identical to base.
- Equivalence vs a prior reference merge: 99.932 percent of quant codes agree,
  dequant rel RMS 7.5e-4 (inside bf16 rounding ~0.78e-3), all 616 unquantized
  tensors byte-exact.

Findings that inform the canonical merge path:

- Mixed layouts in the wild confirmed: symmetric layers with no biases tensor
  (synthesized zeros written back + index updated) and asymmetric layers with
  per-channel biases.
- Shard-splitting is real: one module (layers.36.mlp.gate_proj) was split
  across shards in the wild; the merge must use a global weight map, not
  per-shard assumptions. A prior reference merge got this wrong and produced
  an internally inconsistent tensor (rel RMS 0.97); oxil_zap handles it via
  the global map and writes coherent biases into the indexed shard.
- Key-map inference required: strip `base_model.model.` prefix, direct match,
  `model.language_model.X <-> language_model.model.X` swap, unique-suffix
  fallback for bare `lm_head`.

Manifest (`oxil-zap-manifest.json`) records base/adapter/scale/counts for
provenance. Verification harness: zero-delta byte-identity, equivalence
dequant-RMS against any reference merge, and an optional `--verify` smoke
(spawn oxil-server, 20-token chat, tok/s, kill own child).
