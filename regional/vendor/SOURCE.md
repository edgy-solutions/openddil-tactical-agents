# Vendored: openddil_labels

- Repo: openddil-contracts
- Path: lib/python/openddil_labels/
- Commit: ee5bd3b on branch `feat/holder-scoped-widening-on-site-door` (contracts PR #85, pushed, not yet merged).

Byte copies, taken with `git show ee5bd3b:<path>`. Do not edit here; change the
library and re-copy.

Only the modules the region rollup needs are copied: `rollup.py` and `policy.py`,
and what they and `__init__.py` import (`admission`, `door`, `downgrade`, `lk1`,
`lk2`, `model`), and `pdp.py` for `label_from_body`. `stamp.py`, `rollup_vectors.py` and `vectors/` are not
copied. `load_policy` (the lazy yaml import) is never called; the aggregator reads
policy JSON and calls `policy_from_data`.

sha256 of each file in `vendor/openddil_labels/`:

- __init__.py a36b01149adca5291cea30263f2f6d06c567ee287583dddac9dcd509b8ceaee4
- admission.py 7da2c36c4544a65602597b4ee6aa0f45d52490ae7d63c172cfd652f1a65ab861
- door.py 98696cdf78b9ab611919ca613289a0d215ebff79aedb7191bb877c105551cc39
- downgrade.py 928e15b7fc03e504d24d12d6114cb410e290f950504ab12ce0802aa1e0811dfa
- lk1.py 3326d7bb31d54ba9a38f0401a003a9b69ff619c6085074c69bd0661fa2a747d7
- lk2.py c5e649e37ea0f503e761857c508dcb1b2cfd4cfebb3321c2af6d92722f118109
- model.py 4baf20f5e35b9029d65693f49e340ed06eaabadb366bf44a91e9cbf22e6d07dd
- pdp.py 7da2b1ddda70da1542752c5c27b9d65540350e26fc1c42a01aabd2df4c314270
- policy.py faab0fbd2df4a509831703e4eda80e8444bda4a3daafc1198fbefac9bc50a418
- rollup.py 62f3f07e951b4fb94eb85606470d9beeae5852b524b1e09738bf4cf846504fa5
