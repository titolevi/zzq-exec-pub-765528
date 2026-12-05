# MULTIKEY-AMP (intent 763888)

runner lives in orphan branch `multikey/763888`.
One account, two access keys (different IAM principals), one bucket (us-east-1 x
anthropic.claude-opus-5-5): S1 A-depth8 / S2 A4+B4 / S3 A8+B8, 300 s per stage, plus a
depth-2 fallback ladder if S1 is already on the knee. Credentials injected via sealed
env MULTIKEY_KEYS.
