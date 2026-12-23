"""Non-chat FinAiMine platform API modules ported from FinAiMine-AI.

Self-contained inside FinAiMine-Data: reads the local Delta warehouse and config store,
authenticates via jobrunner's local session middleware, and persists per-user UI state
in SQLite under the job runner state directory.
"""
