"""Original Worker channel capture lifecycle event names."""

CHECKPOINT_EVENTS = frozenset({"checkpoint_captured", "checkpoint_saved", "checkpoint_gap_saved", "checkpoint_released", "checkpoint_completed"})
