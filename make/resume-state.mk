.PHONY: resume-state-checkpoint

resume-state-checkpoint:
	python3 scripts/resume_state_checkpoint.py

include make/optimization.mk
include make/optimization-inspect.mk
include make/maintenance.mk
include make/modularization-maintenance.mk
