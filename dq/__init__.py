"""A small declarative data-quality engine with row-level quarantine and a pipeline gate."""
from .engine import Gate, Result, run_checks  # noqa: F401
from .rules import RuleConfigError, rules_from_config  # noqa: F401
