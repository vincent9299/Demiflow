"""Passive request-control admission for the existing source connectors."""
from demiflow.execution.contracts.dataflow_errors import DataflowError


def validate_source_request_policy(reference):
    """Refuse unproved SDK request control before snapshot, identity or open.

    Arrow/file, Lance, SQL and custom Datasource readers currently have no
    platform adapter for actual attempts. A user capability flag or a named
    policy cannot manufacture that ability. None keeps their original paths.
    """
    if reference is not None:
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError
        try:
            identifier(reference)
        except RecoveryContractError:
            raise DataflowError('INVALID_CONTRACT', 'Source request_policy is not a valid named reference') from None
        raise DataflowError('UNSUPPORTED_CAPABILITY',
            'This source connector has no controlled_attempts adapter for request_policy')
