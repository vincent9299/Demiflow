"""Opt-in project development conversations, separate from Dataset execution."""
from .service import Service, connect
from .warm_pool import WarmEntry, WarmPool

FORMAT = 'demiflow_development_chat_v1'

__all__ = ['FORMAT', 'Service', 'WarmEntry', 'WarmPool', 'connect']
