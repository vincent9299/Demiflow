"""Search keeps its original predicate image over the shared state adapter."""
from .predicate_state import PredicateState, predicate_policy


def semantic_state(actor):
    _, mode, _ = predicate_policy(actor.when)
    return mode if mode in ('none', 'nonrecoverable') else 'adapter'


class SearchPredicateState(PredicateState):
    def __init__(self, predicate, binding, *, maximum):
        super().__init__(predicate, binding, maximum=maximum,
                         schema='demiflow.search_predicate_state.v1')
