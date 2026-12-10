"""Pure ownership closure shared by placement and local checkpoint proofs.

The same mutable instance and the graph paths between its uses form one local
atomic state boundary. Overlapping/cyclic contractions merge; unrelated nodes
remain independent. No callback, resource or execution is constructed here.
"""
from .dataflow import shared_binding
from .dataflow_errors import DataflowError


def validate_shared_heads(heads, *, groups):
    """Reject a mixed/partial original shared version before invoking hooks."""
    for group in groups:
        if not any(occ in heads for occ in group):
            continue  # Every member is still at its sealed initial state.
        first = heads.get(group[0])
        if first is None or any(occ not in heads for occ in group):
            raise DataflowError('FENCED', 'Shared restore omitted an original member head')
        candidate = first['candidate']
        if any(heads[occ]['candidate'][field] != candidate[field]
               for occ in group for field in ('version', 'expected_version', 'origin')):
            raise DataflowError('FENCED', 'Shared restore mixed different original atomic boundaries')


def shared_actor_groups(graph):
    groups = {b['owner']: set(b['members']) for n in graph.nodes
              if (b := shared_binding(n.kernel.configuration, n.occurrence_id))}
    if not groups:
        return ()
    children = {n.occurrence_id: set() for n in graph.nodes}
    parents = {n.occurrence_id: set() for n in graph.nodes}
    for edge in graph.edges:
        children[edge.producer].add(edge.consumer)
        parents[edge.consumer].add(edge.producer)
    def reach(seed, adjacency):
        result, pending = set(seed), list(seed)
        while pending:
            for nxt in adjacency[pending.pop()] - result:
                result.add(nxt); pending.append(nxt)
        return result
    def closure(selected):
        return reach(selected, children) & reach(selected, parents)
    closures = [closure(members) for members in groups.values()]
    changed = True
    while changed:
        changed = False
        for i in range(len(closures)):
            for j in range(i + 1, len(closures)):
                if closures[i] & closures[j]:
                    closures[i] = closure(closures[i] | closures.pop(j))
                    changed = True
                    break
            if changed:
                break
    # Two disjoint convex contractions can together create a cycle (crossed
    # branches). Compute SCCs of the quotient, then close/merge those owners too.
    while True:
        owner = {o: i for i, selected in enumerate(closures) for o in selected}
        for occ in children:
            if occ not in owner:
                owner[occ] = len(closures)
                closures.append({occ})
        adjacency = {i: set() for i in range(len(closures))}
        reverse = {i: set() for i in adjacency}
        for left, rights in children.items():
            for right in rights:
                a, b = owner[left], owner[right]
                if a != b:
                    adjacency[a].add(b); reverse[b].add(a)
        visited, order = set(), []
        for node in adjacency:
            stack = [(node, False)]
            while stack:
                current, finishing = stack.pop()
                if finishing:
                    order.append(current)
                elif current not in visited:
                    visited.add(current)
                    stack.append((current, True))
                    stack.extend((v, False) for v in adjacency[current] if v not in visited)
        visited, components = set(), []
        for node in reversed(order):
            if node in visited:
                continue
            component, pending = set(), [node]
            while pending:
                current = pending.pop()
                if current in visited:
                    continue
                visited.add(current); component.add(current)
                pending.extend(reverse[current] - visited)
            components.append(component)
        if all(len(c) == 1 for c in components):
            break
        closures = [set().union(*(closures[i] for i in c)) for c in components]
    closures = [selected for selected in closures if len(selected) > 1]
    # Stable topological order makes an atomic group's internal output visible
    # before its consumer is checked in the same journal transaction.
    degree = {occ: len(parents[occ]) for occ in children}
    from collections import deque
    ready = deque(occ for occ in children if not degree[occ])
    order = []
    while ready:
        occ = ready.popleft()
        order.append(occ)
        for nxt in sorted(children[occ]):
            degree[nxt] -= 1
            if not degree[nxt]:
                ready.append(nxt)
    if len(order) != len(children):
        raise DataflowError('INVALID_CONTRACT', 'Shared actor graph contains a cycle')
    return tuple(tuple(occ for occ in order if occ in selected) for selected in closures)
