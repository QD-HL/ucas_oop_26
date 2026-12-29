"""Exhaustive finite abstraction, independent of the Java tests. Python 3.9+.
One accepted message, two destinations. Local self-ACK omitted. A bit identifies
a destination, never a logical clock. A successful attempt has send, commit
(or duplicate), and matching reply phases. Acknowledgments may also be relayed.
"""
from collections import deque
from typing import NamedTuple
import json

PEERS = (1, 2)
ALL = sum(PEERS)


class State(NamedTuple):
    source: bool = True       # body + recovery information still available
    ack: int = 0              # durable, ghost history once source GC runs
    seen: int = 0             # committed at least once
    retired: int = 0          # payload collected, receipt retained
    tx: int = 0               # currently in flight
    reply: int = 0            # positive reply available for current attempt


def transitions(s, mutant='', stable=False):
    if s.source and (s.ack == ALL or mutant == 'early_gc'):
        yield 'collect source', s._replace(source=False)
    if not stable:
        yield 'crash and reopen', s._replace(tx=0, reply=0)
    for p in PEERS:
        name = ' B' if p == 1 else ' C'
        if s.seen & p:
            yield 'retire' + name, s._replace(retired=s.retired | p)
            if s.source and not s.ack & p:
                yield 'relayed ack' + name, s._replace(ack=s.ack | p)
        if s.tx & p:
            free = s._replace(tx=s.tx & ~p, reply=s.reply & ~p)
            if not stable:
                yield 'lost/timeout/negative reply' + name, free
                yield 'stale response' + name, s
            if s.reply & p:
                yield 'matching reply' + name, free._replace(ack=s.ack | p)
            else:
                yield 'commit or duplicate' + name, s._replace(seen=s.seen | p, reply=s.reply | p)
                if mutant == 'ignore_failure':
                    yield 'failed write reported as success' + name, s._replace(reply=s.reply | p)
        elif s.source and not s.ack & p:
            ack = s.ack | p if mutant == 'ack_on_send' else s.ack
            yield 'send' + name, s._replace(tx=s.tx | p, ack=ack)


def safety(s):
    if s.ack & ~s.seen:
        return 'ack without prior commit'
    if not s.source and s.ack != ALL:
        return 'pending without recovery data'
    if s.retired & ~s.seen or s.reply & ~s.tx:
        return 'invalid history or reply'
    return None


def rank(s):
    # For a stable suffix the only transport steps left are send, commit, reply.
    return sum(0 if s.ack & p else 1 if s.reply & p else 2 if s.tx & p else 3 for p in PEERS)


def check(mutant=''):
    todo = deque([(State(), [])])
    reached = {State()}
    edges = stable_edges = incomplete = 0
    while todo:
        s, path = todo.popleft()
        reason = safety(s)
        if reason:
            if not mutant:
                raise AssertionError((path, reason))
            return dict(reason=reason, trace=path)
        for action, after in transitions(s, mutant):
            edges += 1
            if after not in reached:
                reached.add(after)
                todo.append((after, path+[action]))
        if not mutant and s.ack != ALL:
            incomplete += 1
            progress = False
            for action, after in transitions(s, stable=True):
                stable_edges += 1
                if rank(after) > rank(s):
                    raise AssertionError((s, action, after))
                # A relayed ACK can win a race; the later direct reply to that
                # already confirmed peer is harmless and does not owe progress.
                target = 1 if action.endswith(' B') else 2
                if not s.ack & target and action.startswith(('relayed','send','matching','commit')):
                    if rank(after) >= rank(s):
                        raise AssertionError('no progress: ' + action)
                    progress = True
            if not progress:
                raise AssertionError(('stable deadlock',s))
    if mutant:
        raise AssertionError('undetected mutant: '+mutant)
    return dict(reachable=len(reached), transitions=edges, incomplete=incomplete,
                stable_edges_from_incomplete=stable_edges, max_rank=max(map(rank,reached)))


if __name__ == '__main__':
    print(json.dumps({'model':check(), 'counterexamples':{
        k:check(k) for k in ('ack_on_send','early_gc','ignore_failure')}}, indent=2))
