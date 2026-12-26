"""Replay recorded ScrapeBinding reconciliation races without an API client."""

import argparse
from copy import deepcopy
from datetime import datetime
import json
from pathlib import Path
import re
import sys

BINDING = ('observability.example.com/v1alpha1', 'ScrapeBinding')
MONITOR = ('monitoring.coreos.com/v1', 'ServiceMonitor')
CONDITION = 'MonitorSynced'
REASONS = {
    'SpecInSync': 'Observed the owned monitor with the requested labels and port.',
    'OwnershipConflict': 'The monitor has no unique matching controlling owner.',
    'ChildTerminating': 'The observed monitor is terminating.',
    'UnsupportedShape': 'The observed monitor is outside the managed-field contract.',
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def obj(value, field):
    require(isinstance(value, dict), f'{field} must be an object')
    return value


def text(value, field):
    require(isinstance(value, str) and bool(value.strip()), f'{field} must be a nonempty string')
    return value


def timestamp(value):
    require(isinstance(value, str) and re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z', value),
            'expected a UTC timestamp at second precision')
    return datetime.fromisoformat(value[:-1] + '+00:00')


def metadata(resource, kind, expected=None):
    r = obj(resource, kind[1])
    require((r.get('apiVersion'), r.get('kind')) == kind, f'expected {kind[1]}')
    m = obj(r.get('metadata'), 'metadata')
    for key in ('name', 'namespace', 'uid', 'resourceVersion'):
        text(m.get(key), f'metadata.{key}')
    if expected is not None:
        require(all(m[k] == expected[k] for k in ('namespace', 'name')), 'wrong object name or namespace')
    if kind == BINDING:
        generation = m.get('generation')
        require(type(generation) is int and generation >= 1, 'expected positive binding generation')
    return m


def desired(binding):
    spec = obj(binding.get('spec'), 'binding spec')
    labels = obj(spec.get('serviceLabels'), 'serviceLabels')
    require(labels and all(isinstance(k, str) and k and isinstance(v, str) for k, v in labels.items()),
            'serviceLabels must be a nonempty string map')
    port = text(spec.get('servicePort'), 'servicePort')
    require(re.fullmatch(r'[a-z](?:[a-z0-9-]{0,13}[a-z0-9])?', port) and '--' not in port,
            'servicePort must be a supported named Service port')
    return labels, port


def owner(parent):
    return dict(apiVersion=BINDING[0], kind=BINDING[1], name=parent['name'], uid=parent['uid'], controller=True)


def create_body(parent, labels, port):
    return {'apiVersion': MONITOR[0], 'kind': MONITOR[1],
            'metadata': {'name': parent['name'], 'namespace': parent['namespace'], 'ownerReferences': [owner(parent)]},
            'spec': {'selector': {'matchLabels': deepcopy(labels)}, 'endpoints': [{'port': port}]}}


def update(op, path, value):
    return dict(op=op, path=path, value=deepcopy(value))


def guards(m, *keys):
    return [update('test', '/metadata/' + k, m[k]) for k in keys]


def repair(monitor, child, parent, labels, port):
    if monitor is None:
        return None, {'action': 'create', 'resource': 'monitor', 'body': create_body(parent, labels, port)}
    if child.get('deletionTimestamp') is not None:
        return 'ChildTerminating', None
    refs = child.get('ownerReferences', [])
    require(isinstance(refs, list) and all(isinstance(ref, dict) for ref in refs), 'invalid ownerReferences')
    controllers = [ref for ref in refs if ref.get('controller') is True]
    if len(controllers) != 1 or any(controllers[0].get(k) != v for k, v in owner(parent).items()):
        return 'OwnershipConflict', None
    spec = obj(monitor.get('spec'), 'monitor spec')
    ns = spec.get('namespaceSelector')
    if ns is not None and (not isinstance(ns, dict) or set(ns) - {'any', 'matchNames'}
                           or ns.get('any', False) is not False or ns.get('matchNames', []) != []):
        return 'UnsupportedShape', None
    selector = spec.get('selector', {})
    if (not isinstance(selector, dict) or set(selector) - {'matchLabels', 'matchExpressions'}
            or selector.get('matchExpressions', []) not in (None, [])):
        return 'UnsupportedShape', None
    endpoints = spec.get('endpoints')
    if not isinstance(endpoints, list) or len(endpoints) != 1 or not isinstance(endpoints[0], dict):
        return 'UnsupportedShape', None
    if endpoints[0].get('targetPort') is not None:
        return 'UnsupportedShape', None
    edits = []
    if 'selector' not in spec:
        edits.append(update('add', '/spec/selector', {'matchLabels': labels}))
    elif selector.get('matchLabels') != labels:
        edits.append(update('add', '/spec/selector/matchLabels', labels))
    if endpoints[0].get('port') != port:
        edits.append(update('add', '/spec/endpoints/0/port', port))
    if edits:
        return None, {'action': 'patch', 'resource': 'monitor',
                      'patch': guards(child, 'uid', 'resourceVersion') + edits}
    return 'SpecInSync', None


def status_plan(binding, parent, reason, at):
    status = obj(binding.get('status', {}), 'status')
    conditions = status.get('conditions', [])
    require(isinstance(conditions, list), 'conditions must be a list')
    seen, managed = set(), None
    for condition in conditions:
        kind = text(obj(condition, 'condition').get('type'), 'condition type')
        require(kind not in seen, 'duplicate condition type')
        seen.add(kind)
        if kind == CONDITION:
            managed = condition
    state = 'True' if reason == 'SpecInSync' else 'False'
    transition = at
    if managed is not None:
        generation = managed.get('observedGeneration')
        require(type(generation) is int and 0 <= generation <= parent['generation'], 'invalid prior observedGeneration')
        require(managed.get('status') in ('True', 'False', 'Unknown'), 'invalid prior condition status')
        prior_at = timestamp(managed.get('lastTransitionTime'))
        if state == managed['status']:
            transition = managed['lastTransitionTime']
        else:
            require(timestamp(at) >= prior_at, 'condition transition time would move backward')
    condition = dict(managed or {}, type=CONDITION, status=state, reason=reason, message=REASONS[reason],
                     observedGeneration=parent['generation'], lastTransitionTime=transition)
    if condition == managed:
        return condition, None
    op = 'add'
    if managed is not None:
        op = 'replace'  # JSON Patch add at an array index would insert a duplicate.
        path, value = f'/status/conditions/{conditions.index(managed)}', condition
    elif 'conditions' in status:
        path, value = '/status/conditions/-', condition
    elif 'status' in binding:
        path, value = '/status/conditions', [condition]
    else:
        path, value = '/status', {'conditions': [condition]}
    return condition, {'action': 'patch', 'resource': 'binding/status',
                       'patch': guards(parent, 'uid', 'resourceVersion', 'generation') + [update(op, path, value)]}


def edit_preview(resource, patch):
    # Only called for the fixed paths this module emits, after all guards pass.
    result = deepcopy(resource)
    for edit in patch:
        if edit['op'] == 'test':
            continue
        *parts, key = edit['path'][1:].split('/')
        target = result
        for part in parts:
            target = target[int(part)] if isinstance(target, list) else target[part]
        value = deepcopy(edit['value'])
        if key == '-':
            target.append(value)
        elif isinstance(target, list):
            # The listed condition is an existing slot, not an insertion.
            target[int(key)] = value
        else:
            target[key] = value
    return result


def token(m):
    return (m['uid'], m['resourceVersion']) if m is not None else None


def replay(trace, max_attempts=5):
    require(type(max_attempts) is int and 1 <= max_attempts <= 10, 'max attempts must be 1-10')
    frames = obj(trace, 'trace').get('attempts')
    require(isinstance(frames, list) and 1 <= len(frames) <= max_attempts, 'attempts must fit the budget')
    steps, seen = [], {}
    stale = {'binding': set(), 'monitor': set()}
    parent_uid, generation, last_time = None, 0, None
    require_monitor = False
    identity = None

    def record(role, m, snapshot):
        if m is None:
            return
        key = (role, *token(m))
        encoded = json.dumps(snapshot, sort_keys=True, allow_nan=False)
        require(seen.setdefault(key, encoded) == encoded, 'contradictory snapshots share a UID and resourceVersion')

    def terminal(outcome, frame, **extra):
        require(len(steps) == len(frames), 'extra observations after terminal outcome')
        require('beforeWrite' not in frame or steps[-1].get('result') == 'applied',
                'beforeWrite is only allowed for a planned write')
        return {'outcome': outcome, 'steps': steps, **extra}

    for frame in frames:
        obj(frame, 'attempt')
        require({'at', 'binding', 'monitor'} <= frame.keys(), 'attempt requires at, binding and monitor')
        at, binding, monitor = (frame[key] for key in ('at', 'binding', 'monitor'))
        moment = timestamp(at)
        require(last_time is None or moment >= last_time, 'observation times must not regress')
        last_time = moment
        parent = metadata(binding, BINDING, identity)
        if identity is None:
            identity = parent
        child = metadata(monitor, MONITOR, parent) if monitor is not None else None
        record('binding', parent, binding)
        record('monitor', child, monitor)
        step = {'at': at, 'generation': parent['generation']}
        steps.append(step)
        if parent_uid is not None and parent_uid != parent['uid']:
            return terminal('binding_replaced', frame)
        parent_uid = parent['uid']
        if (parent['generation'] < generation or token(parent) in stale['binding']
                or token(child) in stale['monitor']):
            return terminal('stale_snapshot', frame)
        generation = parent['generation']
        if parent.get('deletionTimestamp') is not None:
            return terminal('binding_terminating', frame)
        if require_monitor and child is None:
            return terminal('unconfirmed_child', frame)
        require_monitor = False
        labels, port = desired(binding)
        reason, plan = repair(monitor, child, parent, labels, port)
        if reason is not None:
            condition, plan = status_plan(binding, parent, reason, at)
            step['condition'] = condition
            success = reason == 'SpecInSync'
            if plan is None:
                step['result'] = 'noop'
                return terminal('settled' if success else 'blocked', frame, status=binding['status'])
        step['plan'] = plan
        require('beforeWrite' in frame, 'beforeWrite is required for a planned write')
        current = frame['beforeWrite']
        on_monitor = plan['resource'] == 'monitor'
        kind, role, observed = (MONITOR, 'monitor', child) if on_monitor else (BINDING, 'binding', parent)
        write_meta = metadata(current, kind, parent) if current is not None else None
        record(role, write_meta, current)
        if plan['action'] == 'create':
            # Name uniqueness is the simulated create precondition; no server UID is invented.
            require_monitor = True
            step['result'] = 'applied' if write_meta is None else 'conflict'
        elif token(write_meta) != token(observed):
            stale[role].add(token(observed))
            step['result'] = 'conflict'
        else:
            # Identical UID/version must identify identical snapshots, checked by record().
            preview = edit_preview(current, plan['patch'])
            step['result'] = 'applied'
            if not on_monitor:
                return terminal('status_applied' if success else 'blocked', frame, status=preview['status'])
            step['preview'] = preview
            stale['monitor'].add(token(child))  # A preview cannot be used as an API observation.
    return {'outcome': 'budget_exhausted' if len(steps) == max_attempts else 'needs_observation', 'steps': steps}


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, 'duplicate JSON key')
        result[key] = value
    return result


def invalid_constant(_value):
    raise ValueError('non-finite JSON constant')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('trace', type=Path)
    parser.add_argument('--max-attempts', type=int, default=5)
    args = parser.parse_args(argv)
    try:
        report = replay(json.loads(args.trace.read_text(encoding='utf-8'), object_pairs_hook=unique_pairs,
                                   parse_constant=invalid_constant), args.max_attempts)
    except (OSError, ValueError) as exc:
        print(f'Invalid trace: {exc}', file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2, allow_nan=False))
    return 0 if report['outcome'] in {'settled', 'status_applied', 'binding_terminating'} else 1


if __name__ == '__main__':
    sys.exit(main())
