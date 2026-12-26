from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
import unittest

from replay import BINDING, CONDITION, MONITOR, REASONS, replay

ROOT = Path(__file__).resolve().parents[1]
T0, T1, T2 = ('2026-01-01T12:00:00Z', '2026-01-01T12:00:02Z', '2026-01-01T12:00:04Z')
OTHER = {'type': 'ExternalReady', 'status': 'Unknown', 'reason': 'Example'}


def binding(rv='p-a', generation=1, uid='binding-demo', port='metrics'):
    return dict(apiVersion=BINDING[0], kind=BINDING[1],
                metadata=dict(name='demo', namespace='demo', uid=uid, resourceVersion=rv, generation=generation),
                spec=dict(serviceLabels={'app': 'demo'}, servicePort=port))


def monitor(rv='c-a', uid='monitor-demo', owner_uid='binding-demo', port='metrics'):
    return dict(apiVersion=MONITOR[0], kind=MONITOR[1],
                metadata=dict(name='demo', namespace='demo', uid=uid, resourceVersion=rv,
                              annotations={'example.com/note': 'keep'},
                              ownerReferences=[dict(apiVersion=BINDING[0], kind=BINDING[1], name='demo',
                                                    uid=owner_uid, controller=True)]),
                spec=dict(selector={'matchLabels': {'app': 'demo'}},
                          endpoints=[dict(port=port, path='/stats', interval='15s')], sampleLimit=50))


def condition(reason='SpecInSync', gen=1, at=T0):
    return dict(type=CONDITION, status='True' if reason == 'SpecInSync' else 'False',
                reason=reason, message=REASONS[reason], observedGeneration=gen, lastTransitionTime=at)


def frame(parent, child, at=T0, **fields):
    return dict(at=at, binding=parent, monitor=child, **fields)


def simulate(*frames, budget=5):
    return replay({'attempts': list(frames)}, budget)


def saved(name):
    return json.loads((ROOT / 'examples' / name).read_text(encoding='utf-8'))


class ReplayTests(unittest.TestCase):
    def test_fixture_create_waits_for_saved_observation(self):
        report = replay(saved('create-confirm.json'), 2)
        create, status = report['steps']
        body = create['plan']['body']
        self.assertEqual(create['plan']['action'], 'create')
        self.assertNotIn('uid', body['metadata'])
        self.assertEqual(body['metadata']['ownerReferences'][0]['uid'], 'binding-demo')
        self.assertNotIn('condition', create)
        self.assertEqual(status['plan']['resource'], 'binding/status')
        self.assertEqual(report['outcome'], 'status_applied')
        self.assertEqual(status['condition'], condition(at=T1))

    def test_fixture_drift_repair_replans_with_new_parent_and_preserves_operator_edit(self):
        trace = saved('repair-race.json')
        before = deepcopy(trace)
        report = replay(trace, 3)
        self.assertEqual(trace, before)
        discarded, repaired, status = report['steps']
        self.assertEqual([x['result'] for x in report['steps']], ['conflict', 'applied', 'applied'])
        self.assertNotIn('preview', discarded)
        self.assertNotIn('condition', repaired)
        self.assertEqual(discarded['plan']['patch'][-1]['value'], 'metrics')
        endpoint = repaired['preview']['spec']['endpoints'][0]
        self.assertEqual(endpoint, {'path': '/stats', 'interval': '45s', 'port': 'telemetry'})
        self.assertEqual(status['condition'], condition(gen=2, at=T2))

    def test_create_race_does_not_adopt_foreign_monitor(self):
        parent, foreign = binding(), monitor(owner_uid='previous-binding')
        report = simulate(frame(parent, None, beforeWrite=foreign), frame(parent, foreign, T1, beforeWrite=parent))
        self.assertEqual(report['steps'][0]['result'], 'conflict')
        self.assertEqual(report['outcome'], 'blocked')
        self.assertEqual(report['status']['conditions'], [condition('OwnershipConflict', at=T1)])
        self.assertEqual(report['steps'][1]['plan']['resource'], 'binding/status')

    def test_confirmed_absence_after_create_does_not_trigger_another_write(self):
        parent = binding()
        for at_write in (None, monitor()):
            with self.subTest(at_write=at_write):
                report = simulate(frame(parent, None, beforeWrite=at_write), frame(parent, None, T1))
                self.assertEqual(report['outcome'], 'unconfirmed_child')
                self.assertNotIn('plan', report['steps'][-1])

    def test_repair_preview_is_not_a_read_or_terminal_success(self):
        parent, drift = binding(), monitor(port='old')
        first = frame(parent, drift, beforeWrite=drift)
        one = simulate(first)
        self.assertEqual(one['outcome'], 'needs_observation')
        self.assertNotIn('status', one)
        self.assertEqual(simulate(first, frame(parent, drift, T1))['outcome'], 'stale_snapshot')
        with self.assertRaisesRegex(ValueError, 'contradictory snapshots'):
            simulate(first, frame(parent, one['steps'][0]['preview'], T1))

    def test_freshly_observed_post_repair_drift_is_not_marked_synced(self):
        parent, drift = binding(), monitor(port='old')
        another = monitor(rv='c-b', port='manual')
        report = simulate(frame(parent, drift, beforeWrite=drift), frame(parent, another, T1, beforeWrite=another))
        self.assertEqual(report['outcome'], 'needs_observation')
        self.assertTrue(all(s['plan']['resource'] == 'monitor' for s in report['steps']))

    def test_repair_does_not_touch_recreated_child_with_same_version(self):
        parent, old = binding(), monitor(port='old')
        new = monitor(uid='new-child', owner_uid='old-binding')
        report = simulate(frame(parent, old, beforeWrite=new), frame(parent, new, T1, beforeWrite=parent))
        self.assertEqual(report['steps'][0]['result'], 'conflict')
        self.assertNotIn('preview', report['steps'][0])
        self.assertEqual(report['status']['conditions'][0]['reason'], 'OwnershipConflict')

    def test_child_deleted_at_patch_replans_create_from_following_absence(self):
        parent, old = binding(), monitor(port='old')
        report = simulate(frame(parent, old, beforeWrite=None), frame(parent, None, T1, beforeWrite=None))
        self.assertEqual([s['plan']['action'] for s in report['steps']], ['patch', 'create'])
        self.assertEqual([s['result'] for s in report['steps']], ['conflict', 'applied'])

    def test_child_patch_owns_label_map_and_port_only(self):
        parent, old = binding(), monitor(port='old')
        old['spec']['selector']['matchLabels']['extra'] = 'remove'
        old['spec']['selector']['matchExpressions'] = []
        old['spec']['namespaceSelector'] = {'any': False, 'matchNames': []}
        step = simulate(frame(parent, old, beforeWrite=old))['steps'][0]
        preview = step['preview']
        self.assertEqual(preview['spec']['selector'], {'matchLabels': {'app': 'demo'}, 'matchExpressions': []})
        self.assertEqual(preview['spec']['endpoints'][0], dict(port='metrics', path='/stats', interval='15s'))
        self.assertEqual(preview['spec']['sampleLimit'], 50)
        self.assertEqual(preview['metadata'], old['metadata'])
        self.assertEqual([x['path'] for x in step['plan']['patch'][:2]], ['/metadata/uid', '/metadata/resourceVersion'])

    def test_repair_can_add_missing_selector_and_port(self):
        parent, old = binding(), monitor()
        del old['spec']['selector']
        del old['spec']['endpoints'][0]['port']
        preview = simulate(frame(parent, old, beforeWrite=old))['steps'][0]['preview']
        self.assertEqual(preview['spec']['selector'], {'matchLabels': {'app': 'demo'}})
        self.assertEqual(preview['spec']['endpoints'][0]['port'], 'metrics')

    def test_unsupported_child_shapes_do_not_get_repaired(self):
        cases = [{'endpoints': []}, {'endpoints': [{}, {}]}, {'endpoints': [{'port': 'metrics', 'targetPort': 8000}]},
                 {'selector': {'matchExpressions': [{'operator': 'Exists'}]}}, {'namespaceSelector': {'any': True}},
                 {'namespaceSelector': {'matchNames': ['demo']}}, {'selector': {'unknownConstraint': {}}}]
        for spec in cases:
            with self.subTest(spec=spec):
                parent, child = binding(), monitor()
                child['spec'].update(spec)
                report = simulate(frame(parent, child, beforeWrite=parent))
                self.assertEqual(report['outcome'], 'blocked')
                self.assertEqual(report['steps'][0]['plan']['resource'], 'binding/status')
                self.assertEqual(report['status']['conditions'], [condition('UnsupportedShape')])

    def test_terminating_parent_skips_and_terminating_child_records_false(self):
        parent, child = binding(), monitor()
        child['metadata']['deletionTimestamp'] = T0
        report = simulate(frame(parent, child, beforeWrite=parent))
        self.assertEqual(report['status']['conditions'], [condition('ChildTerminating')])
        parent['metadata']['deletionTimestamp'] = T0
        self.assertEqual(simulate(frame(parent, child))['outcome'], 'binding_terminating')

    def test_two_controlling_owners_block(self):
        parent, child = binding(), monitor()
        child['metadata']['ownerReferences'] *= 2
        self.assertEqual(simulate(frame(parent, child, beforeWrite=parent))['status']['conditions'],
                         [condition('OwnershipConflict')])

    def test_status_conflict_replans_with_new_child_evidence_and_other_writers_status(self):
        parent, child = binding(), monitor()
        current = binding(rv='p-b', generation=2)
        current['status'] = {'conditions': [OTHER], 'summary': 'keep'}
        new_child = monitor(rv='c-b', owner_uid='old-binding')
        report = simulate(frame(parent, child, beforeWrite=current), frame(current, new_child, T1, beforeWrite=current))
        self.assertEqual(report['steps'][0]['condition']['status'], 'True')
        self.assertEqual(report['steps'][0]['result'], 'conflict')
        self.assertEqual(report['outcome'], 'blocked')
        self.assertEqual(report['status'], {'conditions': [OTHER, condition('OwnershipConflict', gen=2, at=T1)],
                                            'summary': 'keep'})

    def test_child_and_status_conflicts_share_one_budget_and_never_use_a_preview_as_evidence(self):
        fixture = saved('repair-race.json')['attempts']
        observed = fixture[-1]['binding']
        writer = deepcopy(observed)
        writer['metadata']['resourceVersion'] = 'parent-c'
        writer['status'] = {'conditions': [OTHER]}
        fixture[-1]['beforeWrite'] = writer
        fixture.append(frame(writer, fixture[-1]['monitor'], T2, beforeWrite=writer))
        report = simulate(*fixture, budget=4)
        self.assertEqual(report['outcome'], 'status_applied')
        self.assertEqual([(s['plan']['resource'], s['result']) for s in report['steps']],
                         [('monitor', 'conflict'), ('monitor', 'applied'),
                          ('binding/status', 'conflict'), ('binding/status', 'applied')])
        self.assertEqual(report['status']['conditions'], [OTHER, condition(gen=2, at=T2)])

    def test_concurrent_status_writer_can_make_retry_noop(self):
        parent, child = binding(), monitor()
        current = binding(rv='p-other')
        current['status'] = {'conditions': [condition()]}
        report = simulate(frame(parent, child, beforeWrite=current), frame(current, child, T1))
        self.assertEqual(report['outcome'], 'settled')
        self.assertEqual(report['steps'][-1]['condition']['lastTransitionTime'], T0)
        self.assertNotIn('plan', report['steps'][-1])

    def test_recreated_binding_and_stale_status_token_stop(self):
        parent, child = binding(), monitor()
        replaced = binding(uid='other-binding')
        pending = frame(parent, child, beforeWrite=replaced)
        self.assertEqual(simulate(pending, frame(replaced, child, T1))['outcome'], 'binding_replaced')
        self.assertEqual(simulate(pending, frame(parent, child, T1))['outcome'], 'stale_snapshot')

    def test_status_replaces_slot_keeps_transition_then_settles_on_replay(self):
        parent, child = binding(generation=2), monitor()
        parent['status'] = {'conditions': [OTHER, condition()], 'summary': 'kept'}
        report = simulate(frame(parent, child, T1, beforeWrite=parent))
        patch = report['steps'][0]['plan']['patch']
        self.assertEqual([p['path'] for p in patch[:-1]], ['/metadata/uid', '/metadata/resourceVersion', '/metadata/generation'])
        self.assertEqual(patch[-1], dict(op='replace', path='/status/conditions/1', value=condition(gen=2)))
        self.assertEqual(report['status'], {'conditions': [OTHER, condition(gen=2)], 'summary': 'kept'})
        next_read = binding(rv='p-b', generation=2)
        next_read['status'] = report['status']
        self.assertEqual(simulate(frame(next_read, child, T2))['outcome'], 'settled')

    def test_status_flip_stamps_observation_time_and_refuses_backward_transition(self):
        parent, child = binding(), monitor()
        parent['status'] = {'conditions': [condition('UnsupportedShape', at=T1)]}
        report = simulate(frame(parent, child, T2, beforeWrite=parent))
        self.assertEqual(report['status']['conditions'], [condition(at=T2)])
        with self.assertRaisesRegex(ValueError, 'backward'):
            simulate(frame(parent, child, T0, beforeWrite=parent))

    def test_budget_distinguishes_exhausted_from_missing_more_observations(self):
        parent, before = binding(), monitor()
        first = frame(parent, before, beforeWrite=binding(rv='p-b'))
        self.assertEqual(simulate(first, budget=1)['outcome'], 'budget_exhausted')
        self.assertEqual(simulate(first, budget=2)['outcome'], 'needs_observation')
        with self.assertRaisesRegex(ValueError, 'fit the budget'):
            simulate(first, first, budget=1)

    def test_wrong_object_missing_write_and_trailing_attempts_are_invalid(self):
        parent, child = binding(), monitor()
        with self.assertRaisesRegex(ValueError, 'beforeWrite is required'):
            simulate(frame(parent, child))
        write = frame(parent, child, beforeWrite=parent)
        with self.assertRaisesRegex(ValueError, 'extra observations'):
            simulate(write, frame(parent, child, T1))
        child['metadata']['namespace'] = 'wrong'
        with self.assertRaisesRegex(ValueError, 'name or namespace'):
            simulate(frame(parent, child, beforeWrite=parent))

    def test_cli_runs_documented_examples_and_reports_budget_and_input_error(self):
        for name, budget, code, expected in [('create-confirm.json', '2', 0, 'status_applied'),
                                              ('repair-race.json', '3', 0, 'status_applied'),
                                              ('repair-race.json', '2', 2, None)]:
            with self.subTest(name=name, budget=budget):
                result = subprocess.run([sys.executable, 'replay.py', f'examples/{name}', '--max-attempts', budget],
                                        cwd=ROOT, capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, code, result.stderr)
                if expected:
                    self.assertEqual(json.loads(result.stdout)['outcome'], expected)
                else:
                    self.assertIn('Invalid trace', result.stderr)


if __name__ == '__main__':
    unittest.main()
