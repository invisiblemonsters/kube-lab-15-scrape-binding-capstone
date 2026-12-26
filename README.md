# Kubernetes Lab 15: ScrapeBinding replay capstone

When a controller repairs a ServiceMonitor and reports status in the same reconcile loop, a successful write preview is not proof that the child is synced. This lab combines the ownership checks of Lab 11, the generation-aware condition of Lab 12, the conflict replay of Lab 13, and the narrow drift repair of [Lab 14](https://github.com/invisiblemonsters/kube-lab-14-servicemonitor-drift-repair) in one offline workflow. Each attempt proposes at most one write; the next attempt replans from saved observations of both objects.

## Run it

Python 3.11+, standard library only. The program never loads a kubeconfig or contacts Kubernetes or Prometheus.

```sh
python replay.py examples/create-confirm.json --max-attempts 2
python replay.py examples/repair-race.json --max-attempts 3
python -m unittest discover -s tests -v
```

The first trace creates an absent child and waits for a separate read before planning status. In the second, an operator changes the scrape interval between read and write. That invalidates the first child patch. The retry sees the new interval and a new binding generation, repairs only the requested fields, and then publishes `MonitorSynced=True` in the simulation after observing the repaired child. No live resources are written.

## Trace contract

A JSON object contains an ordered `attempts` array within `--max-attempts` (1–10, default 5). Every attempt provides:

- `at`: nondecreasing observation times in `YYYY-MM-DDTHH:MM:SSZ`.
- `binding`: an `observability.example.com/v1alpha1` `ScrapeBinding`. Use explicit name, namespace, UID, positive integer generation and opaque string `resourceVersion`. The spec supplies `serviceLabels` (a nonempty string map) and `servicePort` (the **Service port name**, not a container port).
- `monitor`: the saved same-name, same-namespace `monitoring.coreos.com/v1` ServiceMonitor with UID and resource version, or `null` for confirmed absence. A failed read is not absence.
- `beforeWrite`: required only if a write is planned. Supply a **separate saved snapshot of the write target**, or `null` for confirmed absence at that point. The target is the child for create/repair, the binding for `/status`.

An absent child yields an owner-referenced create. A foreign or terminating child is never adopted or changed. For an owned monitor, repair replaces the entire `matchLabels` map and sets only `port` on the sole endpoint. It preserves unrelated fields (including endpoint path and interval). Multiple endpoints, extra selector constraints, a non-null `targetPort`, or non-default namespace selection block repair. An omitted/null namespace selector or an object containing only `any: false` and/or `matchNames: []` is supported.

Create tests for name absence; repair tests the child UID and version; status tests the binding UID, version and generation. Identical UID/version pairs must represent identical snapshots in a trace. After a definite simulated conflict, the old plan is discarded. Reused stale tokens and a replaced binding stop the replay; versions are never ordered. After a create attempt, an absent next observation stops as `unconfirmed_child` instead of retrying blindly. After a repair, a preview retains the old version and cannot be supplied as a new observation.

`MonitorSynced=True` comes from an observed, nonterminating, owned child matching the managed fields. An observed ownership, termination, or shape blocker yields `False`. The controller condition records the evaluated generation, changes `lastTransitionTime` only when the status value changes, and preserves unrelated status and conditions. A terminating parent is skipped. The simulator does not return status changes for an unconfirmed child write.

Exit `0`: `status_applied`, `settled` (already recorded), or `binding_terminating`. Exit `1`: `blocked`, `needs_observation`, `budget_exhausted`, `binding_replaced`, `stale_snapshot`, or `unconfirmed_child`. Exit `2`: invalid trace or arguments. Each report includes the simulated steps and outcomes. A child write marked `applied` by itself is not a terminal success.

## Boundaries

This is not a generic patch interpreter or full CRD validator. It models distinct read and write snapshots, not HTTP, admission, watches, server-assigned versions, unknown outcomes, or backoff. It cannot prove that snapshots are fresh or atomic across resources: the parent may change during a child write, and the child may change during a status write. `MonitorSynced` says nothing about whether Prometheus selects or successfully scrapes the endpoint.

MIT licensed.
