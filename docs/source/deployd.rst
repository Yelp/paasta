On-demand Kubernetes reconciliation (deployd)
=============================================

``paasta-deployd`` watches the local SOA configuration tree and reconciles only
instances affected by a change. It is an event-driven supplement to, not a
replacement for, the periodic ``setup_kubernetes_job`` cron. The cron remains
the correctness fallback and still performs full reconciliation and cleanup.
Deployd does not run a startup/full-cluster bounce and has no autoscaler
watcher; Kubernetes HPA owns autoscaling.

Watching and reconciliation
---------------------------

The default watcher handles ``eks-<cluster>.yaml``. It also reacts to that file
under ``autotuned_defaults/``, to ``deployments.json``, and to JSON files under
a service's ``secrets/`` directory. New and moved-in directories are watched
recursively. A relevant event enumerates only that service's instances in the
current cluster and instance type and enqueues them. Events for one service
are coalesced into a fixed 0.2-second window, with independent windows for
different services. The window is not extended by repeated events; a change
arriving during its flush schedules another pass. This bounds duplicate SKJ
work without indefinitely postponing reconciliation or changing queue retry
and at-least-once delivery semantics. Workers call the same configuration
loading, namespace, HPA-override, and deployment reconciliation functions as
``setup_kubernetes_job``. Reconciliation is therefore idempotent; an unchanged
instance is simply found up to date.

EKS is the default. Use ``paasta-deployd --instance-type=kubernetes`` to watch
legacy ``kubernetes-<cluster>.yaml`` instead, or set ``deployd_instance_type``.
``--eks`` is an explicit alias for ``--instance-type=eks``. ``--cluster`` and
``--soa-dir`` override system config discovery.

Only currently configured instances can be enumerated. Removing an instance or
a whole service does not synthesize a deletion request; the existing cleanup
and SKJ crons handle that case. Changes made while no eligible watcher is
running likewise wait for the cron unless they are manually enqueued.

Leadership, queues, and retries
-------------------------------

ZooKeeper leader election ensures that one daemon runs the watcher and local
worker pool. Multiple candidate hosts are supported, but workers are local to
the elected leader; this is not a distributed worker system. Leader election
requires ZooKeeper even when the queue is in memory.

Two queue implementations are available:

* **In memory (default):** ``deployd_use_zk_queue: false``. Entries are lost on
  a process restart or leader failover, and a new leader starts with an empty
  queue. This is the conservative initial rollout mode. Keep the periodic cron
  enabled.
* **ZooKeeper:** ``deployd_use_zk_queue: true``. Persistent entry znodes survive
  leader/process restarts. A worker takes an ephemeral per-entry lock while it
  reconciles. Successful completion atomically removes the entry and lock; an
  exception releases the lock and leaves the entry. Losing the ZooKeeper
  session releases the lock without deleting the entry, so another leader can
  retry it. Set the same ``deployd_zk_queue_path`` on every candidate. The
  default ``/paasta-deployd-kubernetes-queue`` deliberately avoids consuming
  persistent entries left by the deleted Marathon deployd. Use cluster-specific
  queue and leader paths if clusters share a ZooKeeper namespace.

Delivery is at least once. A crash between reconciliation and consumption, or
between writing a retry and consuming its original entry, can produce duplicate
work. SKJ reconciliation is safe to repeat. ZooKeeper provides durability and
entry locking only; it does not distribute workers.

A failed reconciliation is retried with exponential backoff. After the
configured failure limit the entry is dropped and left for the periodic cron.
A successful entry is not periodically requeued by deployd.

Manual enqueue
--------------

With the ZooKeeper queue enabled, use::

  add_to_deploy_queue.py SERVICE.INSTANCE --eks

or select ``--instance-type=kubernetes``. The command validates the instance
against the selected cluster/type and writes directly to the configured ZK
queue. It intentionally refuses to run with the in-memory queue because a
separate process cannot access that queue.

Configuration
-------------

These keys live in the normal system PaaSTA config (for example, a JSON file in
``/etc/paasta``):

.. list-table::
   :header-rows: 1

   * - Key
     - Default
     - Purpose
   * - ``deployd_instance_type``
     - ``"eks"``
     - SOA instance type to watch
   * - ``deployd_soa_dir``
     - ``/nail/etc/services``
     - SOA tree to watch
   * - ``deployd_number_workers``
     - ``2``
     - Local worker threads on the leader
   * - ``deployd_use_zk_queue``
     - ``false``
     - Persist entries in ZooKeeper
   * - ``deployd_zk_queue_path``
     - ``/paasta-deployd-kubernetes-queue``
     - ZK entry/lock root
   * - ``deployd_leader_path``
     - ``/paasta-deployd-leader``
     - ZK election path
   * - ``deployd_default_bounce_deadline``
     - ``300``
     - Deadline metrics budget in seconds
   * - ``deployd_worker_failure_backoff_factor``
     - ``30``
     - Exponential backoff factor in seconds
   * - ``deployd_worker_max_backoff``
     - ``300``
     - Maximum retry delay in seconds
   * - ``deployd_max_service_instance_failures``
     - ``5``
     - Attempts before dropping an entry
   * - ``deployd_log_level``
     - ``"INFO"``
     - Daemon log level

``disabled_watchers: ["SoaFileWatcher"]`` disables file watching (useful only
for a manually fed ZK queue). ``deployd_metrics_provider`` continues to override
the global metrics provider for deployd.

Rollout and operations
----------------------

Keep the existing cron at its normal frequency. Start with the in-memory queue
and two workers, verify targeted updates, then enable the ZK queue if durability
across leader restarts is required. Monitor queue depth/deadline gauges, busy
and dead workers, ``reconcile_success``, ``reconcile_failure``, and
``reconcile_dropped``. Increasing workers increases concurrent Kubernetes API
and SOA config work, so scale cautiously after observing a real backlog.
