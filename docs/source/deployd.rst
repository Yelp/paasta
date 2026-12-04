On-demand Kubernetes reconciliation (deployd)
=============================================

``paasta-deployd`` reconciles Kubernetes instances when their SOA configuration
changes. It supplements the periodic ``setup_kubernetes_job`` cron, which still
performs full reconciliation and cleanup. Deployd does not run a full-cluster
reconciliation on startup and has no autoscaler watcher; Kubernetes HPA handles
autoscaling.

Watching and reconciliation
---------------------------

The watcher handles ``eks-<cluster>.yaml`` by default. It also watches that file
under ``autotuned_defaults/``, ``deployments.json``, and JSON files under a
service's ``secrets/`` directory. New and moved-in directories are watched
recursively. ``--cluster`` and ``--soa-dir`` override the defaults from system
config.

The SOA tree is synchronized with ``rsync --delay-updates``, so one logical
update can produce several file events. Deployd coalesces events for each
service into a fixed 0.2-second window. Services have independent windows, and
an event arriving while a service is being processed schedules another pass.
This limits duplicate work without indefinitely delaying reconciliation.

An event enumerates only the affected service's instances in the selected
cluster and instance type. Workers use the same configuration loading,
namespace, HPA-override, and deployment reconciliation functions as
``setup_kubernetes_job``. Reconciliation is idempotent; an unchanged instance is
left alone.

Only currently configured instances can be enumerated. Instance and service
removals, as well as changes missed while deployd is stopped, are left for the
periodic SKJ and cleanup crons.

Leadership, queues, and retries
-------------------------------

ZooKeeper leader election selects one daemon to run the watcher and its local
worker pool. Workers are not distributed across candidate hosts. Leader
election uses ZooKeeper even when the queue is in memory.

Two queue options are available:

* **ZooKeeper (default):** ``deployd_use_zk_queue: true``. Persistent entries
  survive restart or failover. Ephemeral per-entry locks prevent concurrent
  consumers from taking the same entry. Success removes the entry and its lock;
  an exception or lost session leaves the entry available for another worker.
  Set the same ``deployd_zk_queue_path`` on every candidate and use
  cluster-specific queue and leader paths if clusters share a ZooKeeper
  namespace. Use this option for canaries and rollouts so persistence, locking,
  and manual enqueue are exercised from the start.
* **In memory:** ``deployd_use_zk_queue: false``. Entries are lost on restart or
  leader failover, and the new leader starts empty. This option avoids durable
  queue state for lightweight tests.

Delivery is at least once. A crash can cause duplicate work, so SKJ
reconciliation must remain idempotent. ZooKeeper provides durability and entry
locking, not distributed workers.

Failed reconciliations use exponential backoff. After the configured failure
limit, deployd drops the entry and leaves it for the periodic cron. Successful
entries are not periodically requeued.

Manual enqueue
--------------

With the ZooKeeper queue enabled, use::

  add_to_deploy_queue.py SERVICE.INSTANCE --eks

The command validates the instance against the selected cluster and writes to
the configured ZK queue. It refuses to run with an in-memory queue because a
separate process cannot access it.

Configuration
-------------

These keys live in system PaaSTA config, such as a JSON file in ``/etc/paasta``:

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
     - ``true``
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
for a manually fed ZK queue). ``deployd_metrics_provider`` overrides the global
metrics provider for deployd.
