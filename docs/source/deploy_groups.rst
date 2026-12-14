=============
Deploy Groups
=============

What are deploy groups?
========================

A deploy group is a group of PaaSTA instances that will be deployed together.
They provide a way to control how new versions of your service are deployed to production and other environments.
The ``kubernetes-[clustername].yaml``, ``tron-[clustername].yaml``, and ``adhoc-[clustername].yaml`` files should have a ``deploy_group`` field on each instance.
The ``paasta mark-for-deployment`` command (usually run by Jenkins) operates on deploy groups -- it tells PaaSTA that you want a deploy group to run a specific version of your service.
In ``deploy.yaml``, you specify the order in which the deploy groups pick up new changes.

As an example, consider a service with the following deploy.yaml:

.. sourcecode:: yaml

   ---
   pipeline:
   - step: itest
   - step: security-check
   - step: push-to-registry
   - step: dev-stage.everything
     trigger_next_step_manually: true
   - step: prod.canary
     trigger_next_step_manually: true
   - step: prod.non_canary

This pipeline will:

1. Run ``itest``, ``security-check``, and ``push-to-registry`` steps, which are build and testing steps.
   During ``itest`` phase, a new container image is built (per the `Paasta Contract <about/contract.html>`_).
   This image is pushed to Paasta's Docker registry in the ``push-to-registry`` step.
2. Deploy the new container image to all instances with ``deploy_group: dev-stage.everything``, and wait for someone to click a button in Jenkins before continuing.
3. Deploy the new container image to all instances with ``deploy_group: prod.canary``, and wait for someone to click a button in Jenkins before continuing.
4. Deploy the new container image to all instances with ``prod.non_canary``.


Deploy groups in kubernetes/tron yamls and deploy.yaml should match
-------------------------------------------------------------------

In almost all cases, you want the list of deploy groups in ``deploy.yaml`` (the ``step`` entries under ``pipeline``, except for the special build/test steps) to match the set of ``deploy_group``s defined in your kubernetes.yaml / tron.yaml / adhoc.yaml.
If an instance has a ``deploy_group`` that is not defined in deploy.yaml, or your Jenkins pipeline has not run since you added the deploy.yaml entry, PaaSTA won't know what version of your container image this instance should run.
If a deploy group is specified as a ``step`` in deploy.yaml but is not referenced in any kubernetes/adhoc/tron.yaml, this deployment step will have no effect.

The ``paasta validate`` command can help you check that the ``deploy_group`` parameter on each of your instances is defined in deploy.yaml.

Deploy group names are (mostly) just arbitrary strings
------------------------------------------------------

Deploy group names can be any string you like -- they do not need to match any pattern.
However, some common conventions have arisen with deploy groups at Yelp:

 - Most deploy group names are alphanumeric with underscores, dots, and hyphens.
   This makes them easy to pass to the ``paasta`` command line tool without worrying about quoting whitespace and special characters.
 - A common pattern (seen in the example ``deploy.yaml`` above) is to use ``<environment>.canary`` and ``<environment>.non_canary`` (where ``<environment>`` is ``prod``, ``stage``, ``dev``, a more specific name such as ``pnw-prod`` or ``devc``, or multiple environments, such as ``dev-stage``).
   In this pattern, all your canary instances in an environment should have ``deploy_group: <environment>.canary``.
   Everything else in that environment should have ``deploy_group: <environment>.non_canary``.
   In environments where you only intend to have one deploy group (often dev and stage), you can use ``deploy_group: <environment>.everything``.
 - For simple services, where you want to deploy changes to all instances in all clusters at the same time, use the same deploy group name on all instances, usually ``everything``.

PaaSTA does not parse these names -- to PaaSTA, they are just opaque strings.
This means nothing technically prevents you from putting a prod instance into the ``dev-stage.everything`` deploy group, or making an ``everything`` deploy group that doesn't actually contain everything.

One important caveat is that software besides PaaSTA may try to interpret the deploy group name.
For example, the srv-configs library used by many services at Yelp will pick up new configuration changes earlier for instances that belong to a deploy group containing the string ``canary``.

Canary instances
----------------

Many services at Yelp have canary instances, which are configured similarly to the non-canary instances, but have fewer copies running.
Typically, canaries are put into a separate deploy group, which is listed before the non-canary deploy group in ``deploy.yaml``.
This means the canary will run a new version of code before the non-canary instances do, which allows you to look for errors on canary before deploying to non-canary.
For HTTP or TCP services that use SmartStack, usually the canary and main instance have the same ``registrations``.
Since each running copy with a given registration will receive a roughly equal fraction of traffic, the proportion of traffic sent to canary instances is ``(number of running canary copies) / (total number of running copies)``.
Typically canary instances will be configured to have a smaller number of running copies (``instances``), so that this traffic proportion is small.

In the following example, the proportion of traffic going to ``canary`` is somewhere between 1.5% and 10%, depending on autoscaling on the ``main`` instance.

.. sourcecode:: yaml

   # my-cool-service/kubernetes-pnw-prod.yaml
   main:
     min_instances: 30
     max_instances: 200
     cpus: 2
     mem: 2000
     registrations: ['my-cool-service.main']
     deploy_group: prod.non-canary

   canary:
     instances: 3
     cpus: 2
     mem: 2000
     registrations: ['my-cool-service.main']  # Same as main
     deploy_group: prod.canary  # Different from main

With a ``deploy.yaml`` that looks like this, the ``canary`` instance will deploy before the ``main`` instance.
After deploying the ``canary`` instance, Jenkins will wait until you click a button before starting to deploy the ``main`` instance.

.. sourcecode:: yaml

   # my-cool-service/deploy.yaml
   ---
   pipeline:
   ...
   - step: prod.canary
     trigger_next_step_manually: true
   - step: prod.non_canary

For an HTTP or TCP service, you'll also need a ``main`` entry in ``smartstack.yaml``, corresponding to the ``registrations`` entries in the ``kubernetes-pnw-prod.yaml`` file above.

.. sourcecode:: yaml

   # my-cool-service/smartstack.yaml
   ---
   main:
     advertise: [region]
     discover: [region]
     proxy_port: 19284


String interpolation
--------------------

Deploy groups support string interpolation for the following variables: ``cluster``, ``instance`` and ``service``. String interpolation works by surrounding the variable's name with braces (``{}``) in the ``deploy_group`` field -- this is python's ``str.format`` syntax. E.g. ``deploy_group: '{cluster}.all'``. You must still specify explicit deploy groups in your ``deploy.yaml`` however.

Parallel steps
--------------------

Parallel steps are supported in ``deploy.yaml`` to allow steps that aren't reliant on each other to be executed at the same time. The parallel block also supports waiting before moving on to the next step.

As an example the following deploy.yaml will execute steps ``security-check`` & ``command-test`` together. It will then wait for user input before moving on to the ``performance-check`` step.

.. sourcecode:: yaml

   ---
   pipeline:
   - parallel:
     - step: security-check
     - step: command-test
     trigger_next_step_manually: true
   - step: performance-check
   - step: prod.canary
     trigger_next_step_manually: true
   - step: prod.non_canary

Multi-architecture images
-------------------------

By default, a service's image is built for ``amd64`` only. Yelp's Jenkins pipelines can instead build a multi-arch
image when the service's ``jenkins.yaml`` lists more than one architecture in ``image_architectures``:

.. sourcecode:: yaml

   # jenkins.yaml
   type: paasta
   overrides:
     paasta:
       image_architectures: [amd64, arm64]

Jenkins will then build and push 3 tags:
* 2 architecture-suffixed images (``paasta-<sha>[-<image version>]-<arch>``)
* a combined manifest at the standard tag (``paasta-<sha>[-<image version>]``)

Because Jenkins will run your build pipeline once per architecture, your ``make cook-image`` and/or ``make itest`` targets
should build for the architecture of the host it is currently running on (i.e. not hard-code ``amd64`` or pass
``--platform`` as a Docker/Podman CLI flag).

Rolling back earlier deploy groups
----------------------------------

When a step is rolled back (automatically, or from Slack), PaaSTA also rolls back the deploy groups that ran
earlier in the pipeline, and any parallel siblings of the step, to the same version.
A prior group is only rolled back if it is still on the version being rolled back from (according to its deploy tags in git):
a group that something else has since moved to another version (e.g., a pipelined deploy) is left alone.
This is configured for the whole service with a top-level key in deploy.yaml:

* ``auto_rollback_prior_deploy_groups`` (boolean, optional): Set to ``false`` to roll back only the deploy group
  of the step that is rolled back. This can be useful for services that often deploy more than one change at a time, since each deploy
  rolls back independently. (default: true).

.. sourcecode:: yaml

   # deploy.yaml
   ---
   auto_rollback_prior_deploy_groups: false
   pipeline:
   - step: prod.canary
   - step: prod.non_canary

Crashloop auto-rollback
------------------------

When ``wait_for_deployment`` is active, PaaSTA can automatically roll back if the new
version is persistently crashlooping (or OOMing - anything that restarts the underlying Pods).
This is configured per deploy_group in deploy.yaml:

* ``enable_crashloop_auto_rollback`` (boolean, optional): Enable or disable crashloop
  detection for this step. (default: true).
  NOTE: this feature may be enabled or disabled at the PaaSTA cluster-level: this value overrides that state

* ``min_restarts_for_crashloop_rollback`` (integer, optional): Number of container restarts
  per replica before considering it crashlooping. (default: 2).

* ``crashloop_rollback_percentage_threshold`` (float 0-1, optional): Fraction of replicas
  that must be crashlooping to trigger the rollback.
  (default: 1.0, i.e., all replicas must be crashlooping).

Once triggered, the rollback countdown starts and can only be cancelled by a human in Slack (by clicking
"Disable auto rollbacks", which also turns off crashloop-based auto-rollbacks for the rest of the deploy, or
the "Forward" button).

A replica recovering does not cancel the rollback under the assumption that if we've had had enough repeated restarts
across all replicas, something is fundamentally unsafe with the new deployment.

.. sourcecode:: yaml

   # deploy.yaml
   ---
   pipeline:
   - step: prod.canary
     trigger_next_step_manually: true
     enable_crashloop_auto_rollback: true
     min_restarts_for_crashloop_rollback: 3
     crashloop_rollback_percentage_threshold: 0.8
   - step: prod.non_canary
     enable_crashloop_auto_rollback: true

Timeout auto-rollback
---------------------

If ``wait_for_deployment`` is enabled, PaaSTA can roll back automatically when a new
version doesn't finish deploying before the step's ``timeout`` (default: 3h) runs out
(e.g., when the new Pods never become healthy).

Configure this for the whole service with a top-level key in deploy.yaml:

* ``auto_rollback_on_timeout`` (boolean, optional): Whether to roll back when a step
  times out. (default: true).
  NOTE: this feature may be enabled or disabled at the PaaSTA cluster-level: this value overrides that state

Once triggered, the rollback countdown starts and can only be cancelled by a human in Slack (by clicking
"Disable auto rollbacks", which also turns off timeout-based auto-rollbacks for the rest of the deploy, or
the "Forward" button).

By the time the countdown starts, PaaSTA has already stopped waiting for the new version. Cancelling the countdown
therefore ends the deploy the same way a timeout does when this is not enabled: the step fails and the new version is
left marked for deployment.

Either way the step fails: the buttons only decide whether the new version is rolled back.

.. sourcecode:: yaml

   # deploy.yaml
   ---
   auto_rollback_on_timeout: false
   pipeline:
   - step: prod.canary
     trigger_next_step_manually: true
   - step: prod.non_canary

Alert Manager auto-rollback
---------------------------

When ``wait_for_deployment`` is active, PaaSTA can poll AlertManager for firing alerts
targeting the deploy group and automatically roll back if the deployment appears unhealthy.
Any AlertManager rule that fires for the service during a deployment can trigger a rollback.
This is configured per deploy_group in deploy.yaml:

* ``alertmanager_rollback`` (boolean, optional): Enable AlertManager-based auto-rollback
  for this deploy group. This is independent of ``auto_rollback`` (which only controls
  SLO-based auto-rollbacks): either can be enabled without the other.
  NOTE: this feature may be enabled or disabled at the PaaSTA cluster-level: this value overrides that state

* ``alertmanager_rollback_dry_run`` (boolean, optional): Run the AlertManager polling and
  evaluation logic but only log results without actually triggering a rollback. Useful for
  validating that alerting rules behave as expected before enabling real rollbacks.

* ``alertmanager_poll_interval_s`` (integer, optional): How often (in seconds)
  PaaSTA polls AlertManager for firing alerts during a deployment (default: 30).

Alerts that were already firing before the deployment started are ignored, unless they resolve
and then fire again during the deployment.

An alert is only considered resolved once it has been absent from AlertManager for several
consecutive polls (currently 2, i.e. ~60 seconds with the default poll interval), so that brief
blips in AlertManager don't cancel an in-progress rollback.

Once triggered, the rollback countdown starts and can only be cancelled by a human in Slack or if the alert resolves during this period.

The Slack buttons control auto-rollbacks for the current deploy:

* **Disable auto rollbacks**: turns off all auto-rollbacks (SLO, AlertManager, crashloop,
  and timeout) and cancels any rollback countdowns already in progress.
* **Enable auto rollbacks**: turns auto-rollbacks back on.

  * SLO and AlertManager auto-rollbacks come back on even if this step doesn't
    configure them.
  * Crashloop and timeout auto-rollbacks come back on only if they were enabled when
    the deploy started.

If this step doesn't configure AlertManager auto-rollbacks, any alerts already firing
when you click **Enable auto rollbacks** count as pre-existing and are ignored.

Example:

.. sourcecode:: yaml

   # deploy.yaml
   ---
   pipeline:
   - step: dev
   - step: stage
     wait_for_deployment: true
     alertmanager_rollback: true
     alertmanager_rollback_dry_run: true
   - step: prod
     wait_for_deployment: true
     alertmanager_rollback: true
     alertmanager_poll_interval_s: 60
