import logging
import os
import time
from functools import reduce
from threading import Lock
from threading import Timer
from typing import Any
from typing import Dict
from typing import Optional

import pyinotify

from paasta_tools.deployd.common import DelayDeadlineQueueProtocol
from paasta_tools.deployd.common import PaastaThread
from paasta_tools.deployd.common import ServiceInstance
from paasta_tools.utils import AUTO_SOACONFIG_SUBDIR
from paasta_tools.utils import DEFAULT_SOA_DIR
from paasta_tools.utils import SystemPaastaConfig
from paasta_tools.utils import list_all_instances_for_service

SOA_EVENT_DEBOUNCE_SECONDS = 0.2


class PaastaWatcher(PaastaThread):
    def __init__(
        self,
        instances_to_bounce: DelayDeadlineQueueProtocol,
        cluster: str,
        config: SystemPaastaConfig,
        soa_dir: str = DEFAULT_SOA_DIR,
        instance_type: str = "eks",
        **kwargs: Any,
    ) -> None:
        super().__init__()
        self.daemon = True
        self.instances_to_bounce = instances_to_bounce
        self.cluster = cluster
        self.config = config
        self.soa_dir = soa_dir
        self.instance_type = instance_type
        self.is_ready = False


class SoaFileWatcher(PaastaWatcher):
    """Recursively watch one SOA tree for changes to the selected config type."""

    def __init__(
        self,
        instances_to_bounce: DelayDeadlineQueueProtocol,
        cluster: str,
        config: SystemPaastaConfig,
        soa_dir: str = DEFAULT_SOA_DIR,
        instance_type: str = "eks",
        **kwargs: Any,
    ) -> None:
        super().__init__(
            instances_to_bounce=instances_to_bounce,
            cluster=cluster,
            config=config,
            soa_dir=soa_dir,
            instance_type=instance_type,
        )
        self.wm = pyinotify.WatchManager()
        self.wm.add_watch(self.soa_dir, self.mask, rec=True, auto_add=True)
        self.notifier = pyinotify.Notifier(
            watch_manager=self.wm,
            default_proc_fun=YelpSoaEventHandler(filewatcher=self),
        )

    @property
    def mask(self) -> int:
        boring_flags = {"IN_CLOSE_NOWRITE", "IN_OPEN", "IN_ACCESS", "IN_ATTRIB"}
        return reduce(
            lambda x, y: x | y,
            [
                value
                for key, value in pyinotify.EventsCodes.OP_FLAGS.items()
                if key not in boring_flags
            ],
        )

    def run(self) -> None:
        self.notifier.loop(callback=self.startup_checker)

    def startup_checker(self, obj: Any) -> None:
        self.is_ready = True


class YelpSoaEventHandler(pyinotify.ProcessEvent):
    def my_init(self, filewatcher: SoaFileWatcher) -> None:
        self.filewatcher = filewatcher
        self.pending_service_timers: Dict[str, Timer] = {}
        self.pending_service_timers_lock = Lock()

    @property
    def log(self) -> logging.Logger:
        name = ".".join([__name__, type(self).__name__])
        return logging.getLogger(name)

    @property
    def config_filename(self) -> str:
        return f"{self.filewatcher.instance_type}-{self.filewatcher.cluster}.yaml"

    def get_service_name_from_event(self, event: pyinotify.Event) -> Optional[str]:
        """Return the service affected by a relevant file event, if any."""
        name = event.name
        directory = event.path
        if not isinstance(name, str) or not isinstance(directory, str):
            # Queue overflow, ignored-watch, and other metadata events are not
            # associated with a filename.
            return None
        dir_name = os.path.basename(directory)

        if name == self.config_filename:
            # Autotuned defaults live one directory below the service and are
            # merged into the selected instance type's configuration.
            if dir_name == AUTO_SOACONFIG_SUBDIR:
                return os.path.basename(os.path.dirname(directory))
            return dir_name
        if name == "deployments.json":
            return dir_name
        if name.endswith(".json") and dir_name == "secrets":
            return os.path.basename(os.path.dirname(directory))
        return None

    def watch_new_folder(self, event: pyinotify.Event) -> None:
        maskname = getattr(event, "maskname", "")
        is_directory = getattr(event, "dir", False) or "IN_ISDIR" in maskname
        is_new = (getattr(event, "mask", 0) & pyinotify.IN_CREATE) or (
            "IN_CREATE" in maskname
        )
        is_moved_in = (getattr(event, "mask", 0) & pyinotify.IN_MOVED_TO) or (
            "IN_MOVED_TO" in maskname
        )
        if not is_directory or not (is_new or is_moved_in):
            return
        if ".~tmp~" in event.pathname:
            return

        self.filewatcher.wm.add_watch(
            event.pathname, self.filewatcher.mask, rec=True, auto_add=True
        )

        # A directory moved into place already contains files, so no file-level
        # events will follow. Enqueue its service if the new subtree contains a
        # relevant config, deployment, or secret file.
        service = self._find_service_in_new_folder(event.pathname)
        if service is not None:
            self.log.info(f"New folder with relevant files: {event.pathname}")
            self.schedule_service_reconciliation(service)

    def _find_service_in_new_folder(self, pathname: str) -> Optional[str]:
        try:
            relative_path = os.path.relpath(pathname, self.filewatcher.soa_dir)
        except ValueError:
            return None
        if relative_path == os.pardir or relative_path.startswith(os.pardir + os.sep):
            return None
        service = relative_path.split(os.sep)[0]
        if service in ("", os.curdir):
            return None

        try:
            for root, _, files in os.walk(pathname):
                directory_name = os.path.basename(root)
                for filename in files:
                    if filename in (self.config_filename, "deployments.json") or (
                        directory_name == "secrets" and filename.endswith(".json")
                    ):
                        return service
        except OSError:
            return None
        return None

    def process_default(self, event: pyinotify.Event) -> None:
        self.log.debug(event)
        if event.name is None:
            self.log.warning(f"Ignoring inotify metadata event: {event.maskname}")
            return
        self.watch_new_folder(event)
        service_name = self.get_service_name_from_event(event)
        if service_name:
            self.log.info(
                f"Checking {self.filewatcher.instance_type} instances for "
                f"{service_name} because {event.pathname} changed."
            )
            self.schedule_service_reconciliation(service_name)

    def schedule_service_reconciliation(self, service_name: str) -> None:
        """Coalesce a fixed-size burst of events without postponing its flush.

        There is at most one pending timer per service. Removing that timer
        before enumerating lets an event arriving during the flush schedule a
        fresh pass, so trailing changes cannot be hidden by the debounce.
        """
        with self.pending_service_timers_lock:
            if service_name in self.pending_service_timers:
                self.log.debug(f"Coalescing another event for {service_name}")
                return
            timer = Timer(
                SOA_EVENT_DEBOUNCE_SECONDS,
                self._flush_pending_service_reconciliation,
                args=(service_name,),
            )
            timer.daemon = True
            self.pending_service_timers[service_name] = timer
            timer.start()

    def _flush_pending_service_reconciliation(self, service_name: str) -> None:
        with self.pending_service_timers_lock:
            self.pending_service_timers.pop(service_name, None)
        self._bounce_service_safely(service_name)

    def _bounce_service_safely(self, service_name: str) -> None:
        try:
            self.bounce_service(service_name)
        except Exception:
            # A partially-written file or a disappearing service must not kill
            # the inotify loop. The periodic SKJ cron remains the fallback.
            self.log.exception(f"Unable to enumerate instances for {service_name}")

    def bounce_service(self, service_name: str) -> None:
        instances = list_all_instances_for_service(
            service=service_name,
            clusters=[self.filewatcher.cluster],
            instance_type=self.filewatcher.instance_type,
            soa_dir=self.filewatcher.soa_dir,
            cache=False,
        )
        self.log.info(
            f"Enqueuing {len(instances)} {self.filewatcher.instance_type} "
            f"instances for {service_name}."
        )
        for instance in sorted(instances):
            now = time.time()
            self.filewatcher.instances_to_bounce.put(
                ServiceInstance(
                    service=service_name,
                    instance=instance,
                    bounce_by=now
                    + self.filewatcher.config.get_deployd_default_bounce_deadline(),
                    wait_until=now,
                    watcher=type(self).__name__,
                    enqueue_time=now,
                    bounce_start_time=now,
                    instance_type=self.filewatcher.instance_type,
                )
            )
