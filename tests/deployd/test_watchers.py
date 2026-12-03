import os
from pathlib import Path
from types import SimpleNamespace
from typing import Optional
from unittest import mock

import pyinotify
import pytest

from paasta_tools.deployd.common import ServiceInstance
from paasta_tools.deployd.watchers import SOA_EVENT_DEBOUNCE_SECONDS
from paasta_tools.deployd.watchers import SoaFileWatcher
from paasta_tools.deployd.watchers import YelpSoaEventHandler
from paasta_tools.utils import AUTO_SOACONFIG_SUBDIR


def make_handler(soa_dir: str = "/soa") -> YelpSoaEventHandler:
    filewatcher = mock.Mock(
        cluster="cluster",
        instance_type="eks",
        soa_dir=soa_dir,
    )
    filewatcher.config.get_deployd_default_bounce_deadline.return_value = 300
    return YelpSoaEventHandler(filewatcher=filewatcher)


def make_event(
    name: Optional[str],
    path: str,
    mask: int = pyinotify.IN_CLOSE_WRITE,
    is_dir: bool = False,
) -> SimpleNamespace:
    return SimpleNamespace(
        name=name,
        path=path,
        pathname=os.path.join(path, name) if name is not None else path,
        mask=mask,
        maskname="IN_CLOSE_WRITE",
        dir=is_dir,
    )


def test_soa_file_watcher_recursively_watches_selected_tree() -> None:
    with mock.patch(
        "paasta_tools.deployd.watchers.pyinotify.WatchManager", autospec=True
    ) as watch_manager, mock.patch(
        "paasta_tools.deployd.watchers.pyinotify.Notifier", autospec=True
    ) as notifier, mock.patch(
        "paasta_tools.deployd.watchers.YelpSoaEventHandler", autospec=True
    ):
        watcher = SoaFileWatcher(
            instances_to_bounce=mock.Mock(),
            cluster="cluster",
            config=mock.Mock(),
            soa_dir="/soa",
            instance_type="eks",
        )

    watch_manager.return_value.add_watch.assert_called_once_with(
        "/soa", watcher.mask, rec=True, auto_add=True
    )
    assert not watcher.is_ready
    watcher.run()
    notifier.return_value.loop.assert_called_once_with(callback=watcher.startup_checker)
    watcher.startup_checker(None)
    assert watcher.is_ready


@pytest.mark.parametrize(
    ("name", "path", "expected"),
    [
        ("eks-cluster.yaml", "/soa/universe", "universe"),
        (
            "eks-cluster.yaml",
            f"/soa/universe/{AUTO_SOACONFIG_SUBDIR}",
            "universe",
        ),
        ("deployments.json", "/soa/universe", "universe"),
        ("production.json", "/soa/universe/secrets", "universe"),
        ("eks-other-cluster.yaml", "/soa/universe", None),
        ("kubernetes-cluster.yaml", "/soa/universe", None),
        ("service.yaml", "/soa/universe", None),
        ("unrelated.json", "/soa/universe", None),
        (None, "/soa", None),
    ],
)
def test_get_service_name_filters_relevant_files(
    name: Optional[str], path: str, expected: Optional[str]
) -> None:
    handler = make_handler()
    assert handler.get_service_name_from_event(make_event(name, path)) == expected


def test_bounce_service_enqueues_only_current_cluster_and_type() -> None:
    handler = make_handler()
    with mock.patch(
        "paasta_tools.deployd.watchers.list_all_instances_for_service", autospec=True
    ) as list_instances, mock.patch(
        "paasta_tools.deployd.watchers.time.time", autospec=True, return_value=100
    ):
        list_instances.return_value = {"c138", "c137"}
        handler.bounce_service("universe")

    list_instances.assert_called_once_with(
        service="universe",
        clusters=["cluster"],
        instance_type="eks",
        soa_dir="/soa",
        cache=False,
    )
    expected = [
        ServiceInstance(
            service="universe",
            instance=instance,
            watcher="YelpSoaEventHandler",
            bounce_by=400,
            wait_until=100,
            enqueue_time=100,
            bounce_start_time=100,
            instance_type="eks",
        )
        for instance in ("c137", "c138")
    ]
    assert handler.filewatcher.instances_to_bounce.put.call_args_list == [
        mock.call(si) for si in expected
    ]


def test_enumeration_error_does_not_kill_event_loop() -> None:
    handler = make_handler()
    with mock.patch.object(
        handler, "bounce_service", autospec=True, side_effect=ValueError("bad yaml")
    ):
        handler._bounce_service_safely("universe")


def test_process_default_schedules_relevant_event() -> None:
    handler = make_handler()
    event = make_event("eks-cluster.yaml", "/soa/universe")
    with mock.patch.object(
        handler, "schedule_service_reconciliation", autospec=True
    ) as schedule:
        handler.process_default(event)
    schedule.assert_called_once_with("universe")


def test_process_default_ignores_metadata_event_without_name() -> None:
    handler = make_handler()
    event = make_event(None, "/soa", mask=pyinotify.IN_Q_OVERFLOW)
    event.maskname = "IN_Q_OVERFLOW"

    with mock.patch.object(
        handler, "schedule_service_reconciliation", autospec=True
    ) as schedule:
        handler.process_default(event)

    schedule.assert_not_called()
    handler.filewatcher.wm.add_watch.assert_not_called()


def test_repeated_file_events_share_fixed_debounce_window() -> None:
    handler = make_handler()
    first_event = make_event("eks-cluster.yaml", "/soa/universe")
    second_event = make_event("deployments.json", "/soa/universe")
    other_service_event = make_event("eks-cluster.yaml", "/soa/other-service")

    with mock.patch(
        "paasta_tools.deployd.watchers.Timer", autospec=True
    ) as timer_class, mock.patch.object(
        handler, "_bounce_service_safely", autospec=True
    ) as bounce:
        handler.process_default(first_event)
        handler.process_default(first_event)
        handler.process_default(second_event)
        handler.process_default(other_service_event)

        assert timer_class.call_count == 2
        timer_class.assert_any_call(
            SOA_EVENT_DEBOUNCE_SECONDS,
            handler._flush_pending_service_reconciliation,
            args=("universe",),
        )
        assert set(handler.pending_service_timers) == {"universe", "other-service"}
        assert timer_class.return_value.daemon is True
        assert timer_class.return_value.start.call_count == 2
        bounce.assert_not_called()

        handler._flush_pending_service_reconciliation("universe")
        bounce.assert_called_once_with("universe")
        assert set(handler.pending_service_timers) == {"other-service"}

        # A change during/after the flush gets a new bounded window rather
        # than being swallowed by the previous burst.
        handler.process_default(second_event)
        assert timer_class.call_count == 3
        assert set(handler.pending_service_timers) == {"universe", "other-service"}


def test_moved_in_directory_and_file_event_are_coalesced(tmp_path: Path) -> None:
    service_dir = tmp_path / "universe"
    service_dir.mkdir()
    (service_dir / "eks-cluster.yaml").write_text("main: {}\n")
    handler = make_handler(str(tmp_path))
    event = make_event(
        "universe",
        str(tmp_path),
        mask=pyinotify.IN_MOVED_TO | pyinotify.IN_ISDIR,
        is_dir=True,
    )
    event.maskname = "IN_MOVED_TO|IN_ISDIR"
    file_event = make_event("eks-cluster.yaml", str(service_dir))

    with mock.patch(
        "paasta_tools.deployd.watchers.Timer", autospec=True
    ) as timer_class, mock.patch.object(
        handler, "_bounce_service_safely", autospec=True
    ) as bounce:
        handler.watch_new_folder(event)
        handler.process_default(file_event)

        timer_class.assert_called_once_with(
            SOA_EVENT_DEBOUNCE_SECONDS,
            handler._flush_pending_service_reconciliation,
            args=("universe",),
        )
        bounce.assert_not_called()
        handler._flush_pending_service_reconciliation("universe")

    handler.filewatcher.wm.add_watch.assert_called_once_with(
        str(service_dir), handler.filewatcher.mask, rec=True, auto_add=True
    )
    bounce.assert_called_once_with("universe")
    assert handler.pending_service_timers == {}


def test_new_empty_directory_does_not_enqueue(tmp_path: Path) -> None:
    service_dir = tmp_path / "universe"
    service_dir.mkdir()
    handler = make_handler(str(tmp_path))
    event = make_event(
        "universe",
        str(tmp_path),
        mask=pyinotify.IN_CREATE | pyinotify.IN_ISDIR,
        is_dir=True,
    )
    with mock.patch.object(handler, "_bounce_service_safely", autospec=True) as bounce:
        handler.watch_new_folder(event)
    bounce.assert_not_called()
