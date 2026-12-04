from unittest import mock

from kazoo.client import KazooState

from paasta_tools.deployd.leader import PaastaLeaderElection


def make_election() -> PaastaLeaderElection:
    with mock.patch(
        "paasta_tools.deployd.leader.Election.__init__", autospec=True
    ) as election_init:
        election_init.return_value = None
        return PaastaLeaderElection(mock.Mock(), "/leader", control=mock.Mock())


def test_lost_zk_session_aborts_daemon() -> None:
    election = make_election()
    election.connection_listener(KazooState.LOST)
    election.control.put.assert_called_once_with("ABORT")


def test_suspended_zk_session_starts_one_reconnection_checker() -> None:
    election = make_election()
    with mock.patch(
        "paasta_tools.deployd.leader.PaastaThread", autospec=True
    ) as thread_class:
        election.connection_listener(KazooState.SUSPENDED)
        election.connection_listener(KazooState.SUSPENDED)
    thread_class.assert_called_once_with(target=election.reconnection_listener)
    assert election.waiting_for_reconnect


def test_reconnection_clears_waiting_state() -> None:
    election = make_election()
    election.client.state = KazooState.CONNECTED
    election.waiting_for_reconnect = True
    election.reconnection_listener()
    assert not election.waiting_for_reconnect
    election.control.put.assert_not_called()
