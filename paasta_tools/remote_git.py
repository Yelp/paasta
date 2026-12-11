# Copyright 2015-2016 Yelp Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import logging
import re
from typing import TYPE_CHECKING
from typing import Callable
from typing import Dict
from typing import List
from typing import Optional
from typing import Set
from typing import Tuple
from typing import cast

import dulwich.client
import dulwich.errors
from dulwich.client import SendPackResult
from dulwich.objects import ObjectID
from dulwich.pack import UnpackedObject
from dulwich.refs import Ref

from paasta_tools.utils import _run
from paasta_tools.utils import format_tag
from paasta_tools.utils import get_paasta_tag_from_deploy_group
from paasta_tools.utils import timeout

if TYPE_CHECKING:
    from dulwich.client import DetermineWantsFunc
    from dulwich.client import GeneratePackDataFunc

RefCollection = Dict[bytes, bytes]
RefMutator = Callable[[RefCollection], RefCollection]
log = logging.getLogger(__name__)


def _make_determine_wants_func(ref_mutator: RefMutator) -> RefMutator:
    """Returns a safer version of ref_mutator, suitable for passing as the
    determine_wants argument to dulwich's send_pack method. The returned
    function will not delete or modify any existing refs."""

    def determine_wants(old_refs: RefCollection) -> RefCollection:
        refs = cast(Dict[bytes, bytes], old_refs.copy())
        new_refs = cast(RefCollection, ref_mutator(refs))
        new_refs.update(old_refs)  # Make sure we don't delete/modify anything.
        return new_refs

    return determine_wants


def make_force_push_mutate_refs_func(targets: List[str], sha: str) -> RefMutator:
    """Create a 'force push' function that will inform send_pack that we want
    to mark a certain list of target branches/tags to point to a particular
    git_sha.

    :param targets: List of branches/tags to point at the input sha
    :param sha: The git sha to point the branches/tags at
    :returns: A function to do the ref manipulation that a dulwich client can use"""

    def mutate_refs(refs: RefCollection) -> RefCollection:
        new_refs = refs.copy()
        for target in targets:
            new_refs[cast(Ref, target.encode("UTF-8"))] = cast(
                ObjectID, sha.encode("UTF-8")
            )
        return new_refs

    return mutate_refs


class RefUpdateError(Exception):
    pass


def create_remote_refs(
    git_url: str,
    ref_mutator: RefMutator,
    force: bool = False,
) -> SendPackResult:
    """Creates refs (tags, branches) on a remote git repo.

    :param git_url: the URL or path to the remote git repo.
    :param ref_mutator: A function that determines the new refs to create on
                        the remote repo. This gets passed a dictionary of the
                        remote server's refs in the format {name : hash, ...},
                        and should return a dictionary of the same format.
    :param force: Bool, defaults to false. If true we will overwrite
                  refs even if they are already set.
    :returns: The map of refs, with our changes applied.
    """
    client, path = dulwich.client.get_transport_and_path(git_url)

    if force is False:
        determine_wants = _make_determine_wants_func(ref_mutator)
    else:
        determine_wants = cast(RefMutator, ref_mutator)
    # We know we don't need to push any objects.

    def generate_pack_contents(
        have: Set[ObjectID],
        want: Set[ObjectID],
        ofs_delta: bool = False,
        progress: Callable[[bytes], None] | None = None,
    ) -> Tuple[int, List[UnpackedObject]]:
        return 0, []

    result = client.send_pack(
        path.encode(),
        cast(Callable[[Dict[Ref, ObjectID]], Dict[Ref, ObjectID]], determine_wants),
        cast("GeneratePackDataFunc", generate_pack_contents),
    )
    failed_refs = [error for error in (result.ref_status or {}).values() if error]
    if failed_refs:
        raise RefUpdateError(", ".join(failed_refs))
    return result


class LSRemoteException(Exception):
    pass


@timeout(
    seconds=60,
    error_message="Timed out connecting to git server, is it reachable from where you are?",
    use_signals=False,
)
def list_remote_refs(git_url: str) -> Dict[str, str]:
    """Get the refs from a remote git repo as a dictionary of name->hash."""
    client, path = dulwich.client.get_transport_and_path(git_url)
    try:
        refs = client.fetch_pack(
            path,
            cast("DetermineWantsFunc", lambda refs, depth: []),
            None,
            lambda data: None,
        )
        return {k.decode("UTF-8"): v.decode("UTF-8") for k, v in refs.refs.items()}
    except dulwich.errors.HangupException as e:
        raise LSRemoteException(f"Unable to fetch remote refs from {git_url}: {e}")


def get_authors(git_url: str, from_sha: str, to_sha: str) -> Tuple[int, str]:
    """Gets the list of authors who contributed to a git changeset.
    Currently only supports fetching this in a very "yelpy" way by
    executing a gitolite command"""
    matches = re.match("(?P<git_server>.*):(?P<git_repo>.*)", git_url)
    if matches is None:
        return (1, f"could not understand the git url {git_url} for authors detection")
    git_server = matches.group("git_server")
    git_repo = matches.group("git_repo")
    if git_server is None:
        return (
            1,
            f"could not understand the git server in {git_url} for authors detection",
        )
    if git_repo is None:
        return (
            1,
            f"could not understand the git repo in {git_url} for authors detection",
        )

    if "git.yelpcorp.com" in git_server:
        ssh_command = (
            f"ssh {git_server} authors-of-changeset {git_repo} {from_sha} {to_sha}"
        )
        return _run(command=ssh_command, timeout=5.0)
    else:
        # TODO: PAASTA-16927: support getting authors for services on GHE
        return 1, f"Fetching authors not supported for {git_server}"


def create_rollback_tag(
    git_url: str,
    deploy_group: str,
    bad_sha: str,
    image_version: Optional[str] = None,
) -> int:
    """Create a rollback tag pointing at the bad SHA for a deploy group.

    This marks a commit as having been rolled back, so that Jenkins
    can avoid re-deploying it.
    """
    tag = get_paasta_tag_from_deploy_group(
        identifier=deploy_group, desired_state="rollback", image_version=image_version
    )
    remote_tag = format_tag(tag)
    ref_mutator = make_force_push_mutate_refs_func(targets=[remote_tag], sha=bad_sha)
    try:
        create_remote_refs(git_url=git_url, ref_mutator=ref_mutator, force=True)
    except Exception as e:
        log.warning(
            f"Failed to create rollback tag for {bad_sha} in {deploy_group}: {e}"
        )
        return 1
    log.info(f"Created rollback tag for {bad_sha} in {deploy_group}")
    return 0
