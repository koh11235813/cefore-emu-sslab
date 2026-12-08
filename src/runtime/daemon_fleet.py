"""DaemonFleet: lifecycle of the Cefore daemons for one experiment.

Owns the csmgrd -> cefnetd startup order, the readiness policy
(warn vs raise), stop-failure aggregation, and started-daemon tracking,
so scenarios do not replicate the daemon loops.

cefnetd is launched on every host first and then awaited on all hosts
together, so setup pays one cefnetd startup rather than one per host.
"""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from mininet.log import info

from .cefore import (
    start_cefnetd,
    start_csmgrd,
    stop_cefnetd,
    stop_csmgrd,
    wait_for_cefnetd,
    wait_for_csmgrd,
)
from .command_runner import MininetCommandRunner


def _host_idx(node_name):
    """Host index of a Node name ("h3" -> 3)."""
    return int(node_name[1:])


def build_fleet(
    net,
    host_num,
    csmgrd_host_ids,
    run_dir,
    *,
    cefnetd_timeout=10,
    readiness_policy="warn",
):
    """Build a DaemonFleet from host-count and decided csmgrd host ids.

    start_all()/wait_ready() remain caller-owned so teardown fallback can build
    the same fleet shape without starting anything.
    """
    run_dir = Path(run_dir)
    log_dir = str(run_dir) if run_dir != Path(".") else None
    return DaemonFleet(
        net,
        node_names=[f"h{idx}" for idx in range(host_num)],
        csmgrd_nodes={f"h{idx}" for idx in csmgrd_host_ids},
        log_dir=log_dir,
        cefnetd_timeout=cefnetd_timeout,
        readiness_policy=readiness_policy,
    )


class DaemonFleet:
    """Start, readiness-check, and stop csmgrd/cefnetd across all hosts.

    Args:
        net: Mininet network instance.
        node_names: Node names of every host in the experiment.
        csmgrd_nodes: Node names that run a cache manager (csmgrd).
        log_dir: Directory for daemon log files (None = CWD).
        cefnetd_timeout: Per-host cefnetd readiness timeout in seconds.
        readiness_policy: "warn" logs not-ready hosts and continues;
            "raise" raises RuntimeError before FIB programming.
        runner: Optional CommandRunner (defaults to a Mininet-backed one).
    """

    def __init__(
        self,
        net,
        *,
        node_names,
        csmgrd_nodes=(),
        log_dir=None,
        cefnetd_timeout=10,
        readiness_policy="warn",
        runner=None,
    ):
        if readiness_policy not in ("warn", "raise"):
            raise ValueError("readiness_policy must be 'warn' or 'raise'")
        self._net = net
        self.node_names = list(node_names)
        self.csmgrd_nodes = set(csmgrd_nodes)
        self._log_dir = log_dir
        self._cefnetd_timeout = cefnetd_timeout
        self._readiness_policy = readiness_policy
        self._runner = runner or MininetCommandRunner(net)
        self.started_csmgrd = set()

    def start_all(self):
        """Start csmgrd host by host, then launch cefnetd on every host.

        cefnetd connects to its host's csmgrd while it starts up and drops
        to no-cache mode when csmgrd is not listening, so every csmgrd must
        answer before any cefnetd launches. cefnetd itself is only launched
        here; :meth:`wait_ready` waits for all of them at once.

        csmgrd stays one host at a time, each awaited before the next starts:
        Cefore 0.12's csmgrd hands status (and other TCP) requests to worker
        threads through two fixed, machine-wide sockets
        (``/tmp/csmgr_status_process_thread``, ``/tmp/csmgr_other_process_thread``),
        and each csmgrd that starts rebinds them. Started together, the
        csmgrds race for those paths and a host's csmgrstatus can be answered
        by another host's csmgrd or not at all (2026-12-08: 4 of 6 csmgrds
        never answered in a 12-host run). Started in order, each readiness
        probe runs while its own csmgrd owns the paths, and the last-started
        csmgrd ends up owning them, exactly as before. csmgrd answers ~10 ms
        after launch, so this costs little.

        2026-12-08 setup-time fix: cefnetd used to be started host by host
        with a fixed 1 s sleep after each (~1 s per host); see wait_ready.
        """
        for name in sorted(self.csmgrd_nodes, key=_host_idx):
            idx = _host_idx(name)
            start_csmgrd(self._net, idx, log_dir=self._log_dir, runner=self._runner)
            self.started_csmgrd.add(name)
            # A csmgrd that does not answer keeps the old policy: the host and
            # its log path are logged and the run continues (that cefnetd
            # then runs without a cache, which its own log records).
            wait_for_csmgrd(self._net, idx, runner=self._runner)
        for name in self.node_names:
            start_cefnetd(
                self._net, _host_idx(name), log_dir=self._log_dir,
                runner=self._runner,
            )

    def wait_ready(self):
        """Wait for cefnetd on every host at once; apply the readiness policy.

        Each host gets the full ``cefnetd_timeout``, measured from the same
        moment, so the whole wait is bounded by one timeout, not one per host.

        Returns:
            Node names that did not become ready. With the "raise" policy a
            RuntimeError is raised instead when any host is not ready.
        """
        # One thread per host: each wait mostly blocks in a cefstatus
        # process, not in Python. Results keep node_names order.
        with ThreadPoolExecutor(max_workers=max(1, len(self.node_names))) as pool:
            ready = list(
                pool.map(
                    lambda name: wait_for_cefnetd(
                        self._net, _host_idx(name), timeout=self._cefnetd_timeout,
                        runner=self._runner,
                    ),
                    self.node_names,
                )
            )
        not_ready = [name for name, ok in zip(self.node_names, ready) if not ok]
        if self._readiness_policy == "warn":
            for name in not_ready:
                info(f"WARNING: {name} cefnetd not ready\n")
        if not_ready and self._readiness_policy == "raise":
            hosts = ", ".join(not_ready)
            raise RuntimeError(
                f"cefnetd not ready on {hosts}; aborting before FIB programming"
            )
        return not_ready

    def stop_all(self):
        """Stop cefnetd on every host, then csmgrd on started cache nodes.

        Each stop is attempted independently; failures are logged and
        returned as (stage, exception) pairs so teardown can aggregate them.
        BaseException is caught so SystemExit/KeyboardInterrupt during one
        stop cannot abort the remaining stops.
        """
        failures: list[tuple[str, BaseException]] = []
        for name in self.node_names:
            try:
                stop_cefnetd(self._net, _host_idx(name), runner=self._runner)
            except BaseException as exc:
                failures.append((f"stop_cefnetd {name}", exc))
        for name in sorted(self.started_csmgrd, key=_host_idx):
            try:
                stop_csmgrd(self._net, _host_idx(name), runner=self._runner)
            except BaseException as exc:
                failures.append((f"stop_csmgrd {name}", exc))
        # 変数名が exc でないのは意図的: `except ... as exc` が束縛した名前は
        # block 終了時に削除され、mypy は block 外での同名再代入を misc error
        # として拒否する。
        for stage, failure_exc in failures:
            info(f"[daemon-fleet] warning: {stage} failed: {failure_exc}\n")
        return failures
