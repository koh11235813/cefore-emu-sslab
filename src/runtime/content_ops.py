"""Content operation runner for timed put/get/pubsub/ccninfo events."""

import queue
import threading
import time
from pathlib import Path

from mininet.log import info

import os

from ..core.artifacts import content_log_name, safe_uri_label
from ..core.ccninfo_parse import CcninfoReply
from ..core.events import content_event_types
from ..core.verdict import CcninfoVerdict, from_runtime_ccninfo
from .cefore import (
    run_ccninfo,
    run_cefgetfile,
    run_cefpubfile,
    run_cefputfile,
    start_cefsubfile,
)
from .command_runner import MininetCommandRunner
from .native_runner import (
    NATIVE_OP_TYPES,
    NativeOp,
    NativeOutcome,
    NativeRunnerClient,
    build_request,
    cli_only_options,
    op_log_text,
)
from .result_detect import (
    clear_sub_output_artifacts,
    detect_ccninfo_success,
    detect_get_success,
    detect_pub_success,
    detect_put_success,
    detect_sub_success,
)

# cefputfile settings a put event may leave out. Both the CLI path (_do_put)
# and the native runner path (_submit_native) fill them from this one table,
# so a put publishes the same file with the same lifetimes on either path.
PUT_DEFAULTS = {"file": "./sample-putfile", "expiry": 3000, "cache_time": 3000}


def with_put_defaults(event):
    """Return the put event with PUT_DEFAULTS filled in where it is silent."""
    return {**PUT_DEFAULTS, **event}


class ContentOperationRunner:
    """Execute timed content operations (put/get/pubsub_pub/pubsub_sub/ccninfo)
    in a background worker thread so the EventScheduler timer thread is never
    blocked.

    Pub/sub ordering:
      - pubsub_sub events spawn cefsubfile immediately and store the pending handle.
      - pubsub_pub events apply the startup grace delay, then run cefpubfile,
        then wait for all pending subscriber processes for the same URI and record
        results via the ResultsSink.

    get events run cefgetfile and record results.
    put events run cefputfile and record a put Verdict row (exit code only).
    ccninfo events run ccninfo and record a CcninfoVerdict row.

    With ``native_runner`` set, get and put skip the worker queue and go to
    the ceforeemu-runner process (native_runner.py) the moment they are
    submitted; their rows keep the CLI path's shape and paths.
    """

    _HANDLERS: dict[str, str] = {
        "put": "_do_put",
        "get": "_do_get",
        "pubsub_sub": "_do_pubsub_sub",
        "pubsub_pub": "_do_pubsub_pub",
        "ccninfo": "_do_ccninfo",
    }

    def __init__(
        self,
        net,
        run_dir,
        sink,
        flap_state,
        uri_publishers=None,
        startup_grace=1.0,
        pub_lifetime_by_uri=None,
        phase="event",
        runner=None,
        native_runner=None,
    ):
        self._net = net
        self._runner = runner or MininetCommandRunner(net)
        self._run_dir = Path(run_dir)
        self._sink = sink
        self._flap_state = flap_state
        self._uri_publishers = uri_publishers or {}
        self._startup_grace = float(startup_grace)
        self._pub_lifetime_by_uri = pub_lifetime_by_uri or {}
        self._phase = phase

        self._queue = queue.Queue()
        self._pending_subs = {}  # uri -> list of pending sub dicts
        self._pending_subs_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._cancel_event = threading.Event()
        self._thread = threading.Thread(
            target=self._run, daemon=True, name="ContentOpRunner"
        )
        # Opt-in (config key native_content_runner): get/put go to the
        # ceforeemu-runner process the moment they are submitted, so they
        # neither wait behind each other on the single CLI worker nor pay
        # cefgetfile/cefputfile's 1 s exit sleep. None keeps every op on the
        # CLI worker, exactly as before the runner existed.
        self._native = (
            NativeRunnerClient(
                str(native_runner),
                stderr_path=str(self._run_dir / f"{phase}_ceforeemu-runner.stderr.log"),
            )
            if native_runner
            else None
        )
        self._native_seq = 0

    def start(self):
        """Start the background worker thread (and the native runner, if set)."""
        if self._native is not None:
            self._native.start()
        self._thread.start()

    def submit(self, op_type, event):
        """Hand a content operation to its executor (non-blocking)."""
        if self._native is not None and op_type in NATIVE_OP_TYPES:
            cli_only = cli_only_options(op_type, event)
            if not cli_only:
                self._submit_native(op_type, event)
                return
            info(
                f"[content_runner] {op_type} h{event['host']} uri={event['uri']} "
                f"uses {', '.join(cli_only)}; running it on the CLI path\n"
            )
        self._queue.put((op_type, event))

    def wait_all(self, timeout=None):
        """Wait for queued and pending operations until a batch deadline."""
        deadline = time.monotonic() + timeout if timeout is not None else None
        completed = True
        with self._queue.all_tasks_done:
            while self._queue.unfinished_tasks:
                if deadline is None:
                    self._queue.all_tasks_done.wait()
                    continue
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    completed = False
                    break
                self._queue.all_tasks_done.wait(timeout=remaining)
        if self._native is not None and not self._native.wait(deadline):
            completed = False
        if not completed:
            self._cancel_event.set()
            self._discard_queued_items()
            if self._native is not None:
                # Same contract as the CLI worker: queued ops are dropped and
                # in-flight ones end recorded as cancelled.
                self._native.cancel()

        # Also wait for any leftover pending subs (no matching pub arrived).
        with self._pending_subs_lock:
            leftovers = []
            for uri, entries in list(self._pending_subs.items()):
                leftovers.extend(entries)
            self._pending_subs.clear()
        for item in leftovers:
            item_deadline = item["deadline"]
            if deadline is not None:
                item_deadline = min(item_deadline, deadline)
            result = self._runner.wait(
                item["handle"], deadline=item_deadline, cancel_event=self._cancel_event
            )
            self.record_sub_result(item, result)
            if deadline is not None and time.monotonic() >= deadline:
                completed = False
        return completed

    def stop(self):
        """Stop the worker thread."""
        self._cancel_event.set()
        self._stop_event.set()
        self._discard_queued_items()
        if self._native is not None:
            self._native.close()
        self._queue.put(None)
        self._thread.join(timeout=15)
        with self._pending_subs_lock:
            leftovers = []
            for entries in self._pending_subs.values():
                leftovers.extend(entries)
            self._pending_subs.clear()
        for item in leftovers:
            result = self._runner.wait(
                item["handle"],
                deadline=time.monotonic(),
                cancel_event=self._cancel_event,
            )
            self.record_sub_result(item, result)

    def _discard_queued_items(self):
        """Discard operations that have not started, maintaining queue accounting."""
        while True:
            try:
                item = self._queue.get_nowait()
            except queue.Empty:
                return
            self._queue.task_done()
            if item is None:
                return

    def _run(self):
        while True:
            try:
                item = self._queue.get(timeout=1.0)
            except queue.Empty:
                continue
            if item is None:
                self._queue.task_done()
                break
            if self._cancel_event.is_set():
                self._queue.task_done()
                continue
            op_type, event = item
            try:
                self._dispatch(op_type, event)
            except Exception as exc:
                info(f"[content_runner] error handling {op_type}: {exc}\n")
            finally:
                self._queue.task_done()

    def _dispatch(self, op_type, event):
        handler_name = self._HANDLERS.get(op_type)
        if handler_name is None:
            info(f"[content_runner] unknown op_type: {op_type}\n")
            return
        getattr(self, handler_name)(event)

    def _log_path(self, cmd, host, uri):
        return self._run_dir / content_log_name(cmd, self._phase, host, uri)

    # ------------------------------------------------------------------
    # put
    # ------------------------------------------------------------------

    def _do_put(self, event):
        event = with_put_defaults(event)
        host = int(event["host"])
        uri = event["uri"]
        infile = event["file"]
        log_path = self._log_path("cefputfile", host, uri)
        down_hosts = self._flap_state.snapshot()
        info(f"[content_runner] put h{host} uri={uri}\n")
        exit_code = run_cefputfile(
            self._runner,
            host,
            uri,
            file_path=infile,
            rate=event.get("rate"),
            block_size=event.get("block_size"),
            expiry=event["expiry"],
            cache_time=event["cache_time"],
            valid_algo=event.get("valid_algo"),
            port_num=event.get("port_num"),
            log_name=str(log_path),
            cancel_event=self._cancel_event,
        )
        self._record_put(host, uri, log_path, exit_code, down_hosts)

    def _record_put(self, host, uri, log_path, exit_code, down_hosts):
        """Record a put row; shared by the CLI and native paths."""
        verdict = detect_put_success(exit_code)
        self._sink.record_content(
            "put",
            verdict,
            host=host,
            uri=uri,
            phase=self._phase,
            out_file=None,
            log_file=str(log_path),
            exit_code=exit_code,
            down_hosts=down_hosts,
            publisher_host=host,
        )

    # ------------------------------------------------------------------
    # get
    # ------------------------------------------------------------------

    def _get_out_path(self, host, uri):
        return self._run_dir / f"{self._phase}_recvfile_h{host}_{safe_uri_label(uri)}"

    def _do_get(self, event):
        host = int(event["host"])
        uri = event["uri"]
        out_path = self._get_out_path(host, uri)
        log_path = self._log_path("cefgetfile", host, uri)
        down_hosts = self._flap_state.snapshot()
        info(f"[content_runner] get h{host} uri={uri}\n")
        exit_code = run_cefgetfile(
            self._runner,
            host,
            uri,
            str(out_path),
            owner_only=event.get("owner_only", False),
            chunk=event.get("chunk"),
            pipeline=event.get("pipeline"),
            valid_algo=event.get("valid_algo"),
            port_num=event.get("port_num"),
            sg=event.get("sg"),
            log_name=str(log_path),
            cancel_event=self._cancel_event,
        )
        self._record_get(event, out_path, log_path, exit_code, down_hosts)

    def _record_get(self, event, out_path, log_path, exit_code, down_hosts):
        """Record a get row; shared by the CLI and native paths."""
        host = int(event["host"])
        uri = event["uri"]
        verdict = detect_get_success(log_path, out_path, exit_code)
        publisher_host = event.get("publisher_host") or self._uri_publishers.get(uri)
        self._sink.record_content(
            "get",
            verdict,
            host=host,
            uri=uri,
            phase=self._phase,
            out_file=str(out_path),
            log_file=str(log_path),
            exit_code=exit_code,
            down_hosts=down_hosts,
            publisher_host=publisher_host,
        )

    # ------------------------------------------------------------------
    # get/put on the native runner
    # ------------------------------------------------------------------

    def _submit_native(self, op_type, event):
        """Send a get/put to ceforeemu-runner; its outcome records the row.

        Records keep the CLI path's shape and paths: the same out_file and
        log_file names, the same Verdict rules (see native_runner.op_log_text
        for what the log file holds), and down_hosts snapshotted when the op
        starts. For the runner that is when the request is sent, which can be
        later than now: an op waits in the client while its host is at the
        in-flight cap or another get writes its out_file.
        """
        host = int(event["host"])
        uri = event["uri"]
        cmd = "cefgetfile" if op_type == "get" else "cefputfile"
        log_path = self._log_path(cmd, host, uri)
        out_path = self._get_out_path(host, uri) if op_type == "get" else None
        # 2026-12-08 review fix: taken at submit, the snapshot missed hosts
        # that went down while the op waited in the client's queue.
        sent_down_hosts: list = []

        def mark_sent() -> None:
            sent_down_hosts.append(self._flap_state.snapshot())

        self._native_seq += 1
        op_id = f"{self._phase}-{self._native_seq}"
        request = build_request(
            op_type,
            with_put_defaults(event) if op_type == "put" else event,
            op_id=op_id,
            # conf_dir must be absolute: the runner resolves it against its
            # own cwd, and a wrong dir would reach the wrong cefnetd.
            conf_dir=os.path.abspath(f"h{host}"),
            out_file=str(out_path.resolve()) if out_path is not None else None,
        )

        def record(outcome: NativeOutcome) -> None:
            # An op that failed before it was ever sent (the runner was
            # already gone) never started; its end is the closest moment.
            down_hosts = (
                sent_down_hosts[0] if sent_down_hosts else self._flap_state.snapshot()
            )
            log_path.write_text(op_log_text(op_type, outcome), encoding="utf-8")
            if op_type == "get":
                self._record_get(event, out_path, log_path, outcome.exit_code, down_hosts)
            else:
                self._record_put(host, uri, log_path, outcome.exit_code, down_hosts)

        info(f"[content_runner] {op_type} h{host} uri={uri} -> ceforeemu-runner {op_id}\n")
        self._native.submit(
            NativeOp(
                op_id=op_id,
                host=host,
                request=request,
                on_outcome=record,
                on_send=mark_sent,
                exclusive=request.get("out_file"),
            )
        )

    # ------------------------------------------------------------------
    # pubsub_sub
    # ------------------------------------------------------------------

    def _do_pubsub_sub(self, event):
        host = int(event["host"])
        uri = event["uri"]
        sub_opts = event.get("sub_opts", {}) or {}
        if sub_opts.get("wait") is not None:
            wait_sec = float(sub_opts["wait"])
        elif uri in self._pub_lifetime_by_uri:
            wait_sec = float(self._pub_lifetime_by_uri[uri]) + 5.0
        else:
            wait_sec = 30.0
        label = safe_uri_label(uri)
        output_dir = self._run_dir / f"{self._phase}_recvdir_h{host}_{label}"
        output_dir.mkdir(parents=True, exist_ok=True)
        removed = clear_sub_output_artifacts(output_dir)
        if removed:
            info(
                f"[content_runner] cleared {removed} stale pubsub artifacts from {output_dir}\n"
            )
        log_path = self._log_path("cefsubfile", host, uri)
        down_hosts = self._flap_state.snapshot()
        started_at = time.monotonic()
        handle = start_cefsubfile(
            self._runner,
            host,
            uri,
            output_path=str(output_dir),
            pipeline=sub_opts.get("pipeline"),
            ri_valid_algo=sub_opts.get("ri_valid_algo"),
            td_valid_algo=sub_opts.get("td_valid_algo"),
            port_num=sub_opts.get("port_num"),
            log_name=str(log_path),
        )
        deadline = started_at + wait_sec
        info(
            f"[content_runner] pubsub_sub h{host} uri={uri} "
            f"wait={wait_sec:.1f}s deadline={deadline:.1f}\n"
        )
        entry = {
            "op": event,
            "handle": handle,
            "output_dir": output_dir,
            "log_path": log_path,
            "down_hosts": down_hosts,
            "deadline": deadline,
        }
        with self._pending_subs_lock:
            if uri not in self._pending_subs:
                self._pending_subs[uri] = []
            self._pending_subs[uri].append(entry)

    # ------------------------------------------------------------------
    # pubsub_pub
    # ------------------------------------------------------------------

    def _do_pubsub_pub(self, event):
        host = int(event["host"])
        uri = event["uri"]
        pub_opts = event.get("pub_opts", {}) or {}
        infile = event.get("file", "./sample-putfile")
        log_path = self._log_path("cefpubfile", host, uri)

        if self._startup_grace > 0:
            info(
                f"[content_runner] pubsub_pub grace {self._startup_grace:.1f}s h{host} uri={uri}\n"
            )
            if self._cancel_event.wait(self._startup_grace):
                return

        # Compute publisher deadline based on pending subscriber waits.
        with self._pending_subs_lock:
            sub_entries = list(self._pending_subs.pop(uri, []))
        if sub_entries:
            max_deadline = max(e["deadline"] for e in sub_entries)
            remaining_sub_wait = max(0.0, max_deadline - time.monotonic())
        else:
            remaining_sub_wait = 30.0
        lifetime_sec = float(pub_opts.get("lifetime", 3))
        pub_deadline = max(remaining_sub_wait, lifetime_sec) + 5.0

        info(
            f"[content_runner] pubsub_pub h{host} uri={uri} deadline={pub_deadline:.1f}s\n"
        )
        handle = run_cefpubfile(
            self._runner,
            host,
            uri,
            file_path=infile,
            rate=pub_opts.get("rate"),
            block_size=pub_opts.get("block_size"),
            expiry=pub_opts.get("expiry"),
            cache_time=pub_opts.get("cache_time"),
            lifetime=pub_opts.get("lifetime"),
            retry_limit=pub_opts.get("retry_limit"),
            target=pub_opts.get("target"),
            ti_valid_algo=pub_opts.get("ti_valid_algo"),
            rd_valid_algo=pub_opts.get("rd_valid_algo"),
            port_num=pub_opts.get("port_num"),
            log_name=str(log_path),
        )
        pub_result = self._runner.wait(
            handle,
            deadline=time.monotonic() + pub_deadline,
            cancel_event=self._cancel_event,
        )
        pub_exit = pub_result.returncode
        pub_timed_out = pub_result.timed_out or pub_result.cancelled
        if pub_timed_out:
            info(
                f"[WARN] content_runner: cefpubfile h{host} uri={uri} exceeded "
                f"{pub_deadline:.1f}s or was cancelled; terminated\n"
            )
        else:
            info(
                f"[content_runner] cefpubfile h{host} uri={uri} exit_code={pub_exit}\n"
            )

        # Record pub completion before waiting on subscribers
        pub_verdict = detect_pub_success(pub_exit, pub_timed_out)
        pub_down_hosts = self._flap_state.snapshot()
        self._sink.record_content(
            "pub",
            pub_verdict,
            host=host,
            uri=uri,
            phase=self._phase,
            out_file=None,
            log_file=str(log_path),
            exit_code=pub_exit,
            down_hosts=pub_down_hosts,
            publisher_host=host,
        )

        for item in sub_entries:
            result = self._runner.wait(
                item["handle"],
                deadline=item["deadline"],
                cancel_event=self._cancel_event,
            )
            artifacts = (
                sorted(item["output_dir"].glob("RNP0x*.out"))
                if item["output_dir"].is_dir()
                else []
            )
            non_empty = [p for p in artifacts if p.stat().st_size > 0]
            info(
                f"[content_runner] cefsubfile h{int(item['op']['host'])} uri={uri} "
                f"exit_code={result.returncode} artifacts={len(non_empty)}\n"
            )
            self.record_sub_result(item, result)

    # ------------------------------------------------------------------
    # ccninfo
    # ------------------------------------------------------------------

    def _do_ccninfo(self, event):
        """Execute a ccninfo query and record the result.

        EVERY-DISPATCH-ONE-RECORD contract: wrap only execution+detection in
        try/except; on exception normalize to a failure verdict and fall through
        to the SINGLE record_ccninfo call site. ResultsSink._append appends
        before invoking subscribers — a second record from an except path would
        double-record.
        """
        host = int(event["host"])
        uri = event["uri"]
        log_path = self._log_path("ccninfo", host, uri)
        down_hosts = self._flap_state.snapshot()

        # Normalize expected_route list→tuple at the event boundary so both
        # detect and record receive the correct type.
        expected_responder = event.get("expected_responder")
        raw_route = event.get("expected_route")
        expected_route = tuple(raw_route) if raw_route is not None else None

        # The .cefore_env directory is provisioned by provision_node_dirs under
        # the node's working directory — always CWD-relative, not under run_dir
        # (which holds log/artifact output).
        cefore_env_dir = os.path.abspath(f"./h{host}/.cefore_env")

        info(f"[content_runner] ccninfo h{host} uri={uri}\n")

        # Execution+detection in one try block; failure normalizes below.
        verdict: CcninfoVerdict
        reply: CcninfoReply
        try:
            cmd_result = run_ccninfo(
                self._runner,
                host,
                uri,
                log_name=str(log_path),
                cache_info=event.get("cache_info", False),
                owner_only=event.get("owner_only", False),
                hop_count=event.get("hop_count"),
                skip_hop=event.get("skip_hop"),
                valid_algo=event.get("valid_algo"),
                cancel_event=self._cancel_event,
                cefore_env_dir=cefore_env_dir,
            )
            verdict, reply = detect_ccninfo_success(
                log_path, cmd_result, expected_responder, expected_route,
            )
        except Exception as exc:
            info(f"[content_runner] ccninfo h{host} exception: {exc}\n")
            # Normalize to failure via the verdict factory so expectations
            # produce matched=False (known failure), not matched=None
            # (assertion-absent). The tri-state contract reserves None for
            # "no expectation was set."
            verdict = from_runtime_ccninfo(
                None, False, False, False, None, (),
                expected_responder, expected_route,
            )
            reply = CcninfoReply(
                reply_received=False,
                responder=None,
                result=None,
                rtt_ms=None,
                route=(),
                cache_lines=(),
            )

        # Single record call site — never duplicated by the except path.
        self._sink.record_ccninfo(
            verdict,
            reply,
            host=host,
            uri=uri,
            phase=self._phase,
            log_file=str(log_path),
            down_hosts=down_hosts,
            expected_responder=expected_responder,
            expected_route=expected_route,
        )

    def record_sub_result(self, item, result):
        """Record a cefsubfile result via the ResultsSink."""
        op = item["op"]
        host = int(op["host"])
        uri = op["uri"]
        verdict = detect_sub_success(result, item["output_dir"], item["log_path"])
        out_file = verdict.artifact_path or str(item["output_dir"])
        publisher_host = op.get("publisher_host") or self._uri_publishers.get(uri)
        self._sink.record_content(
            "sub",
            verdict,
            host=host,
            uri=uri,
            phase=self._phase,
            out_file=out_file,
            log_file=str(item["log_path"]),
            exit_code=result.returncode,
            down_hosts=item["down_hosts"],
            publisher_host=publisher_host,
        )


# Keep the runtime dispatch table locked to the EventSchema-derived content set.
# If EVENT_SCHEMA gains or loses a content operation, importing this module should
# fail loudly instead of letting scheduler/content dispatch drift apart.
assert set(ContentOperationRunner._HANDLERS) == content_event_types(), (
    "ContentOperationRunner._HANDLERS must match content_event_types() -- "
    "update _HANDLERS when EVENT_SCHEMA changes"
)
