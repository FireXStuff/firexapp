"""
The check_output/check_call/run wrappers around subprocess.
"""

import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import psutil
import pytest
from billiard.exceptions import SoftTimeLimitExceeded
from celery._state import pop_current_task, push_current_task

from firexapp import firex_subprocess
from firexapp.engine.default_celery_config import FxEnvVars
from firexapp.events.model import EXTERNAL_COMMANDS_KEY
from firexapp.firex_subprocess import CommandFailed, ProcStats
from firexkit.firex_exceptions import FireXInactivityTimeoutExpired
from firexkit.testing import ut_celery_app

TEST_TEXT = "This is a good test"
ECHO_TEST_TEXT = f"/bin/echo {TEST_TEXT}"


@pytest.fixture
def output_file(tmp_path) -> Path:
    """A path for a runner's output file, which the runner is expected to create.

    Deliberately per-test: copy_file_path is a no-op when the destination
    already exists, so a path shared with another test is a path that silently
    stops being written.
    """
    return tmp_path / "runner_output.txt"


def _first_line(path: Path) -> str:
    return path.read_text().splitlines()[0].strip()


def _append_to_file_cmd(path: Path, iterations: int = 2) -> str:
    """A command that appends to 'path' once a second, writing nothing to stdout."""
    return (
        f'bash -c "for v in {{1..{iterations}}};'
        f"do echo '{TEST_TEXT}' >> {path};sleep 1;done\""
    )


class TestCheckOutput:
    def test_output_is_returned_and_copied(self, output_file):
        returned = firex_subprocess.check_output(
            ECHO_TEST_TEXT, copy_file_path=output_file
        )
        assert returned.strip() == TEST_TEXT
        assert _first_line(output_file) == TEST_TEXT

    def test_a_failing_command_raises_with_stdout(self):
        with pytest.raises(CommandFailed) as exc_info:
            firex_subprocess.check_output("exit 1", shell=True)
        assert exc_info.value.stdout is not None

    def test_a_timeout_raises_with_stdout(self):
        with pytest.raises(subprocess.TimeoutExpired) as exc_info:
            firex_subprocess.check_output("cat", timeout=1)
        assert exc_info.value.stdout is not None

    def test_an_inactivity_timeout_raises_with_stdout(self):
        with pytest.raises(FireXInactivityTimeoutExpired) as exc_info:
            firex_subprocess.check_output("cat", inactivity_timeout=1)
        assert exc_info.value.stdout is not None


@pytest.mark.parametrize(
    "ignore_sigterm,logging_fails",
    [(False, False), (True, False), (True, True)],
)
def test_external_cancellation_stops_writers_before_stage_cleanup(
    tmp_path, monkeypatch, ignore_sigterm, logging_fails
):
    _assert_external_cancellation_stops_writers(
        tmp_path, monkeypatch, ignore_sigterm, logging_fails
    )


@pytest.fixture
def running_stdout_task(tmp_path, monkeypatch):
    logs_dir = tmp_path / "run_logs"
    logs_dir.mkdir()
    capture_dir = tmp_path / "temporary_captures"
    capture_dir.mkdir()
    monkeypatch.setattr(firex_subprocess.tempfile, "tempdir", str(capture_dir))
    events = []

    with ut_celery_app(
        "stdout-copy-regression",
        fx_env=FxEnvVars.create_no_task_exec_fx_env(logs_dir=str(logs_dir)),
        fx_expect_tasks=False,
    ) as app:

        @app.task(name="subprocess_tests.cancelled_writer")
        def cancelled_writer():
            pass

        # Exercise a real FireX task context without sending events to a broker.
        monkeypatch.setattr(cancelled_writer, "send_firex_event_raw", events.append)
        push_current_task(cancelled_writer)
        try:
            yield cancelled_writer, logs_dir, events
        finally:
            pop_current_task()


@pytest.mark.parametrize(
    "ignore_sigterm,logging_fails",
    [(False, False), (True, False), (True, True)],
)
def test_external_cancellation_archives_temp_stdout(
    tmp_path, monkeypatch, running_stdout_task, ignore_sigterm, logging_fails
):
    """Preserve timeout diagnostics even though command cleanup leaves no orphans."""
    task, logs_dir, events = running_stdout_task
    _assert_external_cancellation_stops_writers(
        tmp_path, monkeypatch, ignore_sigterm, logging_fails
    )
    started_commands = [
        command
        for event in events
        for command in event.get(EXTERNAL_COMMANDS_KEY, {}).values()
        if "cmd" in command and "output_file" in command
    ]
    assert len(started_commands) == 1
    capture_name = Path(started_commands[0]["output_file"]).name
    archived_stdout = logs_dir / f"{task.name}_{capture_name}"
    assert archived_stdout.is_file(), (
        f"Interrupted command stdout was not archived to {archived_stdout}"
    )
    assert "partial stdout before cancellation" in archived_stdout.read_text()
    assert any(
        command.get("output_file") == str(archived_stdout)
        for event in events
        for command in event.get(EXTERNAL_COMMANDS_KEY, {}).values()
    ), "Flame must point to the archived output rather than the temporary capture"


@pytest.mark.parametrize("output_mode", ["temporary", "file", "copy_file_path"])
def test_successful_commands_do_not_create_automatic_archives(
    running_stdout_task, output_mode
):
    _, logs_dir, _ = running_stdout_task
    output_file = logs_dir / "requested_stdout.txt"
    options = {} if output_mode == "temporary" else {output_mode: output_file}

    assert firex_subprocess.check_output(ECHO_TEST_TEXT, **options).strip() == TEST_TEXT
    if output_mode == "temporary":
        assert list(logs_dir.iterdir()) == []
    else:
        assert list(logs_dir.iterdir()) == [output_file]
        assert _first_line(output_file) == TEST_TEXT


@pytest.mark.parametrize("output_mode", ["file", "copy_file_path"])
def test_external_cancellation_keeps_explicit_output_paths(
    tmp_path, monkeypatch, running_stdout_task, output_mode
):
    _, logs_dir, _ = running_stdout_task
    output_file = logs_dir / "requested_stdout.txt"
    _assert_external_cancellation_stops_writers(
        tmp_path, monkeypatch, True, False, **{output_mode: output_file}
    )
    assert list(logs_dir.iterdir()) == [output_file]
    assert "partial stdout before cancellation" in output_file.read_text()


def test_archive_failure_does_not_mask_cancellation(
    tmp_path, monkeypatch, running_stdout_task
):
    _, logs_dir, _ = running_stdout_task
    attempted_copies = []

    def fail_copy(source, destination):
        attempted_copies.append((source, destination))
        raise OSError("Archive destination unavailable")

    monkeypatch.setattr(firex_subprocess.shutil, "copyfile", fail_copy)
    # The helper also verifies exception identity and that both writers stopped.
    _assert_external_cancellation_stops_writers(tmp_path, monkeypatch, True, True)
    assert len(attempted_copies) == 1
    assert list(logs_dir.iterdir()) == []


def _assert_external_cancellation_stops_writers(
    tmp_path, monkeypatch, ignore_sigterm, logging_fails, **runner_kwargs
):
    writer_code = """
import os
import signal
import sys
import time
from pathlib import Path

stage = Path(sys.argv[1])
if sys.argv[2] == '1':
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
with (stage / 'writes').open('a') as output:
    output.write('started\\n')
    output.flush()
    print('partial stdout before cancellation', flush=True)
    (stage / 'writer.pid').write_text(f'{os.getpid()} {os.getppid()}')
    while True:
        output.write('writing\\n')
        output.flush()
        time.sleep(0.01)
"""
    parent_code = (
        "import subprocess, sys; "
        "subprocess.run([sys.executable, '-c', sys.argv[1], sys.argv[2], sys.argv[3]], check=True)"
    )
    cancellation = SoftTimeLimitExceeded("external cancellation")
    stop = threading.Event()
    pids = []

    def interrupt(_signum, _frame):
        raise cancellation

    def cancel_after_writer_starts(stage):
        deadline = time.monotonic() + 5
        while not stop.wait(0.01) and time.monotonic() < deadline:
            try:
                started_pids = (stage / "writer.pid").read_text().split()
            except FileNotFoundError:
                continue
            if len(started_pids) == 2:
                pids.extend(map(int, started_pids))
                os.kill(os.getpid(), signal.SIGUSR1)
                return

    if logging_fails:

        def fail_logging(*_args, **_kwargs):
            raise RuntimeError("logging failed during cancellation")

        monkeypatch.setattr(firex_subprocess, "send_flame_subprocess_end", fail_logging)
        monkeypatch.setattr(firex_subprocess.logger, "exception", fail_logging)

    previous_handler = signal.signal(signal.SIGUSR1, interrupt)
    with TemporaryDirectory(dir=tmp_path) as temporary_stage:
        stage = Path(temporary_stage)
        canceller = threading.Thread(target=cancel_after_writer_starts, args=(stage,))
        canceller.start()
        started = time.monotonic()
        try:
            with pytest.raises(SoftTimeLimitExceeded) as raised:
                firex_subprocess.check_output(
                    [
                        sys.executable,
                        "-c",
                        parent_code,
                        writer_code,
                        str(stage),
                        str(int(ignore_sigterm)),
                    ],
                    timeout=10,
                    **runner_kwargs,
                )
            assert raised.value is cancellation
            assert time.monotonic() - started < 12
            assert len(pids) == 2
            for pid in pids:
                try:
                    process = psutil.Process(pid)
                    assert (
                        not process.is_running()
                        or process.status() == psutil.STATUS_ZOMBIE
                    )
                except psutil.NoSuchProcess:
                    pass
            written = (stage / "writes").read_text()
            time.sleep(0.05)
            assert (stage / "writes").read_text() == written
        finally:
            stop.set()
            canceller.join(timeout=2)
            signal.signal(signal.SIGUSR1, previous_handler)
            # Also clean up when exercising a regressed implementation.
            for pid in pids:
                try:
                    psutil.Process(pid).kill()
                except psutil.NoSuchProcess:
                    pass
    assert not stage.exists()


class TestCheckCall:
    def test_it_returns_nothing_and_writes_no_file(self, output_file):
        assert firex_subprocess.check_call(ECHO_TEST_TEXT) is None
        assert not output_file.exists()

    def test_output_is_written_to_the_given_file(self, output_file):
        assert firex_subprocess.check_call(ECHO_TEST_TEXT, file=output_file) is None
        assert _first_line(output_file) == TEST_TEXT

    def test_a_failing_command_raises_without_stdout(self):
        with pytest.raises(CommandFailed) as exc_info:
            firex_subprocess.check_call("exit 1", shell=True)
        assert exc_info.value.stdout is None

    def test_an_inactivity_timeout_raises_without_stdout(self):
        with pytest.raises(FireXInactivityTimeoutExpired) as exc_info:
            firex_subprocess.check_call("cat", inactivity_timeout=1)
        assert exc_info.value.stdout is None


class TestRun:
    def test_it_returns_a_completed_process(self, output_file):
        result = firex_subprocess.run(ECHO_TEST_TEXT)
        assert isinstance(result, subprocess.CompletedProcess)
        assert result.stdout is not None
        assert not output_file.exists()

    def test_captured_output_is_returned_and_copied(self, output_file):
        result = firex_subprocess.run(
            ECHO_TEST_TEXT,
            capture_output=True,
            copy_file_path=output_file,
        )
        assert isinstance(result, subprocess.CompletedProcess)
        assert result.stdout.strip() == TEST_TEXT
        assert _first_line(output_file) == TEST_TEXT

    def test_a_failing_command_does_not_raise_by_default(self):
        result = firex_subprocess.run("exit 1", shell=True, capture_output=True)
        assert result.stderr is not None

    def test_check_raises_on_a_failing_command(self):
        with pytest.raises(CommandFailed) as exc_info:
            firex_subprocess.run("exit 1", shell=True, capture_output=True, check=True)
        assert exc_info.value.stdout is not None

    def test_an_inactivity_timeout_without_capture_raises_without_stdout(self):
        with pytest.raises(FireXInactivityTimeoutExpired) as exc_info:
            firex_subprocess.run("cat", inactivity_timeout=1, capture_output=False)
        assert exc_info.value.stdout is None


class TestFirexPythonPathRemoval:
    """firex's own PYTHONPATH is kept out of the command's environment."""

    @staticmethod
    def _echoed_pythonpath(**kwargs) -> str:
        return firex_subprocess.check_output(
            "/bin/echo $PYTHONPATH", shell=True, **kwargs
        ).strip()

    def test_the_firex_pythonpath_is_not_passed_on(self, monkeypatch):
        monkeypatch.setenv("PYTHONPATH", "firex_path")
        assert self._echoed_pythonpath() == ""

    def test_removal_can_be_turned_off(self, monkeypatch):
        monkeypatch.setenv("PYTHONPATH", "firex_path")
        echoed = self._echoed_pythonpath(
            remove_firex_pythonpath=False,
            env={"PYTHONPATH": "some value"},
        )
        assert echoed == "some value"

    @pytest.mark.parametrize(
        "user_paths",
        ["some_path", "some_path:some_path2"],
        ids=["one_path", "several_paths"],
    )
    def test_only_the_users_own_paths_survive(self, monkeypatch, user_paths):
        monkeypatch.setenv("PYTHONPATH", "start_path")
        echoed = self._echoed_pythonpath(env={"PYTHONPATH": f"start_path:{user_paths}"})
        assert echoed == user_paths

    def test_an_env_without_pythonpath_is_used_as_is(self, monkeypatch):
        monkeypatch.setenv("PYTHONPATH", "start_path")
        env = os.environ.copy()
        env.pop("PYTHONPATH")
        assert self._echoed_pythonpath(env=env) == ""

    def test_an_empty_pythonpath_stays_empty(self, monkeypatch):
        monkeypatch.setenv("PYTHONPATH", "start_path")
        env = os.environ.copy() | {"PYTHONPATH": ""}
        assert self._echoed_pythonpath(env=env) == ""


class TestActivityMonitoring:
    """A command silent on stdout is still alive if it writes a monitored file."""

    def test_writing_a_monitored_file_staves_off_the_inactivity_timeout(self, tmp_path):
        monitored_file = tmp_path / "monitored.txt"
        monitored_file.touch()

        returned = firex_subprocess.check_output(
            _append_to_file_cmd(monitored_file),
            inactivity_timeout=1,
            monitor_activity_files=["./*"],
            cwd=str(tmp_path),
        )

        assert returned == ""
        assert _first_line(monitored_file) == TEST_TEXT

    def test_writing_an_unmonitored_file_does_not(self, tmp_path):
        unmonitored_file = tmp_path / "unmonitored.txt"
        unmonitored_file.touch()

        with pytest.raises(FireXInactivityTimeoutExpired) as exc_info:
            firex_subprocess.check_output(
                _append_to_file_cmd(unmonitored_file),
                inactivity_timeout=1,
            )

        assert exc_info.value.stdout is not None


class TestProcStats:
    # Caution: very long-running test!
    def test_stats(self):
        stats = ProcStats()
        num_cpu = os.cpu_count()

        cmd = "seq {num_procs:d} | xargs -P0 -n1 timeout {timeout} md5sum /dev/zero"

        # Test with 50% of cpu
        if num_cpu != 1:
            num_procs = round(num_cpu / 2)
            firex_subprocess.run(
                cmd.format(num_procs=num_procs, timeout=5),
                shell=True,
                proc_stats=stats,
                timeout=10,
            )
            expected = 100 * num_procs / num_cpu
            assert expected - 15 < stats.cpu_percent_used < expected + 15, (
                f"Expected {expected}% CPU but got {stats.cpu_percent_used}"
            )
            assert stats.mem_mb_used != 0.0
            assert stats.mem_mb_high_wm != 0.0

        # 100% CPU
        num_procs = num_cpu
        firex_subprocess.run(
            cmd.format(num_procs=num_procs, timeout=5),
            shell=True,
            proc_stats=stats,
            timeout=10,
        )
        expected = 100
        assert expected - 25 < stats.cpu_percent_used < expected + 25, (
            f"Expected {expected}% CPU but got {stats.cpu_percent_used}"
        )
        assert stats.mem_mb_used != 0
        assert stats.mem_mb_high_wm != 0

        # 200% CPU
        # deliberately in the same test: the memory expectations below are
        # relative to what the 100% CPU run above measured.
        mem_expected = stats.mem_mb_used * 2
        mem_hw_expected = stats.mem_mb_high_wm * 2
        num_procs = num_cpu * 2
        # Need double time to let procs start / finnish
        firex_subprocess.run(
            cmd.format(num_procs=num_procs, timeout=10),
            shell=True,
            proc_stats=stats,
            timeout=20,
        )
        expected = 100  # CPU cannot go above 100%
        assert expected - 25 < stats.cpu_percent_used < expected + 25, (
            f"Expected {expected}% CPU but got {stats.cpu_percent_used}"
        )
        # Loose check due to experience
        assert mem_expected * 0.50 <= stats.mem_mb_used < mem_expected * 1.30, (
            f"Expected {mem_expected} MB memory but got {stats.mem_mb_used}"
        )
        assert (
            mem_hw_expected * 0.50 <= stats.mem_mb_high_wm < mem_hw_expected * 1.30
        ), f"Expected {mem_hw_expected} MB max memory but got {stats.mem_mb_high_wm}"

        # zero running time
        firex_subprocess.run("/bin/echo hello", proc_stats=stats, timeout=10)
        assert stats.elapsed_time == 0
        assert stats.cpu_percent_used == 0
        assert stats.mem_mb_used == 0
        assert stats.mem_mb_high_wm == 0
        assert stats.num_cpu != 0
