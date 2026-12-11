"""Generated MN5 job scripts stop at the first failing command (fail_fast=True, default)."""
import os
import subprocess

from bsc_calculations import mn5

FAIL = "false\ntouch after_failure\n"
OK = "true\ntouch done\n"
PIPE = "false | cat\ntouch after_pipe\n"


def _run(script, task=None):
    env = dict(os.environ)
    if task is not None:
        env["SLURM_ARRAY_TASK_ID"] = str(task)
    return subprocess.run(["bash", script], env=env).returncode


def test_singlejob_stops_on_failure(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.singleJob(FAIL, script_name="f.sh", job_name="t", partition="gp_debug", time=(0, 5))
    assert _run("f.sh") != 0 and not os.path.exists("after_failure")


def test_singlejob_pipefail(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.singleJob(PIPE, script_name="p.sh", job_name="t", partition="gp_debug", time=(0, 5))
    assert _run("p.sh") != 0 and not os.path.exists("after_pipe")


def test_singlejob_success_exits_zero(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.singleJob(OK, script_name="o.sh", job_name="t", partition="gp_debug", time=(0, 5))
    assert _run("o.sh") == 0 and os.path.exists("done")


def test_singlejob_opt_out_keeps_old_behaviour(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.singleJob(FAIL, script_name="n.sh", job_name="t", partition="gp_debug", time=(0, 5),
                  fail_fast=False)
    assert _run("n.sh") == 0 and os.path.exists("after_failure")
    assert "set -e" not in open("n.sh").read()


def test_jobarrays_stop_only_the_failing_task(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.jobArrays([FAIL, OK], script_name="a.sh", job_name="t", partition="gp_debug",
                  time=(0, 5), cpus_per_task=1)
    assert _run("a.sh", 1) != 0 and not os.path.exists("after_failure")
    assert _run("a.sh", 2) == 0 and os.path.exists("done")


def test_errexit_set_after_environment_setup(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mn5.singleJob(OK, script_name="e.sh", job_name="t", partition="gp_debug", time=(0, 5),
                  modules=["anaconda"], conda_env="/x/env", conda_eval_bash=True)
    lines = open("e.sh").read().splitlines()
    on, off = lines.index("set -eo pipefail"), lines.index("set +eo pipefail")
    assert max(i for i, l in enumerate(lines) if l.startswith(("module load", "source activate", "eval "))) < on
    assert off < lines.index("conda deactivate ")
