"""Tests for mn5.jobArrays program= dispatch.

Each new MN5 program preset must:
  - be in the available_programs list
  - emit the right modules + exports + conda env when used with
    jobArrays(program=...)
  - stay on the requested CPU partition (or auto-route to acc for GPU codes)
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), os.pardir))
from bsc_calculations import mn5


def _read_script(script_path):
    with open(script_path) as fh:
        return fh.read()


def test_program_registry_lists_chemshell():
    """available_programs in mn5.py should include chemshell."""
    import inspect
    src = inspect.getsource(mn5.jobArrays)
    assert '"chemshell"' in src


def test_chemshell_preset_cpu(tmp_path, monkeypatch):
    """program='chemshell' loads the MN5 GPP ChemShell stack (Intel openmpi/4.1.5
    + orca/5.0.3, via `module unload impi` not purge), activates the
    chemshell_qmmm conda env, extends PATH with the chemsh.x launcher + ORCA +
    DL_POLY, emits the env-strip ORCA wrapper (ORCA_EXE) that lets parallel ORCA
    run under ChemShell, and stays on the requested CPU partition."""
    monkeypatch.chdir(tmp_path)
    script_path = tmp_path / "run.sh"
    mn5.jobArrays(
        jobs=["chemshell_run system.py > chemsh.log 2>&1"],
        script_name=str(script_path),
        job_name="chemsh_job",
        partition="gp_bscls",
        ntasks=8,
        cpus_per_task=4,
        time=12,
        program="chemshell",
    )
    text = _read_script(script_path)
    for marker in (
        "module unload impi",
        "module load openmpi/4.1.5\n",   # Intel build ORCA's orca_gtoint_mpi needs
        "module load orca/5.0.3",
        "source activate /gpfs/projects/bsc72/mfloor/conda_envs/chemshell_qmmm",
        "ORCA_BIN=/apps/GPP/ORCA/5.0.3/OPENMPI/orca",
        "LD_LIBRARY_PATH=/apps/GPP/ORCA/5.0.3/OPENMPI:${LD_LIBRARY_PATH}",
        "CHEMSH_ROOT=/gpfs/projects/bsc72/mfloor/chemsh-py-25.0.5",
        "CHEMSH_ARCH=gnu",
        # env-strip ORCA wrapper (fixes parallel orca_gtoint_mpi under ChemShell),
        # per-job dir so concurrent jobs from one submit dir don't race the wrapper
        'ORCAWRAP_DIR="$SLURM_SUBMIT_DIR/_orcawrap_${SLURM_JOB_ID}"',
        'mkdir -p "$ORCAWRAP_DIR"',
        "OMPI_|PMIX_|PMI_|HYDRA_|I_MPI_",
        'export ORCA_EXE="$ORCAWRAP_DIR/orca"',
        "/gpfs/projects/bsc72/mfloor/chemsh-py-25.0.5/bin/gnu",
        "/apps/GPP/ORCA/5.0.3/OPENMPI",
        "/gpfs/projects/bsc72/mfloor/dl-poly/build/bin",
        "chemshell_run() {",
        "if [ -f _dl_poly.inp ] && [ ! -f CONTROL ]; then",
        'chemsh "$driver"',
    ):
        assert marker in text, f"missing {marker!r}"
    # the superseded approach must be gone
    assert "module purge" not in text
    assert "openmpi/4.1.5-gcc" not in text
    assert "OMPI_MCA_rmaps_base_oversubscribe" not in text
    # CPU code: must NOT be re-routed to a GPU (acc) partition.
    assert "--qos=gp_bscls" in text
    assert "acc_bscls" not in text


def test_program_registry_lists_q6():
    """available_programs in mn5.py should include Q6."""
    import inspect
    src = inspect.getsource(mn5.jobArrays)
    assert '"Q6"' in src


def test_q6_preset_cpu(tmp_path, monkeypatch):
    """program='Q6' loads openmpi/4.1.5-gcc (runtime for Qdyn6p), puts the MN5
    shared Q6 bin on PATH, sources the qtools init script, and stays on the
    requested CPU partition. Guards against the old broken preset that pointed at
    a nonexistent 'q6' module and another user's home."""
    monkeypatch.chdir(tmp_path)
    script_path = tmp_path / "run.sh"
    mn5.jobArrays(
        jobs=["Qdyn6 relax_001.inp > relax_001.log"],
        script_name=str(script_path),
        job_name="q6_job",
        partition="gp_bscls",
        ntasks=1,
        cpus_per_task=20,
        time=12,
        program="Q6",
    )
    text = _read_script(script_path)
    for marker in (
        "module load openmpi/4.1.5-gcc",
        "/gpfs/projects/bsc72/Programs/Q6/bin",
        "source /gpfs/projects/bsc72/Programs/qtools/qtools_init.sh",
    ):
        assert marker in text, f"missing {marker!r}"
    # the old broken preset must be gone
    assert "bsc072181" not in text
    assert "module load q6" not in text
    # CPU code: stays on the requested CPU partition.
    assert "--qos=gp_bscls" in text
    assert "acc_bscls" not in text


def test_program_registry_lists_orca():
    """available_programs in mn5.py should include orca."""
    import inspect
    src = inspect.getsource(mn5.jobArrays)
    assert '"orca"' in src


def test_orca_preset_native_parallel(tmp_path, monkeypatch):
    """program='orca' loads the MN5 GPP ORCA-native parallel stack: unload
    impi (NOT purge), plain openmpi/4.1.5 (NOT -gcc), orca/5.0.3, the
    OPENMPI bindir on PATH, and the ORCA_BIN / LD_LIBRARY_PATH exports.
    Stays on the requested CPU partition."""
    monkeypatch.chdir(tmp_path)
    script_path = tmp_path / "run.sh"
    mn5.jobArrays(
        jobs=["orca_mm -convff -AMBER system.prmtop && ${ORCA_BIN} system.inp > system.out"],
        script_name=str(script_path),
        job_name="orca_job",
        partition="gp_bscls",
        ntasks=8,
        cpus_per_task=4,
        time=12,
        program="orca",
    )
    text = _read_script(script_path)
    for marker in (
        "module unload impi",
        "module load openmpi/4.1.5\n",
        "module load orca/5.0.3",
        "ORCA_BIN=/apps/GPP/ORCA/5.0.3/OPENMPI/orca",
        "LD_LIBRARY_PATH=/apps/GPP/ORCA/5.0.3/OPENMPI:${LD_LIBRARY_PATH}",
        "/apps/GPP/ORCA/5.0.3/OPENMPI",
    ):
        assert marker in text, f"missing {marker!r}"
    # native path: NOT the ChemShell-gcc OpenMPI, NOT a full module purge.
    assert "openmpi/4.1.5-gcc" not in text
    assert "module purge" not in text
    # CPU code: must stay on the requested gp partition.
    assert "--qos=gp_bscls" in text
    assert "acc_bscls" not in text


# ---------------------------------------------------------------------------
# nodes= kwarg  ->  #SBATCH --nodes=N  (single-node QM/MM, etc.)
# ---------------------------------------------------------------------------
import pytest


def test_jobarrays_nodes_emits_sbatch_line(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    sp = tmp_path / "run.sh"
    mn5.jobArrays(jobs=["echo hi"], script_name=str(sp), job_name="j",
                  partition="gp_bscls", ntasks=16, cpus_per_task=4, time=48, nodes=1)
    text = _read_script(sp)
    assert "#SBATCH --nodes=1\n" in text


def test_jobarrays_nodes_default_omitted(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    sp = tmp_path / "run.sh"
    mn5.jobArrays(jobs=["echo hi"], script_name=str(sp), job_name="j",
                  partition="gp_bscls", ntasks=1, cpus_per_task=1, time=1)
    assert "--nodes" not in _read_script(sp)          # backward-compatible default


def test_singlejob_nodes_emits_sbatch_line(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    sp = tmp_path / "run.sh"
    mn5.singleJob(job="echo hi", script_name=str(sp), job_name="j",
                  partition="gp_bscls", ntasks=16, cpus_per_task=4, time=(48, 0), nodes=1)
    assert "#SBATCH --nodes=1\n" in _read_script(sp)


def test_jobarrays_nodes_rejects_bad_value(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    sp = tmp_path / "run.sh"
    for bad in (0, -1, 2.5, "1", True):
        with pytest.raises(ValueError):
            mn5.jobArrays(jobs=["echo hi"], script_name=str(sp), job_name="j",
                          partition="gp_bscls", ntasks=1, cpus_per_task=1, time=1, nodes=bad)


# ---------------------------------------------------------------------------
# evbopenmm program preset + mps= (NVIDIA MPS GPU packing)
# ---------------------------------------------------------------------------


def test_program_registry_lists_evbopenmm():
    import inspect
    assert '"evbopenmm"' in inspect.getsource(mn5.jobArrays)


def test_evbopenmm_preset(tmp_path, monkeypatch):
    """program='evbopenmm' loads cuda/12.8 + the openmm_cuda conda env (the validated
    EVBOpenMM runtime); PYTHONPATH to the checkout stays caller-supplied."""
    monkeypatch.chdir(tmp_path)
    sp = tmp_path / "run.sh"
    mn5.jobArrays(jobs=["python3 run_kex2_fep.py > fep.log"], script_name=str(sp),
                  job_name="evb", partition="acc_bscls", gpus=1, time=36,
                  program="evbopenmm", pythonpath=["/gpfs/scratch/bsc72/mfloor/EVBOpenMM/src"])
    text = _read_script(sp)
    assert "module load cuda/12.8" in text
    assert "source activate /gpfs/projects/bsc72/conda_envs/openmm_cuda" in text
    assert "export PYTHONPATH=$PYTHONPATH:/gpfs/scratch/bsc72/mfloor/EVBOpenMM/src" in text


def test_mps_packing_emits_daemon_and_concurrent_launch(tmp_path, monkeypatch):
    """mps=4 packs 4 jobs concurrently on ONE GPU under the NVIDIA MPS daemon: one array
    task per group of 4, private per-task pipe/log dirs, OMP split, every command
    backgrounded, a wait barrier, and daemon shutdown."""
    monkeypatch.chdir(tmp_path)
    sp = tmp_path / "run.sh"
    jobs = [f"python3 run.py --w {i}" for i in range(8)]
    mn5.jobArrays(jobs=jobs, script_name=str(sp), job_name="mps",
                  partition="acc_bscls", gpus=1, time=36, program="evbopenmm", mps=4)
    text = _read_script(sp)
    assert "#SBATCH --gres gpu:1" in text
    assert "#SBATCH --array=1-2" in text                          # 8 jobs / mps 4 = 2 groups
    for marker in (
        "export CUDA_MPS_PIPE_DIRECTORY=/tmp/nvidia-mps-$SLURM_JOB_ID-$SLURM_ARRAY_TASK_ID",
        "nvidia-cuda-mps-control -d",
        "export OMP_NUM_THREADS=$(( SLURM_CPUS_PER_TASK / 4",
        "echo quit | nvidia-cuda-mps-control",
    ):
        assert marker in text, f"missing {marker!r}"
    assert text.count("nvidia-cuda-mps-control -d") == 2          # one daemon per group
    assert text.count(" & mps_pids+=($!)\n") == 8                # every job backgrounded, PID kept (fail_fast)


def test_mps_guards(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    sp = tmp_path / "run.sh"
    jobs = ["a", "b", "c", "d"]
    with pytest.raises(ValueError):                              # mutually exclusive with grouping
        mn5.jobArrays(jobs=jobs, script_name=str(sp), job_name="j",
                      partition="acc_bscls", gpus=1, time=1, mps=2, group_jobs_by=2)
    with pytest.raises(ValueError):                              # must share ONE GPU
        mn5.jobArrays(jobs=jobs, script_name=str(sp), job_name="j",
                      partition="acc_bscls", gpus=2, time=1, mps=2)
    for bad in (0, -1, 2.5, True):
        with pytest.raises(ValueError):
            mn5.jobArrays(jobs=jobs, script_name=str(sp), job_name="j",
                          partition="acc_bscls", gpus=1, time=1, mps=bad)


def test_mps_none_is_unchanged(tmp_path, monkeypatch):
    """mps=None (default) -> a normal array, no MPS daemon (backward compatible)."""
    monkeypatch.chdir(tmp_path)
    sp = tmp_path / "run.sh"
    mn5.jobArrays(jobs=["a", "b"], script_name=str(sp), job_name="j",
                  partition="acc_bscls", gpus=1, time=1)
    text = _read_script(sp)
    assert "nvidia-cuda-mps" not in text
    assert "#SBATCH --array=1-2" in text


# --- BioEmu 2 (official Microsoft `bioemu2` package), distinct from the v1 `bioemu` preset ---

def _bioemu2_script(tmp_path, **kwargs):
    script = tmp_path / "bioemu2.sh"
    opts = dict(script_name=str(script), job_name="b2", partition="acc_debug", gpus=1,
                cpus_per_task=20, program="bioemu2")
    opts.update(kwargs)
    mn5.jobArrays(["bash -- /some/job/run.sh\n"], **opts)
    return _read_script(script)


def test_program_registry_lists_bioemu2():
    import inspect
    assert '"bioemu2"' in inspect.getsource(mn5.jobArrays)


def test_bioemu2_preset_modules_and_order(tmp_path):
    """Minimum verified MN5 module set, in dependency order beneath python/3.12.1."""
    text = _bioemu2_script(tmp_path)
    for module in ("intel", "mkl", "python/3.12.1"):
        assert f"module load {module}\n" in text
    assert text.index("module load intel") < text.index("module load python/3.12.1")
    assert text.index("module load mkl") < text.index("module load python/3.12.1")


def test_bioemu2_preset_unsets_python_env(tmp_path):
    """PYTHONHOME/PYTHONPATH from the python module shadow an isolated venv; they must be cleared."""
    text = _bioemu2_script(tmp_path)
    assert "unset PYTHONHOME PYTHONPATH" in text
    assert text.index("module load python/3.12.1") < text.index("unset PYTHONHOME PYTHONPATH")


def test_bioemu2_preset_is_not_the_v1_preset(tmp_path):
    """The v1 presets activate the shared Conda env; BioEmu 2 must not, and must not load anaconda."""
    text = _bioemu2_script(tmp_path)
    assert "conda_envs/bioemu2" not in text
    assert "source activate" not in text
    assert "module load anaconda" not in text
    assert "COLABFOLD_DIR" not in text

    v1 = tmp_path / "v1.sh"
    mn5.jobArrays(["x\n"], script_name=str(v1), job_name="v1", partition="acc_debug", gpus=1,
                  cpus_per_task=20, program="bioemu")
    v1_text = _read_script(v1)
    # Assert the v1 preset's *shape*, not a specific env path: that path has moved once already
    # (conda_envs/bioemu2 -> conda_envs/bioemu in the validated MSA-mode launcher fix) and the
    # distinction being tested is that v1 activates a shared Conda env with its own colabfold and
    # offline HuggingFace cache, while BioEmu 2 activates nothing and cleans the site Python env.
    assert "source activate " in v1_text
    assert "HF_HUB_OFFLINE=1" in v1_text          # v1 uses the shared offline HuggingFace cache
    assert "localcolabfold" in v1_text            # and its own bundled colabfold on PATH
    assert "unset PYTHONHOME PYTHONPATH" not in v1_text


def test_bioemu2_preset_bakes_in_no_paths(tmp_path):
    """No project, personal, checkpoint or cache path belongs in a shared preset."""
    text = _bioemu2_script(tmp_path)
    for forbidden in ("ppCat", "bsc072523", "checkpoint.ckpt", "BIOEMU2_MSA_CACHE",
                      "BIOEMU2_EMBEDS_CACHE", "/home/martin"):
        assert forbidden not in text, forbidden


def test_bioemu2_preset_slurm_directives(tmp_path):
    text = _bioemu2_script(tmp_path)
    assert "#SBATCH --qos=acc_debug\n" in text
    assert "#SBATCH --gres gpu:1\n" in text
    assert "#SBATCH --cpus-per-task 20\n" in text


def test_bioemu2_preset_routes_cpu_partition_to_acc(tmp_path):
    """GPU codes auto-route gp_* to acc_*, as the other GPU presets do."""
    assert "#SBATCH --qos=acc_bscls\n" in _bioemu2_script(tmp_path, partition="gp_bscls")
    assert "#SBATCH --qos=acc_debug\n" in _bioemu2_script(tmp_path, partition="gp_debug")


def test_bioemu2_preset_rejects_zero_gpus(tmp_path):
    import pytest
    with pytest.raises(ValueError, match="gpus"):
        _bioemu2_script(tmp_path, gpus=0)


def test_bioemu2_preset_retains_caller_modules_and_extras(tmp_path):
    """Caller composition is preserved, not replaced."""
    text = _bioemu2_script(tmp_path, modules=["cuda/12.6"], extras=["export FOO=bar"])
    assert "module load cuda/12.6\n" in text
    assert "module load python/3.12.1\n" in text
    assert "export FOO=bar" in text
    assert "unset PYTHONHOME PYTHONPATH" in text


def test_bioemu2_script_is_valid_shell_and_carries_the_command(tmp_path):
    """A command as prepare_proteins.sequenceModels.setUpBioEmu2 emits it must survive to the script."""
    import subprocess
    script = tmp_path / "b2.sh"
    command = ("bash -- '/CLUSTER/JOBS/lat1/run.sh'\n")
    mn5.jobArrays([command], script_name=str(script), job_name="lat1_b2",
                  partition="acc_debug", gpus=1, cpus_per_task=20, program="bioemu2")
    text = _read_script(script)
    assert "bash -- '/CLUSTER/JOBS/lat1/run.sh'" in text
    assert subprocess.run(["bash", "-n", str(script)]).returncode == 0


def test_bioemu2_cleanup_precedes_caller_composition(tmp_path):
    """The unset must sit between module loads and everything the caller supplies.

    jobArrays writes extras LAST, after sources, exports and pythonpath. Emitting the cleanup there
    would clear a caller's PYTHONPATH and leave earlier activation steps exposed to the site overrides.
    """
    script = tmp_path / "order.sh"
    mn5.jobArrays(
        ["bash -- /job/run.sh\n"], script_name=str(script), job_name="ord",
        partition="acc_debug", gpus=1, cpus_per_task=20, program="bioemu2",
        sources=["/CLUSTER/ENV/site.sh"], exports=["FOO=bar"],
        pythonpath=["/CLUSTER/LIB/custom"], extras=["export LATE=1"],
    )
    text = _read_script(script)
    i_mod = text.index("module load python/3.12.1")
    i_unset = text.index("unset PYTHONHOME PYTHONPATH")
    i_source = text.index("source /CLUSTER/ENV/site.sh")
    i_export = text.index("export FOO=bar")
    i_pp = text.index("export PYTHONPATH=$PYTHONPATH:/CLUSTER/LIB/custom")
    i_extra = text.index("export LATE=1")
    assert i_mod < i_unset < i_source < i_export < i_pp < i_extra, text

    # the caller's explicit PYTHONPATH must survive -- it is set after the unset, not wiped by it
    assert text.count("unset PYTHONHOME PYTHONPATH") == 1


def test_bioemu2_does_not_mutate_caller_lists(tmp_path):
    """Caller-supplied lists must come back unchanged."""
    extras = ["export LATE=1"]
    modules = ["cuda/12.6"]
    exports = ["FOO=bar"]
    mn5.jobArrays(
        ["x\n"], script_name=str(tmp_path / "m.sh"), job_name="m", partition="acc_debug",
        gpus=1, cpus_per_task=20, program="bioemu2",
        extras=extras, modules=modules, exports=exports,
    )
    assert extras == ["export LATE=1"]
    assert modules == ["cuda/12.6"]
    assert exports == ["FOO=bar"]


def test_bioemu2_cuequivariance_lib_dir_passes_through_exports(tmp_path):
    """The installation's cuequivariance library directory is passed at the CALL SITE, not baked in.

    cuequivariance ships libcue_ops.so inside its own package directory, which the dynamic loader does
    not search, so importing cuequivariance_ops_torch fails without it on LD_LIBRARY_PATH. That path is
    installation-specific, so it belongs in the job configuration and travels through the existing
    `exports` (or `sources`) mechanism. It must land AFTER the module loads, which themselves set
    LD_LIBRARY_PATH, and after the cleanup line.
    """
    script = tmp_path / "cue.sh"
    cue = "<BIOEMU2_ENV>/lib/python3.12/site-packages/cuequivariance_ops/lib"
    mn5.jobArrays(
        ["bash -- /job/run.sh\n"], script_name=str(script), job_name="cue",
        partition="acc_debug", gpus=1, cpus_per_task=20, program="bioemu2",
        exports=[f"LD_LIBRARY_PATH={cue}:$LD_LIBRARY_PATH"],
    )
    text = _read_script(script)
    assert f"export LD_LIBRARY_PATH={cue}:$LD_LIBRARY_PATH\n" in text
    assert text.index("module load python/3.12.1") < text.index("export LD_LIBRARY_PATH=")
    assert text.index("unset PYTHONHOME PYTHONPATH") < text.index("export LD_LIBRARY_PATH=")
    # the preset itself must not know any such path
    assert "cuequivariance" not in text.split("export LD_LIBRARY_PATH=")[0]


def test_bioemu2_cuequivariance_lib_dir_via_sources(tmp_path):
    """A site script is the alternative route, and lands before exports."""
    script = tmp_path / "cue_src.sh"
    mn5.jobArrays(
        ["bash -- /job/run.sh\n"], script_name=str(script), job_name="cue2",
        partition="acc_debug", gpus=1, cpus_per_task=20, program="bioemu2",
        sources=["<JOB_CONFIG>/bioemu2_env.sh"],
    )
    text = _read_script(script)
    assert "source <JOB_CONFIG>/bioemu2_env.sh\n" in text
    assert text.index("unset PYTHONHOME PYTHONPATH") < text.index("source <JOB_CONFIG>")


def test_bioemu2_required_module_order_survives_caller_duplicates(tmp_path):
    """intel -> mkl -> python/3.12.1 is a dependency order and must hold even if the caller names one.

    A caller listing python/3.12.1 first must not end up loading it before intel and mkl; every other
    caller module is preserved.
    """
    text = _bioemu2_script(tmp_path, modules=["python/3.12.1", "cuda/12.6", "mkl"])
    i_intel = text.index("module load intel")
    i_mkl = text.index("module load mkl")
    i_py = text.index("module load python/3.12.1")
    assert i_intel < i_mkl < i_py, text
    assert "module load cuda/12.6\n" in text
    for module in ("intel", "mkl", "python/3.12.1", "cuda/12.6"):
        assert text.count(f"module load {module}\n") == 1, module


def test_bioemu2_rejects_invalid_gpu_requests(tmp_path):
    """A negative or non-integer request would reach SLURM as an invalid --gres directive."""
    import pytest
    for bad in (0, -1, 1.5, "1", None, True):
        with pytest.raises(ValueError, match="gpus"):
            _bioemu2_script(tmp_path, gpus=bad)
