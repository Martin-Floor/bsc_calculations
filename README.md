# bsc_calculations

## MN5 job arrays

### `program="bioemu2"` — official Microsoft BioEmu 2

Use this preset with the official `bioemu2` package. The `bioemu` and
`bioemu_af` presets run the BioEmu v1 package.

The preset loads `intel`, `mkl`, `python/3.12.1` and clears `PYTHONHOME`/`PYTHONPATH` immediately
afterwards — the python module exports both, and they otherwise take precedence over an isolated
runtime, silently resolving the site packages instead of the installed ones. It activates no Conda
environment and hard-codes no installation, checkpoint or cache path: those come from the caller,
through `prepare_proteins.sequenceModels.setUpBioEmu2` and the existing `exports` / `sources` options.

```python
from prepare_proteins import sequenceModels          # main, commit 1de8087
from bsc_calculations import mn5

# Replace every <PLACEHOLDER> with an absolute path on the execution host: setUpBioEmu2 resolves
# checkpoint and cache arguments against the *local* working directory, so a relative value
# would be baked in pointing at the wrong place.
BIOEMU2_ENV = "<BIOEMU2_ENV>"       # the isolated Python 3.12 runtime holding bioemu2
CHECKPOINT  = "<CHECKPOINT_DIR>/checkpoint.ckpt"     # with its sibling config.yaml
CACHE       = "<CACHE_DIR>"         # BIOEMU2_MSA_CACHE and the other upstream caches

models = sequenceModels({"<NAME>": "<SEQUENCE>"})
jobs = models.setUpBioEmu2(
    "<JOBS_DIR>",
    num_samples=8,
    batch_size=8,
    seed=1,
    bioemu2_executable=f"{BIOEMU2_ENV}/bin/bioemu2",
    checkpoint_path=CHECKPOINT,
    cache_dir=CACHE,                # or msa_cache_dir=... for the MSA cache alone
    sampler="edm",
    physicality_filter="high_quality",
)

# cuequivariance ships libcue_ops.so inside its own package directory, which the dynamic loader does
# not search. A checkpoint built with `trimul_variant: cueq` needs those kernels, so the installation's
# library directory is exported here, at the call site -- it is installation-specific and does not
# belong in the shared preset.
CUEQ = f"{BIOEMU2_ENV}/lib/python3.12/site-packages/cuequivariance_ops/lib"

mn5.jobArrays(
    jobs,
    script_name="slurm_bioemu2.sh",
    job_name="<JOB_NAME>",
    partition="acc_debug",          # gp_* is routed to the matching acc_* queue
    gpus=1,                         # must be a positive integer; BioEmu 2 samples on a GPU
    cpus_per_task=20,
    time=(1, 0),
    program="bioemu2",
    account="<ACCOUNT>",
    exports=[f"LD_LIBRARY_PATH={CUEQ}:$LD_LIBRARY_PATH"],
)
```

Emitted wrapper:

```bash
module load intel
module load mkl
module load python/3.12.1

unset PYTHONHOME PYTHONPATH

export LD_LIBRARY_PATH=<BIOEMU2_ENV>/lib/python3.12/site-packages/cuequivariance_ops/lib:$LD_LIBRARY_PATH
bash -- <JOBS_DIR>/<NAME>/run.sh
```

BioEmu 2 writes `output/topology.cif`, `output/samples.xtc` and `output/physicality.json`. All samples
stay in the trajectory, including frames the physicality filter reports on.
