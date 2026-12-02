#!/bin/bash
#SBATCH -J salt17base
#SBATCH -o /home/jr2728/ptax_explore/salt17/base17_%j.out
# sbatch --account=pi_johng $(~/ptax_explore/jobsize.sh 02:00:00) --time=02:00:00 salt_base17.sbatch
mkdir -p /nfs/roberts/scratch/pi_csl53/jr2728/salt17 /nfs/roberts/scratch/pi_csl53/jr2728/duckdb_tmp
cd ~/ptax_explore/salt17 && { echo "SET threads=$SLURM_CPUS_PER_TASK; SET memory_limit='$((SLURM_MEM_PER_NODE * 8 / 10 / 1024))GB';"; cat salt_base17.sql; } > run.sql && /home/jr2728/bin/duckdb-1.5.6 -csv < run.sql
