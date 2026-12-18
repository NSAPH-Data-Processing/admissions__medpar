# admissionss_admissions__medpar

Pipeline for processing Medicare MedPAR admissions admissions and generating ZCTA- and county-level admission products using the annual MBSF beneficiary denominator.

This repository links MedPAR admissions admissions to beneficiary denominator records and produces yearly and daily counts, stratified counts, and denominator covariates for 2000–2022.

## Repository Workflow

The workflow consists of four main components:

1. Link annual MedPAR admissions admissions to the beneficiary denominator.
2. Generate ZCTA-level yearly and daily products.
3. Generate county-level yearly and daily products.
4. Generate population-specific denominator covariates.

The pipeline is orchestrated with Snakemake and configured with Hydra.

## Denominators

Repository outputs are generated for five beneficiary denominators:

- `total` — all beneficiaries
- `ffs` — beneficiaries with `ffs_ind = 1`
- `65plus` — beneficiaries with `age_65plus_ind = 1`
- `ffs65plus` — beneficiaries with `ffs65plus_ind = 1`
- `disabled` — beneficiaries with `disabled_ind = 1`

The same population definitions are used across the ZCTA and county products.

## Inputs

This repo expects :

- `denom_{year}.parquet` from the upstream `denom__mbsf/V2/<version>denom` denominator  directory,
- `admissions_2000_2022.parquet` from the upstream cleaned medpar files,
- Census/ZCTA/county geography support files used by the aggregate scripts.

```yaml
datapaths:
  dirs:
    input:
      denom: lego/health/denom__mbsf/V2/denom/<version>
      cleaned_admissions: null
      us_geoboundaries__census: lego/geoboundaries/us_geoboundaries__census/
```

## Outputs

## Output Structure

```text
output/
├── admissions_{year}.parquet
│
├── zcta_yearly/
│       ├── counts_{year}.parquet
│       ├── strat_counts_{year}.parquet
│       └── denom_covars_{year}.parquet
|── zcta_daily/
│       ├── counts_{year}.parquet
│       ├── strat_sparse_counts_{year}.parquet
│       └── denom_covars_{year}.parquet
└── county_yearly/
│         ├── counts_{year}.parquet
│        ├── strat_counts_{year}.parquet
│        └── denom_covars_{year}.parquet
└── county_daily/
        ├── counts_{year}.parquet
        ├── strat_sparse_counts_{year}.parquet
        └── denom_covars_{year}.parquet
```

## Configuration

Pipeline configuration is managed with Hydra under [conf](conf).

Key files:

- [conf/config.yaml](conf/config.yaml) - main pipeline configuration
- dataset-specific datapaths config for `admissions__medpar`
- [conf/snakemake.yaml](conf/snakemake.yaml) - optional Snakemake execution subset

## Running

Dry run:

```bash
snakemake -n
```

Run locally:

```bash
snakemake --cores 4
```

Run a specific year:

```bash
snakemake --cores 4 --config year=2022
```

Run through SLURM:

```bash
sbatch snakemake.sbatch
```
