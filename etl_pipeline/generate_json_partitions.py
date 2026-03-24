'''
generate_json_partitions.py
───────────────────────────────────────────────────────────────────────────────
Reads the synthetic patient and health data CSVs produced by the existing
Python generator and consolidates them into year-partitioned JSON files that
correctly model the 1:M patient-to-health relationship.

Each patient is the root object. All health records for that patient across
all 12 months of the year are nested inside a "health_records" array.

Output structure
----------------
json_data/
  2014/
    patient_health_2014.json
  2015/
    patient_health_2015.json
  ...

Each JSON file is an array of patient objects.

Example record shape
--------------------
[
  {
    "id":              "CR12345a",
    "birthdate":       "1968-03-22",
    "gender":          "M",
    "city":            "Springfield",
    "state":           "Illinois",
    "height":          70,
    "start_weight":    185,
    "start_systolic":  122,
    "start_diastolic": 76,
    "create_date":     "2014-01-01",
    "updated_date":    "2014-01-01",
    "health_records": [
      {
        "heart_rate":  75,
        "weight":      184.2,
        "systolic":    118,
        "diastolic":   74,
        "record_date": "2014-01-01"
      },
      {
        "heart_rate":  80,
        "weight":      184.5,
        "systolic":    122,
        "diastolic":   78,
        "record_date": "2014-01-02"
      }
    ]
  }
]

Notes
-----
- patient_id is intentionally excluded from each health record since it is
  implicit from the parent patient object. This avoids redundancy.
- Patients with zero health records for the year are still written to the
  output with an empty health_records array so no patient is silently dropped.
- Health records whose patient_id is not found in patients.csv are written
  to json_data/orphan_report.json for review rather than silently discarded.
- Dates serialise to ISO-format strings ("2014-01-15") which SSIS's JSON
  source component reads without casting.
- The patient dict is re-initialised for each year so health_records lists
  do not accumulate across year boundaries.

Configuration
-------------
Adjust the constants in the Configuration block below before running.
All paths are relative to the project root (the same directory that contains
health_data/, patient_data/, main.py, and etl.py).

Dependencies: pandas (already used by the existing generators)
'''

import os
import json
import pandas as pd
from datetime import date


# ─── Configuration ────────────────────────────────────────────────────────────

PATIENT_CSV_PATH = 'patient_data/patients.csv'
HEALTH_DATA_DIR  = 'health_data'
JSON_OUTPUT_DIR  = 'json_data'

# Year range — must match what was used in main.py when generating the CSVs.
# Any year/month CSV that does not exist is skipped gracefully.
START_YEAR = 2014
END_YEAR   = 2016

# JSON serialisation settings.
# Set JSON_INDENT to None for compact output (~40% smaller files).
JSON_INDENT       = 2
JSON_ENSURE_ASCII = False  # Preserve non-ASCII characters in city/state names

# ─── End Configuration ────────────────────────────────────────────────────────


def serialize_value(value) -> object:
    '''
    Converts pandas/numpy types that are not natively JSON-serialisable.
      - pandas Timestamp or datetime.date  ->  ISO-format string
      - numpy int/float scalar             ->  native Python int/float
      - NaN / NaT                          ->  None  (JSON null / SQL NULL)
    '''
    if isinstance(value, (pd.Timestamp, date)):
        return str(value)
    if hasattr(value, 'item'):
        return value.item()
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return value


def clean_record(record: dict) -> dict:
    '''Applies serialize_value to every field in a record dict.'''
    return {k: serialize_value(v) for k, v in record.items()}


def load_patients(patient_csv_path: str) -> dict:
    '''
    Loads patients.csv and returns an ordered dict of clean patient records
    keyed by patient id, preserving original row order.

    Each value is the full patient dict ready for JSON output, initialised
    with an empty health_records list that load_health_year() populates.

    Returns
    -------
    dict  { patient_id: { ...patient fields..., "health_records": [] } }
    '''
    if not os.path.exists(patient_csv_path):
        raise FileNotFoundError(
            f'Patient CSV not found at: {patient_csv_path}\n'
            f'Run main.py first to generate the source data.'
        )

    df = pd.read_csv(patient_csv_path)

    required = {
        'id', 'birthdate', 'gender', 'city', 'state',
        'height', 'start_weight', 'start_systolic',
        'start_diastolic', 'create_date', 'updated_date'
    }
    missing = required - set(df.columns)
    if missing:
        raise ValueError(
            f'patients.csv is missing expected columns: {missing}'
        )

    patients = {}
    for _, row in df.iterrows():
        patient = clean_record(row.to_dict())
        patient['health_records'] = []
        patients[str(row['id'])] = patient

    print(f'  Loaded {len(patients):,} patients from {patient_csv_path}')
    return patients


def load_health_year(
    year: int,
    health_data_dir: str,
    patients: dict
) -> tuple:
    '''
    Reads all 12 monthly health CSVs for a given year and appends each
    health record to the matching patient's health_records list.

    patient_id is excluded from each nested health record because it is
    implicit from the parent patient object (1:M relationship — no redundancy).

    Parameters
    ----------
    year            : the calendar year to process
    health_data_dir : root folder containing {year}/ sub-folders
    patients        : patient dict from load_patients() — mutated in place

    Returns
    -------
    tuple ( records_loaded: int, files_found: int, orphan_rows: list )
      orphan_rows contains any health records whose patient_id was not found
      in patients.csv — written to orphan_report.json rather than discarded.
    '''
    records_loaded = 0
    files_found    = 0
    orphan_rows    = []

    for month in range(1, 13):
        filename  = f'health_data_{year}{month:02d}.csv'
        full_path = os.path.join(health_data_dir, str(year), filename)

        if not os.path.exists(full_path):
            continue

        files_found += 1
        df = pd.read_csv(full_path)

        required = {
            'patient_id', 'heart_rate', 'weight',
            'systolic', 'diastolic', 'record_date'
        }
        missing = required - set(df.columns)
        if missing:
            print(f'    WARNING: Skipping {filename} — '
                  f'missing columns: {missing}')
            continue

        for _, row in df.iterrows():
            pid = str(row['patient_id'])

            # Build the health record excluding patient_id (implicit from parent)
            health_record = clean_record({
                'heart_rate':  row['heart_rate'],
                'weight':      row['weight'],
                'systolic':    row['systolic'],
                'diastolic':   row['diastolic'],
                'record_date': row['record_date']
            })

            if pid in patients:
                patients[pid]['health_records'].append(health_record)
                records_loaded += 1
            else:
                orphan_row = clean_record(row.to_dict())
                orphan_row['_source_file'] = filename
                orphan_rows.append(orphan_row)

        print(f'    OK  {year}/{month:02d}  {filename}  '
              f'({len(df):,} records)')

    return records_loaded, files_found, orphan_rows


def write_year_json(
    year: int,
    patients: dict,
    output_dir: str
) -> str:
    '''
    Writes the populated patient list for a single year to
    json_data/{year}/patient_health_{year}.json.

    Returns the absolute path of the written file.
    '''
    year_dir = os.path.join(output_dir, str(year))
    os.makedirs(year_dir, exist_ok=True)

    output_path = os.path.join(year_dir, f'patient_health_{year}.json')

    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(
            list(patients.values()),
            f,
            indent=JSON_INDENT,
            ensure_ascii=JSON_ENSURE_ASCII
        )

    return os.path.abspath(output_path)


def write_orphan_report(orphan_rows: list, output_dir: str) -> None:
    '''
    Writes any health records that had no matching patient to
    json_data/orphan_report.json for review.
    Only called if at least one orphan exists.
    '''
    if not orphan_rows:
        return

    os.makedirs(output_dir, exist_ok=True)
    report_path = os.path.join(output_dir, 'orphan_report.json')

    with open(report_path, 'w', encoding='utf-8') as f:
        json.dump(orphan_rows, f, indent=2, ensure_ascii=False)

    print(f'\n  WARNING: {len(orphan_rows):,} orphan health records '
          f'(no matching patient_id in patients.csv)')
    print(f'  Orphan report written to: {os.path.abspath(report_path)}')


def generate_json_partitions(
    patient_csv_path: str = PATIENT_CSV_PATH,
    health_data_dir:  str = HEALTH_DATA_DIR,
    json_output_dir:  str = JSON_OUTPUT_DIR,
    start_year:       int = START_YEAR,
    end_year:         int = END_YEAR
) -> None:
    '''
    Main entry point. Orchestrates:
      1. For each year, load a fresh patient dict from patients.csv
      2. Load all 12 monthly health CSVs and nest records under each patient
      3. Write json_data/{year}/patient_health_{year}.json
      4. Report any orphan health records to json_data/orphan_report.json

    Parameters mirror the module-level constants so the function can also be
    called programmatically with custom paths (e.g. from a test suite or
    from another script in the repo).
    '''
    print('=' * 62)
    print('JSON partition generator  (1:M  patient -> health_records)')
    print('=' * 62)

    all_orphans   = []
    total_records = 0
    total_files   = 0
    total_skipped = 0

    for year in range(start_year, end_year + 1):

        print(f'\n-- Year {year} ' + '-' * 46)

        # Fresh patient dict per year — prevents health_records from
        # bleeding across year boundaries
        patients = load_patients(patient_csv_path)

        records_loaded, files_found, orphan_rows = load_health_year(
            year            = year,
            health_data_dir = health_data_dir,
            patients        = patients
        )

        skipped        = 12 - files_found
        total_files   += files_found
        total_skipped += skipped
        total_records += records_loaded
        all_orphans   += orphan_rows

        if files_found == 0:
            print(f'  No health CSV files found for {year} — skipping.')
            continue

        output_path = write_year_json(year, patients, json_output_dir)

        patients_with_records = sum(
            1 for p in patients.values() if p['health_records']
        )

        print(f'\n  Year {year} summary:')
        print(f'    Monthly CSVs found  : {files_found}/12  '
              f'({skipped} not found, skipped)')
        print(f'    Health records      : {records_loaded:,}')
        print(f'    Patients with data  : '
              f'{patients_with_records:,} of {len(patients):,}')
        print(f'    Output file         : {output_path}')

    write_orphan_report(all_orphans, json_output_dir)

    print('\n' + '=' * 62)
    print('Complete.')
    print(f'  Years processed     : {start_year} - {end_year}')
    print(f'  Monthly CSVs loaded : {total_files:,}')
    print(f'  Monthly CSVs skipped: {total_skipped:,}')
    print(f'  Total health records: {total_records:,}')
    print(f'  Orphan records      : {len(all_orphans):,}')
    print(f'  Output folder       : {os.path.abspath(json_output_dir)}')
    print('=' * 62)


# ─── Entry point ──────────────────────────────────────────────────────────────

if __name__ == '__main__':
    generate_json_partitions()
