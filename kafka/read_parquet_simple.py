import pyarrow.parquet as pq
import pandas as pd
import glob
import os
import argparse


def find_parquets(base_dir):
    pattern = os.path.join(base_dir, '**', '*.parquet')
    return glob.glob(pattern, recursive=True)


def read_parquets_to_df(files):
    tables = []
    for f in files:
        t = pq.read_table(f)
        tables.append(t.to_pandas())
    if not tables:
        return pd.DataFrame()
    return pd.concat(tables, ignore_index=True)


def main(max_rows=50):
    base = os.path.join(os.path.dirname(__file__), 'data', 'diarios')
    files = find_parquets(base)

    if not files:
        print('No parquet files found at', base)
        raise SystemExit(0)

    print('Found', len(files), 'parquet file(s) - showing first 2 files:')
    for f in files[:2]:
        print(' -', f)

    try:
        df = read_parquets_to_df(files)
    except Exception as e:
        print('Error reading parquet files:', e)
        raise

    # Show dtypes as a small dataframe
    dtypes_df = pd.DataFrame({'column': df.columns, 'dtype': [str(dt) for dt in df.dtypes.values]})
    print('\nSchema (columns and dtypes):')
    print(dtypes_df.to_string(index=False))

    print(f'\nShowing up to {max_rows} rows as DataFrame:')
    with pd.option_context('display.max_rows', max_rows, 'display.max_columns', None, 'display.width', 200):
        print(df.head(max_rows).to_string(index=True))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Read parquet files under kafka/data/diarios and print as DataFrame')
    parser.add_argument('--max-rows', type=int, default=50, help='Maximum number of rows to display')
    args = parser.parse_args()
    main(max_rows=args.max_rows)
