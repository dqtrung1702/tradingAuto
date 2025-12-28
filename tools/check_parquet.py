from pathlib import Path
import pyarrow.parquet as pq

root = Path('data/parquet_ticks')
if not root.exists():
    print('No parquet dir', root)
    raise SystemExit(1)

bad = []
for symbol_dir in sorted(root.iterdir()):
    if not symbol_dir.is_dir():
        continue
    for f in sorted(symbol_dir.glob('*.parquet')):
        try:
            pq.read_table(f)
            print('OK', f)
        except Exception as e:
            print('BAD', f, type(e).__name__, str(e)[:200])
            bad.append((f, e))

print('\nSummary:')
print('Total files scanned:', sum(1 for _ in root.rglob('*.parquet')))
print('Bad files:', len(bad))
for f, e in bad:
    print('-', f)
