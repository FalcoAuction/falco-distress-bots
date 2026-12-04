"""Build a small reproducible deployment; never upload the bots repo or its data/secrets."""
import argparse
import hashlib
import json
import shutil
from pathlib import Path


def build(destination, importer):
    root = Path(__file__).resolve().parents[1]
    destination.mkdir(parents=True, exist_ok=True)
    sources = {name: root / 'cloud' / name for name in ('app.py','worker.py','requirements.txt','vercel.json')}
    sources.update({'asset_discovery.py': root / 'src/automation/asset_discovery.py',
                    'owner_discovery.py': root / 'src/automation/owner_discovery.py',
                    'closure_discovery.py': root / 'src/automation/closure_discovery.py',
                    'liquidation_discovery.py': root / 'src/automation/liquidation_discovery.py',
                    'owner_market_discovery.py': root / 'src/automation/owner_market_discovery.py',
                    'business_exit_discovery.py': root / 'src/automation/business_exit_discovery.py',
                    'liquidation_sources.json': root / 'src/automation/liquidation_sources.json',
                    'asset_sources.json': root / 'src/automation/asset_sources.json', 'muse_import.py': importer})
    for name, path in sources.items():
        shutil.copyfile(path, destination / name)
    manifest = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in sources.items()}
    (destination / 'build-manifest.json').write_text(json.dumps(manifest, indent=2))
    (destination / '.vercelignore').write_text('__pycache__\n*.pyc\n.env*\n')
    return manifest


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--destination', type=Path, required=True)
    p.add_argument('--importer', type=Path, required=True)
    args = p.parse_args(); print(json.dumps(build(args.destination, args.importer), indent=2))
