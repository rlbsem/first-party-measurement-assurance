"""Verify original application, source contracts and historical observations remain unchanged."""
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REDESIGN_WEB_FILES = {'web/index.html', 'web/style.css', 'web/app.js'}


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check_redesign_provenance(manifest_sha: dict[str, str]) -> dict[str, int]:
    prov_path = ROOT / 'docs/evidence/console-redesign/provenance.json'
    if not prov_path.is_file():
        raise ValueError('Missing console-redesign provenance record')
    prov = json.loads(prov_path.read_text(encoding='utf-8'))
    if set(prov.get('baseline_web_sha256', {})) != REDESIGN_WEB_FILES:
        raise ValueError('Incomplete baseline_web_sha256 in redesign provenance')
    if set(prov.get('current_web_sha256', {})) != REDESIGN_WEB_FILES:
        raise ValueError('Incomplete current_web_sha256 in redesign provenance')
    for name in REDESIGN_WEB_FILES:
        if prov['baseline_web_sha256'][name] != manifest_sha[name]:
            raise ValueError('Redesign provenance baseline hash mismatch: ' + name)
        path = (ROOT / name).resolve()
        if not path.is_relative_to(ROOT) or _sha256(path) != prov['current_web_sha256'][name]:
            raise ValueError('Redesigned web file does not match provenance: ' + name)
    previews = prov.get('preview_sha256', {})
    if not previews:
        raise ValueError('Redesign provenance contains no preview captures')
    for rel, expected in previews.items():
        path = (ROOT / rel).resolve()
        if not path.is_relative_to(ROOT) or not path.is_file() or _sha256(path) != expected:
            raise ValueError('Redesign preview changed or missing: ' + rel)
    return {'redesigned_web_files': len(REDESIGN_WEB_FILES), 'redesign_previews': len(previews)}


def check():
    manifest = json.loads((ROOT / 'docs/evidence/warehouse-review/preserved-baseline.json').read_text(encoding='utf-8'))
    non_web_preserved = 0
    for name, sha in manifest['sha256'].items():
        if name in REDESIGN_WEB_FILES:
            continue
        path = (ROOT / name).resolve()
        if not path.is_relative_to(ROOT) or _sha256(path) != sha:
            raise ValueError('Original implementation/evidence changed: ' + name)
        non_web_preserved += 1
    # Verify archived browser.json non-web sources and historical docs/images/* remain byte-for-byte intact.
    browser_record = json.loads((ROOT / 'docs/evidence/browser.json').read_text(encoding='utf-8'))
    for name, expected in browser_record['source_sha256'].items():
        if name in REDESIGN_WEB_FILES:
            continue
        if _sha256(ROOT / name) != expected:
            raise ValueError('Archived browser source changed: ' + name)
    for shot in browser_record['screenshots']:
        if _sha256(ROOT / 'docs/images' / shot['file']) != shot['sha256']:
            raise ValueError('Historical screenshot changed: ' + shot['file'])
    redesign = check_redesign_provenance(manifest['sha256'])
    return {
        'preserved_files': non_web_preserved,
        'baseline_revision': manifest['baseline_revision'],
        **redesign,
    }


if __name__ == '__main__':
    print(json.dumps(check()))
