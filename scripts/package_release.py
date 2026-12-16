"""Build a code-only release from an allowlist; never packages runtime/secrets/history."""
import hashlib
import io
import json
from pathlib import Path
import tarfile
from datetime import datetime,timezone
ROOT=Path(__file__).resolve().parents[1]
DIRECTORIES=('fundingscanner','web','migrations','scripts','deploy','sql')
FILES=('pyproject.toml','requirements.lock')
SUFFIXES={'.py','.js','.css','.html','.sql','.json','.example','.service','.txt','.md','.sh'}


def release_files(root):
    root=Path(root);selected=[]
    for folder in DIRECTORIES:
        for p in (root/folder).rglob('*'):
            relative=p.relative_to(root)
            if any(part.startswith('.') or part=='__pycache__' for part in relative.parts):continue
            if p.is_symlink():raise ValueError('Symlink in release tree')
            if not p.is_file():continue
            if p.suffix in SUFFIXES or (folder=='scripts' and not p.suffix):selected.append(p)
    for name in FILES:
        p=root/name
        if p.is_symlink():raise ValueError('Symlink in release file')
        selected.append(p)
    return sorted(selected,key=lambda p:p.relative_to(root).as_posix())


def build(root,destination):
    root=Path(root);destination=Path(destination)
    files=release_files(root)
    manifest={p.relative_to(root).as_posix():hashlib.sha256(p.read_bytes()).hexdigest() for p in files}
    with destination.open('xb') as stream:
        with tarfile.open(fileobj=stream,mode='w:gz') as archive:
            for p in files:
                name=p.relative_to(root).as_posix();data=p.read_bytes()
                info=tarfile.TarInfo('FundingScanner/'+name);info.size=len(data);info.mtime=0
                info.mode=0o755 if name.startswith('scripts/') and not p.suffix else 0o644
                archive.addfile(info,io.BytesIO(data))
            content=(json.dumps(manifest,indent=2)+'\n').encode()
            info=tarfile.TarInfo('FundingScanner/release-manifest.json');info.size=len(content);info.mode=0o644
            archive.addfile(info,io.BytesIO(content))
    return manifest


if __name__=='__main__':
    output=ROOT/'var/releases';output.mkdir(parents=True,exist_ok=True)
    path=output/('fundingscanner-code-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')+'.tar.gz')
    manifest=build(ROOT,path)
    print(json.dumps({'release':str(path),'files':len(manifest),'sha256':hashlib.sha256(path.read_bytes()).hexdigest(),'secrets_and_history_included':False}))
