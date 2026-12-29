"""Build and exercise three release versions. Python 3.12, JDK 17, Linux, no sudo.
Writes only to a NEW output directory plus a private build directory under /tmp.
"""
from pathlib import Path
import argparse, hashlib, json, os, shutil, subprocess as sp, sys, tarfile, tempfile, zipfile

HERE = Path(__file__).resolve().parent
PRIOR = HERE.parent / '05-第三版验证' / 'validation'
SOURCE = HERE.parents[1] / '代码'
VERSIONS = {'upstream': 'Ripple-468e9cb/', 'P3': 'src/', 'final': None}
JVM = ['java', '-Xmx192m', '-XX:ActiveProcessorCount=2', '-XX:+UseSerialGC',
       '-Dio.netty.eventLoopThreads=2', '-Dorg.slf4j.simpleLogger.defaultLogLevel=error',
       '-Djava.net.preferIPv4Stack=true']
NS = ['unshare', '-Urn', '--', 'sh', '-ec', '''
    test "$(ip -o link show | wc -l)" = 1
    ip link set lo up
    if [ "$1" = limited ]; then tc qdisc add dev lo root netem delay 20ms rate 1mbit; fi
    tc qdisc show dev lo >&2
    export RIPPLE_LAB=private-lo
    shift
    exec "$@"
''', 'isolated']


def digest_source(src):
    h = hashlib.sha256()
    for f in sorted(src.rglob('*'), key=lambda x: x.relative_to(src).as_posix()):
        rel = f.relative_to(src)
        if not f.is_file() or 'target' in rel.parts or f.suffix not in ('.java', '.xml', '.bin'):
            continue
        data = f.read_bytes()
        if f.suffix != '.bin':
            data = data.replace(b'\r\n', b'\n')
        h.update(rel.as_posix().encode() + b'\0' + hashlib.sha256(data).digest())
    return h.hexdigest()


def check(cond, what):
    if not cond:
        raise AssertionError(what)


def prepare(version, project, out, offline):
    print('Building', version, flush=True)
    if version == 'final':
        shutil.copytree(SOURCE, project, ignore=shutil.ignore_patterns('target', '.git', '*.db', '*.log'))
    else:
        manifest = json.loads((PRIOR/'results/build.json').read_text('utf8'))[version]
        z = PRIOR / manifest['zip']
        check(hashlib.sha256(z.read_bytes()).hexdigest() == manifest['sha256'], 'archive mismatch')
        with zipfile.ZipFile(z) as archive:
            for entry in archive.infolist():
                if entry.is_dir() or not entry.filename.startswith(VERSIONS[version]):
                    continue
                rel = Path(entry.filename.removeprefix(VERSIONS[version]))
                check(not rel.is_absolute() and '..' not in rel.parts, 'unsafe path')
                if 'target' in rel.parts or '.git' in rel.parts:
                    continue
                f = project/rel
                f.parent.mkdir(exist_ok=True, parents=True)
                f.write_bytes(archive.read(entry))
    log = out / (version + '-build.log')
    cmd = ['mvn', '-B', '-Dstyle.color=never'] + (['-o'] if offline else [])
    if version != 'final':
        cmd.append('-DskipTests')
    with log.open('w') as dst:
        sp.run(cmd + ['package'], cwd=project, stdout=dst, stderr=sp.STDOUT, check=True, timeout=600)
    data = log.read_text(errors='replace').replace(str(project), '<project>').replace(str(Path.home()), '<home>')
    log.write_text(data.replace('\033[0m',''))
    cp = [str(project/'classes')]
    for module in ('server', 'client'):
        dist = project/module
        archive = project/('ripple-'+module)/'target'/('ripple-'+module+'-publish.tar.gz')
        with tarfile.open(archive) as archive_file:
            archive_file.extractall(dist, filter='data')
        cp += [str(dist / ('ripple-'+module+'.jar')), str(dist/'lib/*')]
    cp = ':'.join(cp)
    java = ['Lab.java','matched/Batch.java','Delta.java','Replay.java','Auto.java']
    sp.run(['javac','-J-XX:ActiveProcessorCount=2','-cp',cp,'-d',project/'classes',
            *(PRIOR/f for f in java)], check=True, cwd=project)
    return cp


def exercise(version, project, cp, out, label, klass, *args, net='plain'):
    print(version, label, flush=True)
    folder = project/label
    folder.mkdir()
    log = out / f'{version}-{label}.log'
    with log.open('w') as dst:
        sp.run([*NS, net, *JVM, '-cp',cp,'validation.'+klass,*args],
               cwd=folder, stdout=dst, stderr=sp.STDOUT, check=True, timeout=180)
    check('MEASURE\tdone\tok=true' in log.read_text(), 'incomplete ' + label)


def storage_cost(project, out, version):
    dist = project/'server'
    cp = ':'.join([str(project/'classes'),str(dist/'ripple-server.jar'),str(dist/'lib/*')])
    folder = project/'cost'
    folder.mkdir()
    sp.run(['javac','-cp',cp,'-d',project/'classes',HERE/'StorageCost.java'],check=True)
    with (out/(version+'-storage.csv')).open('w') as dst:
        sp.run([*JVM,'-cp',cp,'validation.StorageCost',version],cwd=folder,stdout=dst,check=True,timeout=180)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    parser.add_argument('--offline', action='store_true', help='use cached Maven dependencies')
    cfg = parser.parse_args()
    out = cfg.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    sp.run(NS + ['plain','true'], check=True)
    with tempfile.TemporaryDirectory(prefix='ripple-') as temp:
        root = Path(temp)
        with zipfile.ZipFile(PRIOR/'inputs/sizes.zip') as z:
            (root/'sizes.tsv').write_bytes(z.read('sizes.tsv'))
        projects = {v: root/v for v in VERSIONS}
        cps = {v: prepare(v,p,out,cfg.offline) for v,p in projects.items()}
        manifest = {v: digest_source(p) for v,p in projects.items()}
        (out/'sources.json').write_text(json.dumps(manifest, indent=2)+'\n')
        for net in ['plain','limited']:
            for v in (list(VERSIONS) if net == 'plain' else reversed(VERSIONS)):
                exercise(v,projects[v],cps[v],out,net,'Batch',net=net)
        for v in ('P3','final'):
            exercise(v,projects[v],cps[v],out,'delta','Delta',root/'sizes.tsv')
            storage_cost(projects[v],out,v)
        # Original test closes C after the Netty decoder, before the request handler.
        for branch, label in [('1','chain'),('2','direct')]:
            exercise('final',projects['final'],cps['final'],out,label,'Auto',branch,'3')
        print('Three JVMs, three rounds with two cold restarts per round', flush=True)
        with (out/'cold.jsonl').open('w') as dst:
            sp.run([*NS,'plain',sys.executable,'-B',HERE/'crash_cluster.py',
                    projects['final']/'server/ripple-server.jar','3'],cwd=root,stdout=dst,check=True,timeout=390)
    sp.run([sys.executable,'-B',HERE/'check.py',out,'--record'],check=True)
