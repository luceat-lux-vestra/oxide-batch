"""One isolated real OxideBatch two-target research measurement, no DB/CI side effects."""
import gzip,hashlib,json,os,pathlib,platform,re,shutil,subprocess,sys,tarfile,time
P=pathlib.Path
root=P.cwd()
harness=P(__file__).resolve().parent
def need(ok, label):
    if not ok:
        raise ValueError(label)
def capture(args):
    return subprocess.check_output(args,text=True).strip()
def hash_file(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()
def note(event,**kwargs):
    print(json.dumps(dict(event=event,**kwargs),sort_keys=True),flush=True)
sha=os.environ["EG52_SOURCE_SHA"]
need(capture(["git","rev-parse","HEAD"])==sha and capture(["git","rev-parse","HEAD^{tree}"])==os.environ["EG52_SOURCE_TREE"],"tested source identity")
need(capture(["git","status","--porcelain"])=="","dirty tested tree")
os_release=platform.freedesktop_os_release()
need(os_release.get("ID")=="ubuntu" and os_release.get("VERSION_ID")==os.environ["EG52_UBUNTU_VERSION"] and platform.machine()=="x86_64","runner OS/ABI")
rust=dict(line.split(": ",1) for line in capture(["rustc","-vV"]).splitlines() if ": " in line)
need(rust["host"]=="x86_64-unknown-linux-gnu" and rust["commit-hash"]==os.environ["EG52_RUSTC_COMMIT"],"rustc")
need(not any(k.startswith(("OXIDEBATCH_POSTGRES","PGHOST","PGUSER","PGPASSWORD","PGDATABASE","PGSERVICE","SCCACHE")) or k in {"DATABASE_URL","SQLX_OFFLINE","RUSTC_WRAPPER","RUSTC_WORKSPACE_WRAPPER","CARGO_TARGET_DIR","RUSTFLAGS","CARGO_ENCODED_RUSTFLAGS"} for k in os.environ),"unexpected DB/build overrides")
plan=json.loads((harness/"plan.json").read_text())
package="oxide-batch-test"
candidate="eg52_shard1_link_probe"
safe=["gate_g_scenarios","item_components_decorators"]
rows=plan["candidate_rows"]
need(plan["test_head"]==sha and [r["original_target"] for r in rows]==safe,"approved plan")
need([r["shard_slot_zero_based"] for r in rows]==[12,14] and plan["unchanged_intervening_slot"]==[13,"item_components_classify"],"selected slots")
pkg=root/"crates"/package
all_names=set()
targets=[]
for row in rows:
    ident=row["original_target"]
    src=pkg/"tests"/(ident+".rs")
    need(hash_file(src)==row["sha256"],"original test source hash")
    names=re.findall(r"(?m)^#\[tokio::test\]\s*\n(?:async )?fn (\w+)\(",src.read_text())
    mapping={t["original"]:t["qualified"] for t in row["cases"]}
    need(set(names)==set(mapping) and len(names)==len(mapping) and all(q==ident+"::"+n for n,q in mapping.items()),"case inventory")
    all_names.update(mapping.values())
    targets.append((ident,mapping))
need([len(m) for _,m in targets]==[3,19] and len(all_names)==22,"expected 22 unique cases")
work=P(os.environ["RUNNER_TEMP"])/"eg52-link-pair";work.mkdir()
target=work/"target"
env=dict(os.environ,CARGO_TARGET_DIR=str(target))
base=["cargo","test","--locked","--all-features","--package",package]
def compile_targets(label,names):
    start=time.monotonic()
    cmd=base+sum((["--test",n] for n in names),[])+["--no-run","--message-format=json-render-diagnostics"]
    with (work/(label+".stderr")).open("w") as err,(work/(label+".jsonl")).open("w") as out:
        r=subprocess.run(cmd,cwd=root,env=env,stdout=out,stderr=err)
    note("compile",label=label,exit=r.returncode,seconds=round(time.monotonic()-start,3))
    need(r.returncode==0,label+" compiler failed (no retry or fallback in this positive scoped screen)")
    found={}
    for line in (work/(label+".jsonl")).read_text().splitlines():
        e=json.loads(line)
        if e.get("reason")!="compiler-artifact" or not e.get("profile",{}).get("test") or not e.get("executable"):continue
        name=e["target"]["name"]; f=P(e["executable"])
        need(P(e["manifest_path"]).resolve()==pkg/"Cargo.toml" and e["target"]["kind"]==["test"],"foreign artifact")
        need(name in names and name not in found and f.is_file() and not f.is_symlink() and f.resolve().is_relative_to(target.resolve()),"artifact path/identity")
        header=capture(["readelf","-hW",str(f)])
        need("ELF64" in header and "X86-64" in header,"non-native ELF")
        need(0<f.stat().st_size<=2_000_000_000,"artifact byte limit")
        found[name]=(f,hash_file(f))
    need(set(found)==set(names),"missing executable")
    return found
def run_cases(label,name,expected,filter_expr,pathinfo):
    start=time.monotonic()
    # Use Cargo's package cwd, configured test environment, and native libtest path in both arms.
    r=subprocess.run(base+["--test",name,"--",*([filter_expr] if filter_expr else []),"--test-threads","1"],cwd=root,env=env,capture_output=True,text=True)
    observed=re.findall(r"(?m)^test (\S+) \.\.\. (ok|FAILED|ignored)(?:,.*)?$",r.stdout)
    names=[n for n,_ in observed]
    note("cases",label=label,exit=r.returncode,observed=len(names),seconds=round(time.monotonic()-start,3),failed=[n for n,v in observed if v=="FAILED"])
    need(r.returncode==0 and hash_file(pathinfo[0])==pathinfo[1],"runtime or post-execution executable identity")
    need(names==sorted(expected) and len(names)==len(set(names)) and all(v=="ok" for _,v in observed),"case order/denominator/outcome drift")
    return observed
def pack(label,paths):
    start=time.monotonic()
    output=work/(label+".tar.gz")
    with output.open("wb") as raw, gzip.GzipFile(filename="",fileobj=raw,compresslevel=1,mtime=0) as gz, tarfile.open(fileobj=gz,mode="w|") as tar:
        for n,(file,digest) in paths.items():
            info=tarfile.TarInfo(n);info.size=file.stat().st_size;info.mode=0o755
            with file.open("rb") as f:tar.addfile(info,f)
    pack_time=round(time.monotonic()-start,3)
    start=time.monotonic()
    with tarfile.open(output,"r:gz") as archived:
        need([i.name for i in archived.getmembers()]==list(paths),"pack member drift")
        for name,(_,digest) in paths.items():
            m=archived.getmember(name)
            with archived.extractfile(m) as f:
                need(m.isfile() and hashlib.file_digest(f,"sha256").hexdigest()==digest,"pack digest drift")
    note("size",label=label,elf_bytes={name:f.stat().st_size for name,(f,_) in paths.items()},gzip_bytes=output.stat().st_size,pack_seconds=pack_time,verify_seconds=round(time.monotonic()-start,3))
    output.unlink()
baseline=compile_targets("original_cold_target",safe)
original={}
for name,expected in targets:
    original[name]=run_cases("original_"+name,name,expected,None,baseline[name])
probe=pkg/"tests"/(candidate+".rs")
need(not probe.exists(),"candidate path occupied")
shutil.copyfile(harness/"module.rs",probe)
try:
    need(capture(["git","status","--porcelain","--untracked-files=all"])=="?? crates/oxide-batch-test/tests/"+candidate+".rs","unexpected source writes")
    combined=compile_targets("combined_warm_target",[candidate])
    for name,expected in targets:
        observed=run_cases("combined_"+name,candidate,set(expected.values()),name+"::",combined[candidate])
        original_map=dict(original[name])
        need([(q,status) for q,status in observed]==[(expected[n],original_map[n]) for n in sorted(original_map)],"case result parity")
    pack("original",baseline);pack("combined",combined)
    note("accepted",cases=22,source=sha,case_order="relative order for selected targets only",classifier_executed=False,m6_gate_executed=False,actual_db=False)
finally:probe.unlink()
