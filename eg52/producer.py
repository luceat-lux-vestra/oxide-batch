"""Local draft. Builds one exact shard with no database, never executes tests."""
import hashlib,json,os,pathlib,platform,re,stat,subprocess,sys,tarfile,time,shutil
Path=pathlib.Path
def req(c,m):
    if not c:raise ValueError(m)
def capture(a):return subprocess.check_output(a,text=True).strip()
def digest(p):
    with p.open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()
def inventory(code):
    table=re.search(r'const TARGETS: &\[\(&str, &str\)\] = &\[(.*?)\n\];',code,re.S)
    req(table,"target inventory not found")
    pairs=re.findall(r'^\s*\("([\w-]+)", "([\w-]+)"\),$',table[1],re.M)
    req(len(pairs)==len(set(pairs))==45,"non-exact inventory")
    owned=pairs[::2]
    groups=[]
    for p,n in owned:
        if not groups or groups[-1][-1][0]!=p or "__lib" in (groups[-1][-1][1],n):
            groups.append([])
        groups[-1].append((p,n))
    req([len(s) for s in groups]==[1,12,10],"group contract changed")
    return owned,groups
def command(g):
    return ["cargo","test","--locked","--all-features","--package",g[0][0],"--no-run","--message-format=json-render-diagnostics",*sum((["--lib"] if n=="__lib" else ["--test",n] for _,n in g),[])]
def main():
    base=Path.cwd()
    owned,groups=inventory((base/"xtask/src/m6_conformance.rs").read_text())
    if sys.argv[1:]==["--plan"]:
        print(json.dumps({"shard":0,"full_denominator":45,"selected":owned,"commands":[command(g) for g in groups]},sort_keys=True));return
    expected=os.environ.get("EG52_SOURCE_SHA")
    req(re.fullmatch("[0-9a-f]{40}",expected or "") and capture(["git","rev-parse","HEAD"])==expected,"source SHA drift")
    req(not capture(["git","status","--porcelain"]),"dirty tested tree")
    req(capture(["git","rev-parse","HEAD^{tree}"])==os.environ["EG52_SOURCE_TREE"],"source tree drift")
    req(platform.system()=="Linux" and platform.machine()=="x86_64","Linux x86_64 only")
    release=platform.freedesktop_os_release()
    req(release.get("ID")=="ubuntu" and release.get("VERSION_ID")==os.environ["EG52_UBUNTU_VERSION"],"Ubuntu image family drift")
    req(not any(k.startswith(("OXIDEBATCH_POSTGRES", "PGHOST","PGUSER","PGDATABASE","PGPASSWORD","PGSERVICE")) or k in {"DATABASE_URL","SQLX_OFFLINE","OXIDEBATCH_CAMPAIGN_MATRIX","RUSTC_WRAPPER","RUSTC_WORKSPACE_WRAPPER","SCCACHE_DIR"} for k in os.environ),"database/cache wrapper environment present")
    rust=dict(row.split(": ",1) for row in capture(["rustc","-vV"]).splitlines() if ": " in row)
    cargo=capture(["cargo","-V"])
    req(rust["host"]=="x86_64-unknown-linux-gnu" and rust["commit-hash"]==os.environ["EG52_RUSTC_COMMIT"],"compiler identity drift")
    tmp=Path(os.environ["RUNNER_TEMP"]).resolve()
    sandbox=tmp/"m6-db-free";sandbox.mkdir()
    target=sandbox/"target"; payload=sandbox/"payload";payload.mkdir()
    local=dict(os.environ,CARGO_TARGET_DIR=str(target))
    bundle_bytes=0
    records={}; statuses=[]
    for ix,g in enumerate(groups):
        cmd=command(g);start=time.monotonic()
        log=sandbox/f"group-{ix}.jsonl"
        with log.open("w") as f, (sandbox/f"group-{ix}.stderr").open("w") as err:
            ret=subprocess.run(cmd,stdout=f,stderr=err,env=local)
        statuses.append({"index":ix,"package":g[0][0],"selectors":[n for _,n in g],"exit":ret.returncode,"seconds":round(time.monotonic()-start,3)})
        if ret.returncode:
            print(json.dumps(statuses)); raise RuntimeError("compile group failed; no partial bundle")
        seen={}
        for line in log.read_text().splitlines():
            evt=json.loads(line)
            if evt.get("reason")!="compiler-artifact" or not evt.get("profile",{}).get("test") or not evt.get("executable"):continue
            src=base/"crates"/g[0][0]
            req(Path(evt["manifest_path"]).resolve()==(src/"Cargo.toml").resolve(),"unexpected executable Cargo package")
            kinds=evt["target"]["kind"]
            name="__lib" if kinds==["lib"] else evt["target"]["name"] if kinds==["test"] else None
            req(name is not None and (g[0][0],name) in g and name not in seen,"extra/duplicate executable target")
            exe=Path(evt["executable"])
            req(not exe.is_symlink() and exe.resolve().is_relative_to(target.resolve()) and exe.is_file() and (exe.stat().st_mode & stat.S_IXUSR),"unknown executable location or type")
            seen[name]=exe
        req(set(seen)=={n for _,n in g},"missing executable")
        for p,n in g:
            size=seen[n].stat().st_size
            bundle_bytes+=size
            req(bundle_bytes <= (4<<30),"local bundle ceiling exceeded")
            req(shutil.disk_usage(sandbox).free > size+(512<<20),"insufficient space for draft payload")
            dest=payload/(p+"--"+n); shutil.copy2(seen[n],dest)
            dynamic=capture(["readelf","-dW",str(dest)])
            interp=capture(["readelf","-lW",str(dest)])
            req("ELF64" in capture(["readelf","-hW",str(dest)]) and "X86-64" in capture(["readelf","-hW",str(dest)]),"unexpected ELF ABI")
            records[(p,n)]={"package":p,"selector":n,"file":dest.name,"bytes":dest.stat().st_size,"sha256":digest(dest),"needed":re.findall(r'\(NEEDED\).*?\[(.*?)\]',dynamic),"interpreter":re.findall(r'Requesting program interpreter: (.*?)\]',interp),"loader_paths":[l.strip() for l in dynamic.splitlines() if "(RUNPATH)" in l or "(RPATH)" in l]}
    req(len(records)==23 and set(records)==set(owned),"wrong output denominator")
    info={"schema":1,"source":expected,"tree":capture(["git","rev-parse","HEAD^{tree}"]),"lock_sha256":digest(base/"Cargo.lock"),"capturer_sha256":digest(base/"xtask/src/m6_conformance.rs"),"rustc":rust,"cargo":cargo,"profile":"test","features":"package all-features, not workspace unification","glibc":capture(["getconf","GNU_LIBC_VERSION"]),"runner_image":os.environ["ImageVersion"],"distribution":release,"cargo_incremental":os.environ.get("CARGO_INCREMENTAL","default"),"workflow_sha":os.environ["GITHUB_WORKFLOW_SHA"],"run":os.environ["GITHUB_RUN_ID"],"attempt":os.environ["GITHUB_RUN_ATTEMPT"],"shard":0,"full_denominator":45,"groups":statuses,"executables":[records[k] for k in owned]}
    manifest=payload/"manifest.json"; manifest.write_text(json.dumps(info,sort_keys=True,indent=2)+"\n")
    expected_files={r["file"]:r for r in info["executables"]}
    archive=sandbox/"bundle.tar.gz"
    req(shutil.disk_usage(sandbox).free > bundle_bytes+(512<<20),"insufficient space for packaging")
    t=time.monotonic()
    with tarfile.open(archive,"w:gz",compresslevel=1) as out:
        for p in sorted(payload.iterdir()):out.add(p,arcname=p.name,recursive=False)
    pack=time.monotonic()-t
    t=time.monotonic()
    with tarfile.open(archive,"r:gz") as checked:
        members=checked.getmembers()
        req(len(members)==24 and {m.name for m in members}==set(expected_files)|{"manifest.json"} and all(m.isfile() for m in members),"repacked inventory mismatch")
        for m in members:
            with checked.extractfile(m) as f:
                actual=hashlib.file_digest(f,"sha256").hexdigest()
            req(actual==(digest(manifest) if m.name=="manifest.json" else expected_files[m.name]["sha256"]),"repacked binary digest mismatch")
    print(json.dumps({"groups":statuses,"binaries":23,"output_bytes":sum(r["bytes"] for r in info["executables"]),"packed_bytes":archive.stat().st_size,"pack_seconds":round(pack,3),"verify_decompress_seconds":round(time.monotonic()-t,3),"bundle_sha256":digest(archive),"manifest_sha256":digest(manifest)},sort_keys=True))
if __name__=="__main__":main()
