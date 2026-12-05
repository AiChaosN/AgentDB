import numpy as np, os, re, sys
SRC="/path/to/AgentDB/ProbeExp/b3_pumps/stores/agent_s1"
meta=open(SRC+"/meta.txt").read().splitlines()
def colinfo(line):
    return dict(kv.split('=',1) for kv in line.split()[1:])
def load(t,c,info):
    w=int(info['width']); dt={1:np.uint8,2:np.uint16,4:np.uint32,8:np.uint64}[w]
    return np.fromfile(f"{SRC}/{t}/{c}.data",dtype=dt).astype(np.int64)+int(info['base'])
def make(name, spec, perm_seed=None):
    # spec: (table,col) -> (width, base_mode) base_mode 'zero' or 'min'
    out=f"teststores/{name}"; os.makedirs(out+"/pump",exist_ok=True); os.makedirs(out+"/reading",exist_ok=True)
    lines=[]; table=None; perm=None
    for line in meta:
        if line.startswith("table"):
            table=colinfo(line)['name']; lines.append(line); continue
        if not line.startswith("col"): lines.append(line); continue
        info=colinfo(line); c=info['name']
        if table not in ("pump","reading") or c not in ("p_id","p_site","r_pump","r_day","r_flow","r_pressure","r_power"):
            lines.append(line); continue
        if info['enc']=='seq':
            vals=np.arange(int(info['min']),int(info['max'])+1,dtype=np.int64)
        else: vals=load(table,c,info)
        if table=="reading" and perm_seed is not None:
            if perm is None: perm=np.random.default_rng(perm_seed).permutation(len(vals))
            vals=vals[perm]
            if c=="r_day": line=re.sub(r'sorted=1','sorted=0',line)
        w,bm=spec.get((table,c),(None,None))
        if w is None and info['enc']=='seq' and not (table=="reading" and perm_seed is not None):
            lines.append(line); continue
        if w is None: w=int(info['width']) or 4; bm='zero' if int(info['min'])>=0 else 'min'
        base=0 if bm=='zero' else int(vals.min())
        dt={1:np.uint8,2:np.uint16,4:np.uint32,8:np.uint64}[w]
        (vals-base).astype(dt).tofile(f"{out}/{table}/{c}.data")
        line=re.sub(r'enc=\w+','enc=for',line); line=re.sub(r'width=\d+',f'width={w}',line); line=re.sub(r'base=-?\d+',f'base={base}',line)
        if table=="reading" and perm_seed is not None and c!="r_day":
            line=re.sub(r'sorted=1','sorted=0',line); line=re.sub(r'strict=1','strict=0',line); line=re.sub(r'dense=1','dense=0',line)
        lines.append(line)
    open(out+"/meta.txt","w").write("\n".join(lines)+"\n")
make("v1", {("reading","r_pump"):(4,'zero'),("pump","p_site"):(4,'zero'),("reading","r_day"):(4,'min'),("reading","r_flow"):(8,'zero'),("reading","r_pressure"):(4,'min'),("pump","p_id"):(4,'zero')})
make("v2", {("reading","r_pump"):(2,'min')}, perm_seed=7)
make("v3", {("reading","r_pump"):(8,'min'),("pump","p_site"):(8,'min'),("reading","r_power"):(8,'min')})
