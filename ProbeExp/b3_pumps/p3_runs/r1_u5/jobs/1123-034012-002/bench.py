import subprocess, time, sys
S="/path/to/AgentDB/ProbeExp/b3_pumps/stores/agent_s1"
n=int(sys.argv[1]); exes=sys.argv[2:]
sets=[["sensor","2025-01-01"],["","1900-01-01"],["o","2024-06-01"],["zzz","2024-01-01"],["e","2025-12-01"],["valve","2024-09-15"]]
for T in ["32","1"]:
    for p in sets:
        row=[]
        for exe in exes:  # usage: bench.py <runs> <exe>...
            best=1e9
            for _ in range(n):
                t=time.perf_counter(); subprocess.run([exe,S,T]+p,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL); best=min(best,time.perf_counter()-t)
            row.append(f"{best*1000:6.2f}")
        print(f"T={T:>2} {str(p):28}", " ".join(row))
