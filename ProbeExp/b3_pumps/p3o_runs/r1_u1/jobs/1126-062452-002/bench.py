import subprocess,time,sys
S="/path/to/AgentDB/ProbeExp/b3_pumps/stores/agent_s1"
sets=[("R","2025-03-01","2025-09-01"),("I","2024-01-01","2026-01-01"),("F","2024-06-15","2024-07-02"),("M","2023-01-01","2027-01-01")]
for t in (1,32):
    for p in sets:
        b=1e9
        for _ in range(int(sys.argv[1]) if len(sys.argv)>1 else 10):
            s=time.perf_counter(); subprocess.run(["./query",S,str(t),*p],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL); b=min(b,time.perf_counter()-s)
        print(t,p,"%.2f ms"%(b*1000))
