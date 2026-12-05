import subprocess,time,sys
S="/path/to/AgentDB/ProbeExp/b3_pumps/stores/agent_s1"
sets=[("R","2025-03-01","2025-09-01"),("I","2024-01-01","2026-01-01"),("M","2023-01-01","2027-01-01")]
for p in sets:
    b=1e9
    for _ in range(15):
        s=time.perf_counter(); subprocess.run(["./query",S,"32",*p],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL); b=min(b,time.perf_counter()-s)
    print(p,"%.3f ms"%(b*1000))
