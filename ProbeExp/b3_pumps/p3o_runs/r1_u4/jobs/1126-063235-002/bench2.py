import subprocess,time,sys,os
S="/path/to/AgentDB/ProbeExp/b3_pumps/stores/agent_s1"
exe=sys.argv[1]; n=int(sys.argv[2]); t=sys.argv[3]; args=sys.argv[4:]
best=1e9; ts=[]
for i in range(n):
    a=time.perf_counter(); subprocess.run([exe,S,t]+args,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL); d=time.perf_counter()-a; ts.append(d)
ts.sort()
print(t, os.environ.get("U4_RPT",""), "min %.3f med %.3f ms"%(ts[0]*1000, ts[len(ts)//2]*1000))
