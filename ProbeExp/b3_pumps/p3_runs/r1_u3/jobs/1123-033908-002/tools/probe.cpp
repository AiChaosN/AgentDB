#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"
#include <chrono>
using namespace agentdb;
static double ms(){return std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now().time_since_epoch()).count();}
int main(int, char** argv){
  double t0=ms();
  Store st=Store::open(argv[1]);
  double t1=ms();
  auto&R=st.table("reading"); auto&rs=R.col("r_state"); auto&rp=R.col("r_power"); auto&pu=R.col("r_pump");
  const uint8_t*s=(const uint8_t*)rs.data; const uint16_t*p=(const uint16_t*)rp.data; const uint16_t*q=(const uint16_t*)pu.data;
  uint64_t nR=0,nZ=0,nA=0; uint64_t pagesA=0; int64_t lastpg=-1; uint64_t maxgap=0,last=0;
  for(uint64_t i=0;i<R.rows;i++){nR+=s[i]=='R';nZ+=p[i]==0; if(s[i]=='R'&&p[i]==0){nA++; int64_t pg=(i*2)/4096; if(pg!=lastpg){pagesA++;lastpg=pg;} if(i-last>maxgap)maxgap=i-last; last=i;}}
  double t2=ms();
  printf("open %.3f ms scan %.3f ms rows %lu R %lu zero %lu anom %lu r_pump pages touched %lu of %lu maxgap %lu\n",t1-t0,t2-t1,R.rows,nR,nZ,nA,pagesA,R.rows*2/4096,maxgap);
  uint64_t zb=0; for(uint64_t b=0;b<R.nblocks;b++) zb+= rp.zmin(b)<=0; printf("blocks with zmin<=0: %lu/%lu\n",zb,R.nblocks);
  for(int c=0;c<256;c++) if(rs.counts[c]) printf("state %c %lu\n",c,rs.counts[c]);
}
