#include <immintrin.h>
#include <sys/mman.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <time.h>
#include <cstdio>
#include <cstdint>
#include <cstdlib>
#include <vector>
#include <thread>
#include <algorithm>
static double now(){ timespec t; clock_gettime(CLOCK_MONOTONIC,&t); return t.tv_sec*1e6+t.tv_nsec/1e3; }
int main(int argc,char**argv){
  int fd=open(argv[1],O_RDONLY); struct stat st; fstat(fd,&st); size_t n=st.st_size/2;
  const uint16_t* p=(const uint16_t*)mmap(nullptr,st.st_size,PROT_READ,MAP_SHARED|MAP_POPULATE,fd,0);
  // selection: 25 random pumps
  srand(7); std::vector<uint16_t> sel; while(sel.size()<25){ uint16_t v=1+rand()%50000; if(std::find(sel.begin(),sel.end(),v)==sel.end()) sel.push_back(v);} std::sort(sel.begin(),sel.end());
  uint32_t smin=sel.front(), span=sel.back()-smin+1;
  std::vector<uint32_t> bm((span+31)/32+1,0); for(auto s:sel){uint32_t o=s-smin; bm[o>>5]|=1u<<(o&31);}
  for(int rep=0;rep<3;rep++){
  // (a) scalar bitmap
  double t0=now(); size_t ca=0;
  for(size_t i=0;i<n;i++){ uint32_t o=(uint32_t)p[i]-smin; if(o<span && (bm[o>>5]>>(o&31)&1)) ca++; }
  double t1=now();
  // (b) gather bitmap
  size_t cb=0; __m512i vmin=_mm512_set1_epi32(smin), vspan=_mm512_set1_epi32(span), v31=_mm512_set1_epi32(31), one=_mm512_set1_epi32(1);
  for(size_t i=0;i+32<=n;i+=32){
    __m512i x=_mm512_loadu_si512(p+i);
    for(int h=0;h<2;h++){
      __m512i v=_mm512_cvtepu16_epi32(h? _mm512_extracti64x4_epi64(x,1):_mm512_castsi512_si256(x));
      __m512i o=_mm512_sub_epi32(v,vmin);
      __mmask16 in=_mm512_cmplt_epu32_mask(o,vspan);
      if(!in) continue;
      __m512i w=_mm512_mask_i32gather_epi32(_mm512_setzero_si512(),in,_mm512_srli_epi32(o,5),bm.data(),4);
      __m512i b=_mm512_srlv_epi32(w,_mm512_and_si512(o,v31));
      __mmask16 m=_mm512_mask_test_epi32_mask(in,b,one);
      cb+=__builtin_popcount(m);
    }
  }
  double t2=now();
  // (c) perfect hash 64 slots
  uint16_t M=0; unsigned seed=12345; int tries=0;
  for(;;){ tries++; seed=seed*1103515245+12345; uint16_t m=(uint16_t)((seed>>8)|1); uint64_t occ=0; bool ok=true; for(auto s:sel){unsigned h=((uint16_t)(s*m))>>10; if(occ>>h&1){ok=false;break;} occ|=1ull<<h;} if(ok){M=m;break;} }
  alignas(64) uint16_t tab[64]; for(int j=0;j<64;j++) tab[j]=sel[0]; for(auto s:sel) tab[((uint16_t)(s*M))>>10]=s;
  // empty slots: sel[0] maps elsewhere unless slot==h(sel[0]) which holds sel[0] itself -> fine
  __m512i T0=_mm512_load_si512(tab), T1=_mm512_load_si512(tab+32), vM=_mm512_set1_epi16(M);
  size_t cc=0;
  double t3=now();
  for(size_t i=0;i+32<=n;i+=32){
    __m512i x=_mm512_loadu_si512(p+i);
    __m512i h=_mm512_srli_epi16(_mm512_mullo_epi16(x,vM),10);
    __m512i c=_mm512_permutex2var_epi16(T0,h,T1);
    __mmask32 m=_mm512_cmpeq_epi16_mask(c,x);
    if(m) cc+=__builtin_popcount(m);
  }
  double t4=now();
  printf("scalar %.0f us (%zu)  gather %.0f us (%zu)  phash %.0f us (%zu, tries %d)\n",t1-t0,ca,t2-t1,cb,t4-t3,cc,tries);
  }
}
