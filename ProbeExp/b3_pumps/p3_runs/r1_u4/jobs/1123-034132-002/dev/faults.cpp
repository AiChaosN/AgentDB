#include <sys/mman.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <time.h>
#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <vector>
static double now(){ timespec t; clock_gettime(CLOCK_MONOTONIC,&t); return t.tv_sec*1e6+t.tv_nsec/1e3; }
#ifndef MADV_POPULATE_READ
#define MADV_POPULATE_READ 22
#endif
int main(int argc,char**argv){
  const char* path=argv[1]; int mode=atoi(argv[2]);
  int fd=open(path,O_RDONLY); struct stat st; fstat(fd,&st); size_t n=st.st_size;
  double t0=now();
  unsigned long s=0;
  if(mode==3){ // pread into small buffer
    std::vector<char> buf(256*1024);
    for(size_t off=0;off<n;off+=buf.size()){ ssize_t r=pread(fd,buf.data(),buf.size(),off); for(ssize_t i=0;i<r;i+=64) s+=buf[i]; }
  } else {
    char* p=(char*)mmap(nullptr,n,PROT_READ,MAP_SHARED|(mode==1?MAP_POPULATE:0),fd,0);
    double t1=now();
    if(mode==2) madvise(p,n,MADV_POPULATE_READ);
    double t2=now();
    for(size_t i=0;i<n;i+=64) s+=p[i];
    double t3=now();
    fprintf(stderr,"mmap %.0f populate %.0f touch %.0f us\n",t1-t0,t2-t1,t3-t2);
  }
  double t4=now();
  printf("%s mode %d total %.0f us (%lu)\n",path,mode,t4-t0,s);
}
