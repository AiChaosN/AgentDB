// bench N prog args... : runs prog N times (stdout/stderr -> /dev/null), prints min and median wall ms
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/wait.h>
static double now(){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec*1e3+t.tv_nsec/1e6;}
static int cmp(const void*a,const void*b){double x=*(double*)a,y=*(double*)b;return x<y?-1:x>y;}
int main(int argc,char**argv){int n=atoi(argv[1]);double*t=malloc(n*sizeof(double));
 for(int i=0;i<n;i++){double t0=now();pid_t p=fork();if(!p){int fd=open("/dev/null",O_WRONLY);dup2(fd,1);dup2(fd,2);execv(argv[2],argv+2);_exit(127);}
 int st;waitpid(p,&st,0);t[i]=now()-t0;if(!WIFEXITED(st)||WEXITSTATUS(st)){fprintf(stderr,"exit %d\n",WEXITSTATUS(st));return 1;}}
 qsort(t,n,sizeof(double),cmp);printf("min %.3f  med %.3f ms\n",t[0],t[n/2]);return 0;}
