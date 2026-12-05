#!/usr/bin/env python3
import sys
sys.path.insert(0, '/tmp/scratch/p3o/runtime')
from agentdb.agents import job_cli
job_cli('oracle', '/path/to/AgentDB/ProbeExp/b3_pumps/p3o_runs/c4a08d7f60/jobs/1126-062423-002', sys.argv[1:])
