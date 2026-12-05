#!/usr/bin/env python3
import sys
sys.path.insert(0, '/tmp/scratch/p3o2/runtime')
from agentdb.agents import job_cli
job_cli('oracle', '/path/to/AgentDB/ProbeExp/b3_pumps/p3o_runs/6ea3b87486/jobs/1126-065342-001', sys.argv[1:])
