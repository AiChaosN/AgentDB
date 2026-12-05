#!/usr/bin/env python3
import sys
sys.path.insert(0, '/tmp/scratch/p3/runtime')
from agentdb.agents import job_cli
job_cli('oracle', '/path/to/AgentDB/ProbeExp/b3_pumps/p3_runs/0677bad8a5/jobs/1123-033611-001', sys.argv[1:])
