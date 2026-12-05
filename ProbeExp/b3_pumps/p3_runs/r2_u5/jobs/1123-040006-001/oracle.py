#!/usr/bin/env python3
import sys
sys.path.insert(0, '/tmp/scratch/p3/runtime')
from agentdb.agents import job_cli
job_cli('oracle', '/path/to/AgentDB/ProbeExp/b3_pumps/p3_runs/cfe19d2e13/jobs/1123-040006-001', sys.argv[1:])
