"""Fault injection and cluster inspection for the experiments.

``Faults`` kills, stops, pauses, slows down and partitions Valkey Cluster nodes of the local
Docker Compose environment, finds the node serving a client and waits for a stable cluster;
every operation is recorded in the events file of the run. Command line: ``python -m srpr.faults``.
"""

from srpr.faults.cluster import Node, NodeState, Topology, local_nodes
from srpr.faults.docker import CommandError, Docker, FaultError
from srpr.faults.injector import ClusterUnstable, Faults

__all__ = [
    "ClusterUnstable",
    "CommandError",
    "Docker",
    "FaultError",
    "Faults",
    "Node",
    "NodeState",
    "Topology",
    "local_nodes",
]
