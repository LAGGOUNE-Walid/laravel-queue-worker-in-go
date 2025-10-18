I built a Go-based queue orchestrator that pulls jobs directly from Laravel’s Redis queue and distributes them across persistent PHP processes.

This hybrid approach combines Go’s lightweight concurrency model with Laravel’s powerful job-handling logic.

Architecture Overview

The system is composed of three parts:

Go Worker Orchestrator – manages a pool of persistent PHP worker processes and handles job dispatching concurrently.

Laravel Command (queue:run-job) – receives job payloads via STDIN and executes them without reloading Laravel each time.

Redis Integration – Go continuously fetches queued jobs from Redis and feeds them to available PHP workers.
