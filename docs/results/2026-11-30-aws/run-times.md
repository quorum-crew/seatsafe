# Runs of 2026-11-30, Arizona time (America/Phoenix, UTC-7)

Start is when the load began; end is start + warm-up + measured duration, computed from each run's summary.json.

| Step | Repeat | Run | Start | End | Fault (started at) | Screenshot |
|---|---|---|---|---|---|---|
| ramp | 1 | ramp | 14:28:44 | 14:31:28 |  | ramp |
| ramp | 2 | ramp | 14:31:57 | 14:34:41 |  |  |
| ramp | 3 | ramp | 14:35:10 | 14:37:54 |  |  |
| fresh | 1 | fresh | 14:38:38 | 14:39:43 |  | fresh at 80% |
| fresh | 2 | fresh | 14:40:30 | 14:41:35 |  |  |
| fresh | 3 | fresh | 14:42:21 | 14:43:26 |  |  |
| users-10k | 1 | users-10k | 14:44:12 | 14:45:17 |  | users-10k |
| users-10k | 2 | users-10k | 14:46:32 | 14:47:37 |  |  |
| users-10k | 3 | users-10k | 14:48:46 | 14:49:51 |  |  |
| flash | 1 | flash | 14:50:59 | 14:52:04 |  |  |
| flash | 2 | flash | 14:52:49 | 14:53:54 |  |  |
| flash | 3 | flash | 14:54:39 | 14:55:44 |  |  |
| cross-shard | 1 | single-shard | 14:56:29 | 14:57:34 |  |  |
| cross-shard | 1 | cross-20% | 14:58:16 | 14:59:21 |  |  |
| cross-shard | 2 | single-shard | 15:00:08 | 15:01:13 |  |  |
| cross-shard | 2 | cross-20% | 15:01:57 | 15:03:02 |  |  |
| cross-shard | 3 | single-shard | 15:03:49 | 15:04:54 |  |  |
| cross-shard | 3 | cross-20% | 15:05:37 | 15:06:42 |  |  |
| faults | 1 | run 1 | 15:07:31 | 15:08:08 | kill-leader shard 3 shard3-node3 (15:07:37) |  |
| faults | 1 | run 2 | 15:08:59 | 15:09:36 | pause-leader shard 1 shard1-node1 (15:09:12) |  |
| faults | 1 | run 3 | 15:10:27 | 15:11:04 | partition shard 3 shard3-node2 (15:10:42) |  |
| faults | 1 | run 4 | 15:11:55 | 15:12:32 | none  (15:12:08) |  |
| faults | 1 | run 5 | 15:13:22 | 15:13:59 | kill-leader coordinator coord-1 (15:13:34) |  |
| faults | 1 | run 6 | 15:14:45 | 15:15:22 | pause-leader coordinator coord-2 (15:14:57) |  |
| faults | 1 | run 7 | 15:16:13 | 15:16:50 | partition coordinator coord-1 (15:16:22) |  |
| faults | 1 | run 8 | 15:17:44 | 15:18:21 | none  (15:17:57) |  |
| faults | 1 | run 9 | 15:19:15 | 15:19:52 | az-outage coord-1,router-1,shard1-node1,shard2-node1,shard3-node1 (zone us-east-1a) (15:19:23) |  |
| faults | 2 | run 1 | 15:20:39 | 15:21:16 | kill-leader shard 3 shard3-node2 (15:20:53) | shard kill-leader |
| faults | 2 | run 2 | 15:22:10 | 15:22:47 | pause-leader shard 1 shard1-node3 (15:22:17) |  |
| faults | 2 | run 3 | 15:23:38 | 15:24:15 | partition shard 3 shard3-node3 (15:23:44) |  |
| faults | 2 | run 4 | 15:25:09 | 15:25:46 | none  (15:25:20) |  |
| faults | 2 | run 5 | 15:26:40 | 15:27:17 | kill-leader coordinator coord-2 (15:26:51) |  |
| faults | 2 | run 6 | 15:28:03 | 15:28:40 | pause-leader coordinator coord-1 (15:28:17) |  |
| faults | 2 | run 7 | 15:29:31 | 15:30:08 | partition coordinator coord-2 (15:29:42) |  |
| faults | 2 | run 8 | 15:31:02 | 15:31:39 | none  (15:31:08) |  |
| faults | 2 | run 9 | 15:32:33 | 15:33:10 | az-outage coord-3,router-3,shard1-node3,shard2-node3,shard3-node3 (zone us-east-1c) (15:32:41) | az-outage |
| faults | 3 | run 1 | 15:33:57 | 15:34:34 | kill-leader shard 3 shard3-node3 (15:34:03) |  |
| faults | 3 | run 2 | 15:35:29 | 15:36:06 | pause-leader shard 3 shard3-node1 (15:35:41) |  |
| faults | 3 | run 3 | 15:36:57 | 15:37:34 | partition shard 2 shard2-node1 (15:37:05) |  |
| faults | 3 | run 4 | 15:38:28 | 15:39:05 | none  (15:38:36) |  |
| faults | 3 | run 5 | 15:39:55 | 15:40:32 | kill-leader coordinator coord-3 (15:40:01) |  |
| faults | 3 | run 6 | 15:41:18 | 15:41:55 | pause-leader coordinator coord-3 (15:41:24) |  |
| faults | 3 | run 7 | 15:42:46 | 15:43:23 | partition coordinator coord-1 (15:42:53) |  |
| faults | 3 | run 8 | 15:44:18 | 15:44:55 | none  (15:44:29) |  |
| faults | 3 | run 9 | 15:45:49 | 15:46:26 | az-outage coord-1,router-1,shard1-node1,shard2-node1,shard3-node1 (zone us-east-1a) (15:45:57) |  |
| coord-700-load | 1 | single-shard | 15:47:20 | 15:48:25 |  |  |
| coord-700-load | 1 | cross-20% | 15:49:07 | 15:50:12 |  |  |
| coord-700-faults | 1 | run 1 | 15:51:07 | 15:51:44 | kill-leader shard 3 shard3-node1 (15:51:13) |  |
| coord-700-faults | 1 | run 2 | 15:52:38 | 15:53:15 | pause-leader shard 1 shard1-node3 (15:52:51) |  |
| coord-700-faults | 1 | run 3 | 15:54:06 | 15:54:43 | partition shard 3 shard3-node2 (15:54:20) |  |
| coord-700-faults | 1 | run 4 | 15:55:37 | 15:56:14 | none  (15:55:50) |  |
| coord-700-faults | 1 | run 5 | 15:57:07 | 15:57:44 | kill-leader coordinator coord-1 (15:57:19) |  |
| coord-700-faults | 1 | run 6 | 15:58:30 | 15:59:07 | pause-leader coordinator coord-2 (15:58:42) |  |
| coord-700-faults | 1 | run 7 | 15:59:58 | 16:00:35 | partition coordinator coord-3 (16:00:07) |  |
| coord-700-faults | 1 | run 8 | 16:01:26 | 16:02:03 | none  (16:01:39) |  |
| coord-700-faults | 1 | run 9 | 16:02:53 | 16:03:30 | az-outage coord-1,router-1,shard1-node1,shard2-node1,shard3-node1 (zone us-east-1a) (16:03:01) |  |
| pipeline-ab | 1 | pipeline-off | 16:04:24 | 16:05:29 |  | pipeline pair, off |
| pipeline-ab | 1 | pipeline-on | 16:06:14 | 16:07:19 |  | pipeline pair, on |
| pipeline-ab | 2 | pipeline-off | 16:08:05 | 16:09:10 |  |  |
| pipeline-ab | 2 | pipeline-on | 16:09:57 | 16:11:02 |  |  |
| pipeline-ab | 3 | pipeline-off | 16:11:48 | 16:12:53 |  |  |
| pipeline-ab | 3 | pipeline-on | 16:13:39 | 16:14:44 |  |  |
| follower-reads | 1 | reads-leader | 16:15:31 | 16:16:36 |  |  |
| follower-reads | 1 | reads-follower | 16:18:21 | 16:19:26 |  |  |
| follower-reads | 2 | reads-leader | 16:21:07 | 16:22:12 |  |  |
| follower-reads | 2 | reads-follower | 16:23:54 | 16:24:59 |  |  |
| follower-reads | 3 | reads-leader | 16:26:41 | 16:27:46 |  |  |
| follower-reads | 3 | reads-follower | 16:29:27 | 16:30:32 |  |  |
| shards | 1 | shards-1 | 16:32:24 | 16:33:29 |  |  |
| shards | 1 | shards-2 | 16:34:15 | 16:35:20 |  |  |
| shards | 1 | shards-3 | 16:36:06 | 16:37:11 |  |  |
| shards | 2 | shards-1 | 16:38:00 | 16:39:05 |  |  |
| shards | 2 | shards-2 | 16:39:51 | 16:40:56 |  |  |
| shards | 2 | shards-3 | 16:41:42 | 16:42:47 |  |  |
| shards | 3 | shards-1 | 16:43:36 | 16:44:41 |  |  |
| shards | 3 | shards-2 | 16:45:27 | 16:46:32 |  |  |
| shards | 3 | shards-3 | 16:47:19 | 16:48:24 |  |  |
| single-node | 1 | replicas-1 | 16:49:09 | 16:50:14 |  |  |
| single-node | 1 | replicas-3 | 16:51:00 | 16:52:05 |  |  |
| single-node | 2 | replicas-1 | 16:52:49 | 16:53:54 |  |  |
| single-node | 2 | replicas-3 | 16:54:40 | 16:55:45 |  |  |
| single-node | 3 | replicas-1 | 16:56:30 | 16:57:35 |  |  |
| single-node | 3 | replicas-3 | 16:58:21 | 16:59:26 |  |  |
