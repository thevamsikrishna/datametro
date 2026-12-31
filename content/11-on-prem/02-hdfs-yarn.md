---
title: HDFS and YARN
level: intermediate
minutes: 40
summary: Explain how HDFS stores and protects files, how YARN shares a cluster, and find out why a job is waiting or a cluster is unhealthy.
---

## The problem

A retailer keeps five years of order events: 400 TB. No single server they can buy is a sensible home for that. Reading it all at 1 GB per second would take more than four days.

So they use 60 ordinary servers together. That brings three new questions:

1. Which machine holds which piece of a file?
2. What happens when a disk dies? With hundreds of disks, that is routine.
3. Fifty people want to run jobs. Who gets the CPU and memory?

Hadoop answers the first two with **HDFS**, the Hadoop Distributed File System. It answers the third with **YARN**, Yet Another Resource Negotiator. Apache Hadoop is still released: version 3.5.0 came out in April 2026. Many companies run an older version from a vendor such as Cloudera, so check yours.

## HDFS: files cut into blocks

HDFS cuts each file into **blocks** of 128 MB (`dfs.blocksize`) and stores every block on three machines (`dfs.replication`). Both numbers are defaults and can be changed per file.

Two kinds of server do this:

- **DataNodes** hold the blocks on their disks. There are many.
- The **NameNode** holds the list: folders, file names, permissions, and which blocks make a file. It keeps this list in memory. It never touches the file's bytes.

A 300 MB file becomes three blocks: 128, 128 and 44 MB. The last block uses only 44 MB of disk, not 128. With three copies that is 9 block copies and 900 MB in total.

```flow
{"title":"Writing one block","nodes":[{"id":"client","label":"Client","col":0,"row":1,"detail":"Your job or the `hdfs dfs -put` command. It asks where to write, then sends bytes straight to a DataNode."},{"id":"nn","label":"NameNode (active)","col":1,"row":0,"detail":"Checks permission, picks three DataNodes, records the change in its edit log. Metadata only. All of it sits in memory, so very many small files are a problem."},{"id":"d1","label":"DataNode 1, rack A","col":2,"row":1,"detail":"First copy. If the client itself runs on a DataNode, the first copy goes on that same machine."},{"id":"d2","label":"DataNode 7, rack B","col":3,"row":1,"detail":"Second copy, on a different rack. If rack A loses its switch, the data is still there."},{"id":"d3","label":"DataNode 9, rack B","col":4,"row":1,"detail":"Third copy, on the same rack as the second. This keeps traffic between racks low."},{"id":"sb","label":"NameNode (standby)","col":2,"row":0,"detail":"Follows the active one through edit logs shared on JournalNodes. It can take over if the active one dies. Automatic takeover must be switched on; it is off by default."}],"edges":[["client","nn","where?"],["client","d1","bytes"],["d1","d2","copy"],["d2","d3","copy"],["nn","sb","edit log"]]}
```

Reading works the same way: the client asks the NameNode for block locations, then reads from the nearest copy. File data never flows through the NameNode, which is why one NameNode can serve a large cluster.

**When a machine dies.** Each DataNode reports to the NameNode every 3 seconds. After a bit more than 10 minutes of silence, the NameNode treats it as dead. It then tells other DataNodes to make new copies of the blocks that have too few. No person has to act for one failed disk.

**What HDFS is bad at.** A file has one writer at a time. You can add to the end or cut it, but you cannot change a row in the middle. HDFS is built for large scans, not for looking up one order.

### Three copies are expensive

400 TB of data needs 1,200 TB of disk. For old data that is rarely read, **erasure coding** is cheaper. It splits data into parts and adds calculated parity parts. With the default policy `RS-6-3-1024k`, 6 data parts get 3 parity parts, so any 3 can be lost. The extra space is 50% and not 200%.

The price is more network and CPU work, at least 9 DataNodes, and no normal append. An administrator sets it on a folder, and only new files follow it. Use it for large, cold files.

### The small files problem

Every file and block needs an entry in the NameNode's memory. 1 TB stored as 128 MB files is about 8,000 files. Stored as 100 KB files it is about 10 million. That fills the NameNode, and every job must open 10 million files. The cure is always the same: write fewer, larger files, and merge small ones.

## Commands you will use every day

```bash
hdfs dfs -mkdir -p /data/orders/dt=2026-12-29
hdfs dfs -put orders.parquet /data/orders/dt=2026-12-29/
hdfs dfs -ls /data/orders
hdfs dfs -du -h /data/orders              # size of each folder
hdfs dfs -count -h /data/orders           # folders, files, bytes: finds small files
hdfs dfsadmin -report                     # health and free space per DataNode
hdfs fsck /data/orders -files -blocks     # missing or damaged blocks
```

`-du` prints two sizes: the data once, and the space used by all copies. People often report the wrong one. `-put` fails if the file already exists; `-put -f` overwrites it.

Deleted files go to a **trash** folder only if the admin turned it on. The default for `fs.trash.interval` is `0`, which means off. Check before you rely on it. For real protection use **snapshots**, read-only pictures of a folder. They copy no blocks, so taking one is quick.

```bash
hdfs dfsadmin -allowSnapshot /data/orders      # an administrator does this once
hdfs dfs -createSnapshot /data/orders before_cleanup
# get one day back after a mistake
hdfs dfs -cp /data/orders/.snapshot/before_cleanup/dt=2026-12-29 /data/orders/
```

## YARN: sharing the machines

YARN gives out **containers**. This is not a Docker container by default. It is a share: so much memory and so many CPU cores on one machine.

- The **ResourceManager** decides who gets what. One is active for the cluster.
- A **NodeManager** runs on each worker. It starts containers and stops those that use too much memory.
- An **ApplicationMaster** belongs to one application. It asks for containers and follows the tasks. For Spark in cluster mode, the driver runs inside it.

```steps
{"title":"A Spark job on YARN","steps":[{"title":"Submit","text":"The client sends the application to a **queue**.","code":"spark-submit --master yarn --deploy-mode cluster \\\n  --queue etl --num-executors 10 \\\n  --executor-memory 8g --executor-cores 4 daily_orders.py"},{"title":"ACCEPTED","text":"The ResourceManager has the application, but its first container has not started. Jobs that wait for a full queue stay in this state."},{"title":"First container","text":"YARN starts the ApplicationMaster on some worker. The state becomes RUNNING, even if no real work has started."},{"title":"Ask for more","text":"It asks for 10 containers. Each needs 8 GB plus Spark's extra memory of 10%, so about 8.8 GB. This is above YARN's default maximum of 8 GB, so the cluster must allow larger containers."},{"title":"Work near the data","text":"YARN tries to place containers on machines that already hold the blocks. Reading a local disk saves network."},{"title":"Finish","text":"Containers are given back. If log aggregation is on, the logs are copied to HDFS and you can read them later.","code":"yarn logs -applicationId application_1735440000000_0042 | less"}]}
```

### Queues

The default scheduler is the **CapacityScheduler**. It divides the cluster into queues. Each queue has a guaranteed share and may borrow free space up to a maximum.

```xml
<!-- capacity-scheduler.xml: three teams share one cluster -->
<configuration>
  <property><name>yarn.scheduler.capacity.root.queues</name><value>etl,bi,adhoc</value></property>
  <property><name>yarn.scheduler.capacity.root.etl.capacity</name><value>50</value></property>
  <property><name>yarn.scheduler.capacity.root.etl.maximum-capacity</name><value>80</value></property>
  <property><name>yarn.scheduler.capacity.root.bi.capacity</name><value>30</value></property>
  <property><name>yarn.scheduler.capacity.root.adhoc.capacity</name><value>20</value></property>
  <property><name>yarn.scheduler.capacity.root.adhoc.maximum-capacity</name><value>40</value></property>
</configuration>
```

Percentages on one level must add up to 100. Here `adhoc` can grow to 40% on a quiet night but cannot take the whole cluster. One surprise: `user-limit-factor` is 1 by default, so **one user** cannot use more than the queue's own share, even when the cluster is empty.

### "My job is stuck in ACCEPTED"

Work through this list in order:

1. `yarn application -list -appStates ACCEPTED,RUNNING` shows who else is in the queue.
2. `yarn queue -status etl` shows how full the queue is.
3. Is the space for ApplicationMasters used up? By default only 10% of the resources may be used for them. Many tiny jobs reach that limit while the cluster looks empty.
4. Are nodes unhealthy? By default a worker stops using a disk that is more than 90% full. When too few good disks are left, the node takes no new work.

A container that is simply too large is a different case. `yarn.scheduler.maximum-allocation-mb` is 8192 by default, and a larger request is refused with an error. It does not wait.

> **Interview:** "HDFS and YARN run on the same machines. Why?" To move the program to the data and save network. Cloud storage gives up that closeness. In return, storage and compute can grow separately.

## In production

- **Run two or more NameNodes** with at least three JournalNodes. The NameNode's list is the most valuable data in the cluster: without it, the blocks are nameless pieces.
- **Three copies are not a backup.** A wrong `-rm -r` removes all three. Use snapshots, plus a copy on another cluster or in cloud storage made with `hadoop distcp`.
- **Keep free space.** Jobs need room for temporary files, and a dead node's blocks need somewhere to go. Set an alert well before 90%.
- **Tell Hadoop about racks.** Without a rack script, all nodes look like one rack and all three copies can sit behind one switch.
- **Set quotas** per folder, for space and for number of files. The second one stops small file floods.
- **Turn on log aggregation.** `yarn.log-aggregation-enable` is `false` by default. Without it, logs stay on the workers and are hard to find.

## Common mistakes

- **Blaming HDFS for a waiting job.** Symptom: ACCEPTED for an hour. Fix: that is YARN. Check the queue and the ApplicationMaster limit.
- **Millions of small files.** Symptom: slow listings, long NameNode restarts. Fix: `hdfs dfs -count`, then merge files and fix the writer.
- **Raising heap but not overhead.** Symptom: YARN stops a container for exceeding memory limits. Fix: raise `spark.executor.memoryOverhead`, or use fewer cores per executor.
- **Counting raw disk as space for data.** Symptom: a "1.2 PB" cluster is full at 400 TB. Fix: divide by the replication factor and keep a reserve.
- **Using `-skipTrash` by habit.** Symptom: a wrong path is gone for good. Fix: take a snapshot before a large delete.

## Practice

```exercise
{"task":"A 260 MB file is stored with 128 MB blocks and replication 3. How many blocks, how many block copies and how much disk? Then the same for 2,600 files of 100 KB each (also 260 MB in total). What changed?","hint":"Round up per file, not in total. The last block uses only its real size.","solution":"One file: 260 / 128 rounded up = 3 blocks, 9 copies, 780 MB of disk.\n2,600 small files: 1 block each = 2,600 blocks, 7,800 copies, still 780 MB of disk.\nThe disk use is the same. The NameNode now has 2,600 files and 2,600 blocks to remember, not 1 file and 3 blocks, and a job needs far more open calls.","lang":"text"}
```

```exercise
{"task":"A cluster has 20 workers, each with 100 GB of memory for YARN. Queue `etl` has capacity 50 and maximum 80. (1) How much memory is guaranteed to etl? (2) How much can the queue reach by borrowing? (3) One user runs a job in etl on an empty cluster and gets only 1,000 GB. Why?","hint":"Total memory first. Then look at user-limit-factor.","solution":"Total: 20 x 100 = 2,000 GB.\n(1) 50% = 1,000 GB guaranteed.\n(2) 80% = 1,600 GB at most.\n(3) user-limit-factor is 1 by default, so a single user stops at the queue's configured share, even when the rest is idle. Raise it to 1.6 if one user should reach the maximum.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"A client reads a 10 GB file. What passes through the NameNode?","options":["The whole file","The first block only","Only the list of blocks and where they are"],"answer":2,"why":"The NameNode answers metadata questions. The bytes come directly from DataNodes."},{"q":"With replication 3 and racks configured, where do the copies go?","options":["One on one rack, two on another rack","All three on different racks","All three on the writer's rack"],"answer":0,"why":"This survives the loss of a rack and sends only one copy across racks. Three racks would need more traffic between racks for each write."},{"q":"Why are 10 million tiny files a problem?","options":["Each tiny file uses a full 128 MB on disk","HDFS refuses files under 1 MB","The NameNode must keep every file and block in memory, and jobs must open each one"],"answer":2,"why":"A small file uses only its own size on disk. The cost is in metadata and in opening files."},{"q":"A job stays in ACCEPTED while the cluster looks half empty. Which cause fits?","options":["The replication factor is too low","The queue has used its limit for ApplicationMasters","The input file is damaged"],"answer":1,"why":"Only 10% may go to ApplicationMasters by default. Many small applications fill it. A damaged file would fail a running job."},{"q":"Which statement about erasure coding is right?","options":["It uses less disk than three copies but costs more CPU and network","It is the default for all new files","It protects against a wrong delete"],"answer":0,"why":"RS-6-3 adds 50% and not 200%. Files are replicated unless their folder has an erasure coding policy, and a delete removes the data either way."}]
```

```cards
[{"q":"NameNode","a":"Keeps the names, permissions and block lists of all files in memory. Does not serve file contents."},{"q":"DataNode","a":"Stores blocks and reports to the NameNode every 3 seconds."},{"q":"Default block size and replication","a":"128 MB and 3."},{"q":"Erasure coding RS-6-3","a":"6 data parts plus 3 parity parts. Survives 3 losses with 50% extra space."},{"q":"YARN container","a":"A share of memory and CPU on one worker, with the process that uses it."},{"q":"ResourceManager, NodeManager, ApplicationMaster","a":"Cluster-wide referee, agent on each worker, coordinator of one application."},{"q":"What does ACCEPTED mean?","a":"The application is waiting for its first container. Look at the queue."},{"q":"HDFS snapshot","a":"A read-only picture of a folder. Protects against wrong deletes, not against losing the cluster."}]
```

## Sources

- [Apache Hadoop releases](https://hadoop.apache.org/releases.html)
- [HDFS architecture](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)
- [HDFS high availability with the Quorum Journal Manager](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)
- [HDFS erasure coding](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HDFSErasureCoding.html)
- [YARN CapacityScheduler](https://hadoop.apache.org/docs/current/hadoop-yarn/hadoop-yarn-site/CapacityScheduler.html)
- [YARN commands](https://hadoop.apache.org/docs/current/hadoop-yarn/hadoop-yarn-site/YarnCommands.html)
