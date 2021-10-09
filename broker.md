# 聊聊kafka-2：Broker架构
* [二、Broker架构](#2)
    * [2.1 ZoooKeeper节点信息](#2.1)
    * [2.2 GroupCoordinator](#2.2)
        * [2.2.1 rebalance](#2.2.1)
        * [2.2.2 Coordinator分配](#2.2.2)
    * [2.3 高可用保障](#2.3)


```
基于kafka-2.8.0
```

<h1 id="2">二、Broker架构</h1>

![](https://github.com/cyfonly/kafka-read/blob/main/pictures/broker.png)

<h2 id="2.1">2.1 ZoooKeeper节点信息</h2>  
网上搜索 “kafka 2.8.0”，在首页会出现一堆文章说 2.8.0版本的kafka已经去除了对Zookeeper的依赖，如：  

![](https://github.com/cyfonly/kafka-read/blob/main/pictures/cutzk.png)

<font color='red'>实际上，2.8.0中的“去ZooKeeper”只是抢险体验，并不是正式发布的版本特性，尚不能用于生产环境：</font>

![](https://github.com/cyfonly/kafka-read/blob/main/pictures/kip500.png)

因此，在本人部署的kafka 2.8.0 版本中，依然需要依赖ZooKeeper。  

以下为注册到ZooKeeper的主要节点及内容：
```
- cluster
    - id : {"version":"1","id":"7Ht2-UpxSB6LVJ0JvyWczQ"}
- controller_epoch : 20
- controller : {"version":1,"brokerid":0,"timestamp":"1629706148984"}
- brokers
    - ids
        - 0
        - 1 : {"features":{},"listener_security_protocol_map":{"PLAINTEXT":"PLAINTEXT"},"endpoints":["PLAINTEXT://10.177.114.203:9092"],"jmx_port":-1,"port":9092,"host":"10.177.114.203","version":5,"timestamp":"1629706148296"}
    - topics
        - topic1
        - topic 2
        - topicN
            - partitions
                - 0
                - 1
                - N
                    - state : {"controller_epoch":22,"leader":0,"version":1,"leader_epoch":7,"isr":[0]}
        - __consumer_offsets : {"partitions":{"44":[0],"45":[2],"46":[1],"47":[0],"48":[2],"49":[1],"10":[1],"11":[0],"12":[2],"13":[1],"14":[0],"15":[2],"16":[1],"17":[0],"18":[2],"19":[1],"0":[2],"1":[1],"2":[0],"3":[2],"4":[1],"5":[0],"6":[2],"7":[1],"8":[0],"9":[2],"20":[0],"21":[2],"22":[1],"23":[0],"24":[2],"25":[1],"26":[0],"27":[2],"28":[1],"29":[0],"30":[2],"31":[1],"32":[0],"33":[2],"34":[1],"35":[0],"36":[2],"37":[1],"38":[0],"39":[2],"40":[1],"41":[0],"42":[2],"43":[1]},"topic_id":"ZEKacRD4Qle8L5OrQyGDbw","adding_replicas":{},"removing_replicas":{},"version":3}
            - partitions
                - 0
                - ......
                - 49
                    - state : {"controller_epoch":24,"leader":-1,"version":1,"leader_epoch":37,"isr":[1]}
        - __transaction_state
            - partitions
                - 0
                - ......
                - 49
                    - state : {"controller_epoch":26,"leader":1,"version":1,"leader_epoch":0,"isr":[1]}
- zookeeper
    - config : server.0=10.177.114.203:2888:3888:participant
               server.1=10.177.102.174:2888:3888:participant
               server.2=10.177.114.204:2888:3888:participant
               version=0
```
<font color='red'>值得注意的是：</font>
```
1、kafka将offset存储到系统topic中（即上面 __consumer_offsets），默认分区数量为50
2、Server端通过GroupCoordinator对消费者进行管理
```

<h2 id="2.2">2.2 GroupCoordinator</h2>
每个Broker上都有一个GroupCoordinator实例，管理 consumer 的 rebalance 和 offset。

<h3 id="2.2.1">2.2.1 rebalance</h3>
以下情况会进行rebalance：  

- 有新的consumer加入
- 旧的consumer挂了
- consumer调用unsubscrible()，取消topic的订阅
- GroupCoordinator挂了，集群选举出新的GroupCoordinator
- topic的partition数量变化


**PS：具体的分区策略见《Consumer源码解析》。**

下面来说说为什么kafka摈弃了之前通过ZooKeeper来管理consumer和offset信息，而选择在server端实现GroupCoordinator来管理：
```
之前的方案中，每次增加/删除group下的consumer实例，会在ZooKeeper中注册/删除对应的临时节点，并强制所在的consumer group启动rebalance。
（1）这种方式很容易引发“羊群效应”，造成集群内容大量的调整；
（2）由于每个consumer单独通过ZooKeeper判断Broker和consumer宕机，由于ZooKeeper的“脑裂”特性，同一时刻不同consumer通过ZooKeeper看到的表现可能是不一样，这就可能会造成很多不正确的rebalance尝试；
（3）由于consumer彼此独立，每个consumer都不知道其他consumer是否rebalance成功，可能会导致consumer group消费不正确。
```

<h3 id="2.2.2">2.2.2 Coordinator分配</h3>
对于每一个Consumer Group，Kafka集群为其从broker集群中选择一个broker作为其GroupCoordinator。（ConsumerCoordinator是KafkaConsumer的一个成员，只负责与GroupCoordinator通信）

选择GroupCoordinator的实现如下：
```
abs(GroupId.hashCode()) % NumPartitions = N
partition-N 所在的leader就是该group对应的GroupCoordinator
```

<font color='red'>partition的分配策略和分配结果其实是由client决定的，而不是由coordinator决定的。</font>


![](https://github.com/cyfonly/kafka-read/blob/main/pictures/joingroup.png)
![](https://github.com/cyfonly/kafka-read/blob/main/pictures/syncgroup.png)


为什么要在consumer中选一个leader出来，进行分配，而不是由coordinator直接分配呢？

关于这个, Kafka的官方文档有详细的分析。其中一个重要原因是为了灵活性：如果让server分配，一旦需要新的分配策略，server集群要重新部署，这对于已经在线上运行的集群来说，代价是很大的；而让client分配，server集群就不需要重新部署了。

<h2 id="2.3">2.3 高可用保障</h2>
kafka通过以下几方面保障服务和消息可靠性：  

**partition**

kafka 集群由多个 Broker组成，当创建topic时，将topic划分成多个partition，partition均匀分布在Broker上。


**replication**

也就是副本机制，每个partition都可以由多个replica。其中有一个leader负责消息的读写，其他为follower负责消息同步备份。通过Producer端的 ``acks`` 参数可以设定想要的确认级别，如果设置为 “all”，那么写入的消息会等所有follower都完成写入后再返回响应。

![](https://github.com/cyfonly/kafka-read/blob/main/pictures/partition.png)

![](https://github.com/cyfonly/kafka-read/blob/main/pictures/followerfetch.png)


**leader failover**

为了权衡性能和消息可靠性，往往不会将 ``acks`` 设置为 “all”。另外，机器本身也可能存在宕机的情况，因此无法完全保证 follower 和 leader 的数据是完全一致的。这个时候就需要 ISR 来解决了。

ISR（in-sync replicas）是一个动态列表，记录了保持数据同步的follower列表（见上面ZooKeeper节点 ``/brokers/.../state`` 内容）。ISR 里面的所有 replica 都跟上了 leader，只有 ISR 里面的成员才能选为 leader。

对于 f+1 个 replica，一个 partition 可以在容忍 f 个 replica 失效的情况下保证消息不丢失。


**rebalance**

详见 GroupCoordinator#rebalance  部分，不再赘述。


**数据持久化**

kafka会把消息落盘持久化，即便已经消费完成也不会立即删除，消息的删除策略由以下参数控制：
- log.retention.hours
- log.retention.bytes

**PS：详见《集群部署-核心配置》章节。**

在kafka日志文件中，消息数据以segment为单位进行存储，每个segment包含以下四个文件：
- 00000000000000000000.index
  位移索引文件
- 00000000000000000000.log
  日志文件
- 00000000000000000000.timeindex
  时间戳索引文件
- 00000000000000000000.txnindex
  事务索引文件