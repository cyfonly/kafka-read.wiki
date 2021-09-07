#聊聊kafka-4：Consumer源码解析

---
<font size='4'><center><B>Author： 成云峰 &nbsp; 2021/8/27</B></center></font>  

[ToC]

```
基于kafka-2.8.0
```

## 四、Consumer

### 4.2.1 核心参数

<font color='blue' size='4'><B>enable.auto.commit</B></font>
默认为true，表示由Consumer客户端自动提交offset。
对于有较强 “精确处理一次” 语义需求的用户来说，最好将该参数设置为 false，由用户自行处理位移提交问题。

<font color='blue' size='4'><B>auto.commit.interval.ms</B></font>
自动提交commit的时间间隔。

<font color='blue' size='4'><B>fetch.max.bytes</B></font>
控制单次从broker fetch 消息的的最大字节数。

<font color='blue' size='4'><B>max.partition.fetch.bytes</B></font>
控制单次从broker fetch 消息时单个partition中取得的消息最大字节数。

<font color='blue' size='4'><B>max.poll.records</B></font>
控制单次 poll 调用返回的最大消息记录数，即业务逻辑上每次需要处理的数量。

<font color='blue' size='4'><B>auto.offset.reset</B></font>
用于控制Consumer消费消息的策略，有三个取值：
- earliest
- latest
- none

具体效果如下：
```
1、如果存在已经提交的offest时，不管设置为earliest 或者latest，都会从已经提交的offest处开始消费

2、如果不存在已经提交的offest时，earliest 表示从头开始消费，latest 表示从最新的数据消费（也就是新产生的数据）

3、none：topic各分区都存在已提交的offset时，从提交的offest处开始消费；只要有一个分区不存在已提交的offset，则抛出异常
```


<font color='blue' size='4'><B>session.timeout.ms</B></font>
GroupCoordinator检测consumer发生崩溃所需的时间。一个consumer group里面的某个consumer挂掉了，最长需要 ``session.timeout.ms`` 秒检测出来。


<font color='blue' size='4'><B>heartbeat.interval.ms</B></font>
每个consumer 都会根据 ``heartbeat.interval.ms`` 参数指定的时间周期性地向GroupCoordinator 发送 hearbeat，GroupCoordinator 会给各个consumer响应，若发生了 rebalance，各个consumer收到的响应中会包含 REBALANCE_IN_PROGRESS 标识，这样各个consumer就知道已经发生了rebalance，同时 GroupCoordinator 也知道了各个consumer的存活情况。

这个值必须设置的小于 ``session.timeout.ms``，因为：
当 consumer由于某种原因不能发 heartbeat 到 GroupCoordinator 时，并且时间超过      ``session.timeout.ms``时，就会认为该consumer已退出，它所订阅的partition会分配到同一group 内的其它的consumer上。

通常设置的值要低于session.timeout.ms的1/3。（默认值是：3000ms）

<font color='red'>以上两个参数的区别与联系：</font>
```
session.timeout.ms是个"逻辑"指标，它指定了一个阈值---10秒，在这个阈值内如果coordinator未收到consumer的任何消息，那coordinator就认为consumer挂了。

而heartbeat.interval.ms是个"物理"指标，它告诉consumer要每3秒给coordinator发一个心跳包，heartbeat.interval.ms越小，发的心跳包越多，它是会影响发TCP包的数量的，产生了实际的影响，这也是我为什么将之称为"物理"指标的原因。
```  


<font color='blue' size='4'><B>connections.max.idle.ms</B></font>
这是一个容易忽略的参数。经常有用户抱怨在生产环境下周期性地观测到请求平均处理时间在飘升，这很有可能是因为 Kafka 会定期地关闭空闲 Socket 连接导致下次 consumer 处理请求时需要重新创建连向 broker 的 Socket 连接 。

当前默认值是 9min，如果用户实际环境中不在乎这些Socket资源开销，比较推荐设置该参数值为-1 ，即不要关闭这些空闲连接。


<font color='blue' size='4'><B>isolation.level</B></font>
参数用来配置消费者的事务隔离级别，默认是``read_uncommitted``。






### 4.2.2 KafkaConsumer()

![avatar](/consumerarch.jpeg)

<font size='4' color='blue'><B>client.id</B></font>

如果没有指定 ``client.id``，则根据以下规则自动生成：
```
String groupInstanceIdPart = groupInstanceId != null ? groupInstanceId : CONSUMER_CLIENT_ID_SEQUENCE.getAndIncrement() + "";
String generatedClientId = String.format("consumer-%s-%s", groupId, groupInstanceIdPart);
configs.put("client.id", generatedClientId);
```

<font size='4' color='blue'><B>SubscriptionState</B></font>

设置 offsetReset 策略（具体作用请看上面 ``auto.offset.reset`` 参数说明）并实例化 SubscriptionState：
```
OffsetResetStrategy offsetResetStrategy = OffsetResetStrategy.valueOf(config.getString("auto.offset.reset").toUpperCase(Locale.ROOT));
this.subscriptions = new SubscriptionState(logContext, offsetResetStrategy);
```

SubscriptionState 用于跟踪消费者的主题、分区、消费位移。

SubscriptionState 中 PartitionState 对象保存了topic分区的分配信息：
``SubscriptionState.java``
```
private final PartitionStates<SubscriptionState.TopicPartitionState> assignment;
```

PartitionStates 使用一个 LinkedHashMap 保存 topic分区 对应的状态信息：
``PartitionStates``
```
private final LinkedHashMap<TopicPartition, S> map = new LinkedHashMap();
```


``TopicPartitionState``
```
private static class TopicPartitionState {
        private SubscriptionState.FetchState fetchState;
        private SubscriptionState.FetchPosition position;
        private Long highWatermark;
        private Long logStartOffset;
        private Long lastStableOffset;
        private boolean paused = false;
        private OffsetResetStrategy resetStrategy;
        private Long nextRetryTimeMs;
        private Integer preferredReadReplica;
        private Long preferredReadReplicaExpireTimeMs;
```

topic分区对应的状态信息包含:
- FetchState
  - INITIALIZING
  - FETCHING
  - AWAIT_RESET
  - AWAIT_VALIDATION

    处于 ``FETCHING``状态是有效的。

- FetchPosition
  - offset
  - offsetEpoch
  - currentLeader

此外，我们能够关注到三个 Long 类型的对象：``highWatermark`` 、``logStartOffset`` 和 ``lastStableOffset``。这三个对象是做什么的呢？  

- <B>logStartOffset</B>
日志文件的起始偏移量，等于第一个日志segment的 baseOffset，但这并不是绝对的，logStartOffset 的值可以通过 DeleteRecordsRequest 请求(比如使用 KafkaAdminClient 的 deleteRecords()方法、使用 ``kafka-delete-records.sh`` 脚本、日志的清理和截断等操作进行修改。

- <B>lastStableOffset</B>
这是read_committed 级别的consumer能消费到的最大位置。
对于同一个TopicPartition，其offset小于LSO的所有transactional message的状态都已确定，要不就是committed，要不就是aborted。而broker对于read_committed的consumer，只提供offset小于lastStableOffset的消息。这样就避免了consumer收到状态不确定的消息。

- <B>highWatermark</B>
这是read_uncommitted 级别的consumer能消费到的最大位置。
小于highWatermark值的所有消息都被认为是“已备份”的（replicated）。
```
如果没有HW这个概念，一个分区的Leader副本中只要有消息了，就能够被消费者消费掉。
那么就可能存在这样一个问题：消费者拉取到了一批Leader副本上面最新的消息之后，Leader副本所在机器宕机了，这批消息还没有同步到ISR集合中的其他机器上面。
这时候消费者消费了消息，进行了偏移量提交，与此同时新选举出来的Leader副本，新写入了一批消息。
就可能存在因为消息者消费了一批失败的消息，导致偏移量比预想中的大，进而导致新写入的这批消息将不能被消费掉，造成消息丢失。    

因此，Kafka设置HW这样一个概念来避免上面列举情况下的消息丢失。
因为根据HW的定义，我们知道HW机制严格保证了所有Broker上面某个唯一偏移量之前的消息是一样的。
这样新写入的消息还不能被立即消费，即使这时候宕机了，偏移量最多也只能更新到HW代表的偏移量，
这时新的Leader副本有消息写入，也能够从HW代表的偏移量开始消费，不会存在偏移量比预想中的大，导致消息不能被消费的情况发生。
```

<font color='red'>highWatermark 和 lastStableOffset 的区别如下：</font>
```
在开启Kafka事务时，生产者发送了若干消息（比如msg1、msg2、msg3）到broker中，如果生产者没有提交事务（执行commitTransaction）：
（1）对于isolation.level = read_committed的消费者而言是看不到这些消息的
（2）对于isolation.level = read_uncommitted则可以看到。
```

- <B>logEndOffset</B>
这个是在 ReplicaState中的一个对象，拿出来一起说。
它表示日志末端位移，下一条待写入消息offset，partition的log最后一条消息offset+1。注意是下一条消息！也就是说，如果LEO=10，那么表示该副本保存了10条消息，位移值范围是[0, 9]。
partition对应ISR中 LEO=highWatermark。

<font color='red'>计算 lag 时，不同隔离级别的计算方式不同：</font>
```
synchronized Long partitionLag(TopicPartition tp, IsolationLevel isolationLevel) {
    SubscriptionState.TopicPartitionState topicPartitionState = this.assignedState(tp);
    if (isolationLevel == IsolationLevel.READ_COMMITTED) {
        return topicPartitionState.lastStableOffset == null ? null : topicPartitionState.lastStableOffset - topicPartitionState.position.offset;
    } else {
        return topicPartitionState.highWatermark == null ? null : topicPartitionState.highWatermark - topicPartitionState.position.offset;
    }
}
```

以上几个对象之间的关系如下图：

![avatar](/positions.png)



<font size='4' color='blue'><B>ConsumerNetworkClient</B></font>

实例化ConsumerNetworkClient，对NetworkClient的封装，实现网络IO。（参考KafkaProducer章节）
```
this.client = new ConsumerNetworkClient(logContext, netClient, this.metadata, this.time, this.retryBackoffMs, config.getInt("request.timeout.ms"), heartbeatIntervalMs);
```

<font size='4' color='blue'><B>ConsumerPartitionAssignor</B></font>

实例化 ConsumerPartitionAssignor，用于给Consumer分配分区:
```
this.assignors = PartitionAssignorAdapter.getAssignorInstances(config.getList("partition.assignment.strategy"), config.originals(Collections.singletonMap("client.id", this.clientId)));      
```
一个分区只能被同一个消费组（ConsumerGroup）内的一个消费者消费，而分区分配逻辑基于分区分配策略来实施。例如：

![avatar](/consumerAssign.png)

分区分配策略通过 ``partition.assignment.strategy`` 设置，总共有以下几种：
- <font color='blue'><B>RangeAssignor</B></font>（默认值）  

RangeAssignor策略的原理是按照消费者总数和分区总数进行整除运算来获得一个跨度，然后将分区按照跨度进行平均分配，以保证分区尽可能均匀地分配给所有的消费者。  

对于每一个topic，RangeAssignor策略会将消费组内所有订阅这个topic的消费者按照名称的字典序排序，然后为每个消费者划分固定的分区范围，如果不够平均分配，那么字典序靠前的消费者会被多分配一个分区。  

假设n=分区数/消费者数量，m=分区数%消费者数量，那么前m个消费者每个分配n+1个分区，后面的（消费者数量-m）个消费者每个分配n个分区。
```
// 计算每个consumer分配的分区数
int numPartitionsPerConsumer = numPartitionsForTopic / consumersForTopic.size();
// 额外有一些consumer会多分配一些
int consumersWithExtraPartition = numPartitionsForTopic % consumersForTopic.size();
List<TopicPartition> partitions = AbstractPartitionAssignor.partitions(topic, numPartitionsForTopic);
int i = 0;

for(int n = consumersForTopic.size(); i < n; ++i) {
    // 第i个Consumer分配到的分区的index
    int start = numPartitionsPerConsumer * i + Math.min(i, consumersWithExtraPartition);
    // 第i个Consumer分配到的分区数
    int length = numPartitionsPerConsumer + (i + 1 > consumersWithExtraPartition ? 0 : 1);
    ((List)assignment.get(((MemberInfo)consumersForTopic.get(i)).memberId)).addAll(partitions.subList(start, start + length));
}
```
假设消费组内有2个消费者C0和C1，都订阅了主题t0和t1，并且每个主题都有4个分区，那么所订阅的所有分区可以标识为：t0p0、t0p1、t0p2、t0p3、t1p0、t1p1、t1p2、t1p3。最终的分配结果为：
```
消费者C0：t0p0、t0p1、t1p0、t1p1
消费者C1：t0p2、t0p3、t1p2、t1p3
```
这样分配的很均匀，那么此种分配策略能够一直保持这种良好的特性呢？我们再来看下另外一种情况。假设上面例子中2个主题都只有3个分区。最终的分配结果为：
```
消费者C0：t0p0、t0p1、t1p0、t1p1
消费者C1：t0p2、t1p2
```
<font color='red'>可以明显的看到这样的分配并不均匀，如果将类似的情形扩大，有可能会出现部分消费者过载的情况。</font>

- <font color='blue'><B>RoundRobinAssignor</B></font>  

RoundRobinAssignor策略的原理是将消费组内所有消费者以及消费者所订阅的所有topic的partition按照字典序排序，然后通过轮询方式逐个将分区以此分配给每个消费者。

如果同一个消费组内所有的消费者的订阅信息都是相同的，那么RoundRobinAssignor策略的分区分配会是均匀的。举例，假设消费组中有3个消费者C0、C1和C2，都订阅了主题t0和t1，并且每个主题都有4个分区。最终的分配结果为：
```
消费者C0：t0p0、t0p3、t1p2
消费者C1：t0p1、t1p0、t1p3
消费者C1：t0p2、t1p1
```

可以看到，在Consumer订阅相同的多个Topic的情况下，分配到的分区数的差值不会超过1。

对于订阅组内消费者订阅Topic不一致的情况：假设有三个消费者分别为C0、C1、C2，有3个Topic T0、T1、T2，分别拥有1、2、3个分区，并且C0订阅T0，C1订阅T0和T1，C2订阅T0、T1、T2，那么RoundRobinAssignor的分配结果如下：
![avatar](/rrassign.jpeg)

<font color='red'>看上去分配已经尽量的保证均衡了，不过可以发现C2承担了4个分区的消费而C1订阅了T1，是不是把T1P1交给C1消费能更加的均衡呢？</font>


- <font color='blue'><B>StickyAssignor</B></font>

无论是RangeAssignor，还是RoundRobinAssignor，当前的分区分配算法都没有考虑上一次的分配结果。

如果发生分区重分配，那么对于同一个分区而言有可能之前的消费者和新指派的消费者不是同一个，对于之前消费者进行到一半的处理还要在新指派的消费者中再次复现一遍，这显然很浪费系统资源。

StickyAssignor 策略如同其名称中的 “sticky” 一样，让分配策略具备一定的“粘性”，尽可能地让前后两次分配相同，进而减少系统资源的损耗以及其它异常情况的发生。


StickyAssignor分区策略遵循以下原则：
```
1、分区的分配要尽可能的均匀
2、分区的分配尽可能的与上次分配的保持相同
当两者发生冲突时，第一个目标优先于第二个目标
```
假设消费组内有3个消费者：C0、C1和C2，它们都订阅了4个主题：t0、t1、t2、t3，并且每个主题有2个分区。最终的分配结果如下：
```
消费者C0：t0p0、t1p1、t3p0
消费者C1：t0p1、t2p0、t3p1
消费者C2：t1p0、t2p1
```
这样初看上去似乎与采用RoundRobinAssignor策略所分配的结果相同，但事实是否真的如此呢？再假设此时消费者C1脱离了消费组，那么消费组就会执行再平衡操作，进而消费分区会重新分配。如果采用RoundRobinAssignor策略，那么此时的分配结果如下：
```
消费者C0：t0p0、t1p0、t2p0、t3p0
消费者C2：t0p1、t1p1、t2p1、t3p1
```
如分配结果所示，RoundRobinAssignor策略会按照消费者C0和C2进行重新轮询分配。而如果此时使用的是StickyAssignor策略，那么分配结果为：
```
消费者C0：t0p0、t1p1、t3p0、t2p0
消费者C2：t1p0、t2p1、t0p1、t3p1
```

![avatar](/stickyAssign.jpeg)

可以看到分配结果中保留了上一次分配中对于消费者C0和C2的所有分配结果，并将原来消费者C1的“负担”分配给了剩余的两个消费者C0和C2，最终C0和C2的分配还保持了均衡。

这时我们回到上面 RoundRobinAssignor 小节红色字体的问题，在订阅组内消费者订阅Topic不一致的情况下，StickyAssignor 会是什么样的分配策略呢？
- 有3个Consumer：C0、C1、C2
- 3个Topic：T0、T1、T2，它们分别有1、2、3个分区
- C0订阅T0；C1订阅T0、T1；C2订阅T0、T1、T2

![avatar](/stickyAssign2.jpeg)

从分配结果可以看出，StickyAssignor 是比 RangeAssignor 和RoundRobinAssignor更好的分配方式（当然它的实现也更加的复杂）。


<font size='4' color='purple'><B>ConsumerCoordinator</B></font>

实例化ConsumerCoordinator。ConsumerCoordinator 负责和 GroupCoordinator（server端）通讯，例如在leader选举、入组、分区分配等过程。
消费者的 ConsumerCoordintor 只是和服务端的 GroupCoordinator 通信的介质，GroupCoordinator的解析请参考《Broker架构》章节中的描述。
```
this.coordinator = !this.groupId.isPresent() ? null : new ConsumerCoordinator(groupRebalanceConfig, logContext, this.client, this.assignors, this.metadata, this.subscriptions, this.metrics, metricGrpPrefix, this.time, enableAutoCommit, config.getInt("auto.commit.interval.ms"), this.interceptors, config.getBoolean("internal.throw.on.fetch.stable.offset.unsupported"));
```

<font size='4' color='purple'><B>Fetcher</B></font>

实例化Fetcher。KafkaConsumer 通过 Fetcher 从 Broker 获取消息，Fetcher的主要工作就是发送FetchRequest请求，获取指定的消息集合，处理FetchResponse，更新消费位置。(底层通过网络组件 NetworkClient 和 Broker 完成交互)

```
this.fetcher = new Fetcher(logContext, this.client, config.getInt("fetch.min.bytes"), config.getInt("fetch.max.bytes"), config.getInt("fetch.max.wait.ms"), config.getInt("max.partition.fetch.bytes"), config.getInt("max.poll.records"), config.getBoolean("check.crcs"), config.getString("client.rack"), this.keyDeserializer, this.valueDeserializer, this.metadata, this.subscriptions, this.metrics, metricsRegistry, this.time, this.retryBackoffMs, this.requestTimeoutMs, isolationLevel, apiVersions);
```

更多细节可以往下看 poll() 方法的源码章节。


### 4.2.3 subscribe()
``
KafkaConsumer.java
``
```
public void subscribe(Collection<String> topics, ConsumerRebalanceListener listener) {
    // 判断客户端是否关闭
    this.acquireAndEnsureOpen();

    try {
        // 判断是否有group.id
        this.maybeThrowInvalidGroupIdException();
        if (topics == null) {
            throw new IllegalArgumentException("Topic collection to subscribe to cannot be null");
        }

        if (topics.isEmpty()) {
            // topic为空，则取消所有订阅
            this.unsubscribe();
        } else {
            Iterator var3 = topics.iterator();

            String topic;
            do {
                if (!var3.hasNext()) {
                    // 判断是否有assignor
                    this.throwIfNoAssignorsConfigured();

                    // 清理已经完成分区分配的、未包含在本次订阅topic列表中的topic消息
                    this.fetcher.clearBufferedDataForUnassignedTopics(topics);
                    this.log.info("Subscribed to topic(s): {}", Utils.join(topics, ", "));
                    
                    // 发起订阅
                    if (this.subscriptions.subscribe(new HashSet(topics), listener)) {
                        // 更新元信息（设置needPartialUpdate=true）
                        this.metadata.requestUpdateForNewTopics();
                    }

                    return;
                }

                topic = (String)var3.next();
            } while(topic != null && !topic.trim().isEmpty());

            throw new IllegalArgumentException("Topic collection to subscribe to cannot contain null or empty topic");
        }
    } finally {
        this.release();
    }
}
```

### 4.2.4 poll()
```
private ConsumerRecords<K, V> poll(Timer timer, boolean includeMetadataInTimeout) {

    // KafkaConsumer非线程安全，需要保障只有一个线程操作，并判断当前consumer是否被关闭
    this.acquireAndEnsureOpen();

    try {
        this.kafkaConsumerMetrics.recordPollStart(timer.currentTimeMs());

        // 判断是否订阅了topic
        if (this.subscriptions.hasNoSubscriptionOrUserAssignment()) {
            throw new IllegalStateException("Consumer is not subscribed to any topics or assigned any partitions");
        } else {

            // 执行获取数据的逻辑，直到超时或者获取到数据
            do {

                // 判断ConsumerNetworkClient是否已经被唤醒
                this.client.maybeTriggerWakeup();
                if (includeMetadataInTimeout) {
                    
                    // 判断是否需要更新分区分配元信息
                    this.updateAssignmentMetadataIfNeeded(timer, false);
                } else {
                    while(!this.updateAssignmentMetadataIfNeeded(this.time.timer(9223372036854775807L), true)) {
                        this.log.warn("Still waiting for metadata");
                    }
                }

                // 拉取消息
                Map<TopicPartition, List<ConsumerRecord<K, V>>> records = this.pollForFetches(timer);

                /** 如果拉取到消息，在返回之前先执行以下操作：
                    fetcher#sendFetches方法发送获取消息的请求：
                        1、这么做的目的是在用户下一次进行poll操作之前先将获取消息的请求发送出去
                        2、这样网络操作和就可以和用户处理消息的逻辑并行，降低延迟
                    client#hasPendingRequests判断是否还有未从客户端发送出去的请求
                **/
                if (!records.isEmpty()) {
                    if (this.fetcher.sendFetches() > 0 || this.client.hasPendingRequests()) {
                        this.client.transmitSends();
                    }

                    // interceptors处理数据
                    ConsumerRecords var4 = this.interceptors.onConsume(new ConsumerRecords(records));
                    return var4;
                }
            } while(timer.notExpired());

            ConsumerRecords var8 = ConsumerRecords.empty();
            return var8;
        }
    } finally {
        this.release();
        this.kafkaConsumerMetrics.recordPollEnd(timer.currentTimeMs());
    }
}
```

首先是校验逻辑，在poll之前如果没有进行topic的订阅或分区的分配，poll操作将抛出异常。

接着是poll的核心逻辑：
- 在一个循环体中通过 pollForFetches 执行获取数据的逻辑，跳出循环的条件是超时或者获取到数据  
- fetcher#sendFetches方法发送获取消息的请求
- client#hasPendingRequests 判断是否还有未从客户端发送出去的请求
- 最后由 ``client#poll`` 执行真正的网络IO操作

poll时如果拿到数据了，会将剩余的请求发送出去来实现pipelining的目的。

我们再来看看 pollForFetches 方法。
```
private Map<TopicPartition, List<ConsumerRecord<K, V>>> pollForFetches(Timer timer) {
    long pollTimeout = this.coordinator == null ? timer.remainingMs() : Math.min(this.coordinator.timeToNextPoll(timer.currentTimeMs()), timer.remainingMs());
    Map<TopicPartition, List<ConsumerRecord<K, V>>> records = this.fetcher.fetchedRecords();
    if (!records.isEmpty()) {
        return records;
    } else {
        this.fetcher.sendFetches();
        if (!this.cachedSubscriptionHashAllFetchPositions && pollTimeout > this.retryBackoffMs) {
            pollTimeout = this.retryBackoffMs;
        }

        this.log.trace("Polling for fetches with timeout {}", pollTimeout);
        Timer pollTimer = this.time.timer(pollTimeout);
        this.client.poll(pollTimer, () -> {
            return !this.fetcher.hasAvailableFetches();
        });
        timer.update(pollTimer.currentTimeMs());
        return this.fetcher.fetchedRecords();
    }
}
```
主要流程如下：
- 调用 fetcher.fetchedRecords() 获取通过上面提到的异步操作拉取回来的消息数据，如果有的话直接返回（不超过 ``max.poll.records``）
- 如果没有已拉取回来的消息数据，则调用 fetcher.sendFetches() 准备拉取请求。
- 通过 ConsumerNetworkClient#send 发送拉取请求。

来看看 ``fetcher.sendFetches()``。  

这个方法完成了从服务端拉取消息的动作，主要使用了Fetcher和ConsumerNetworkClient两个组件。Fetcher负责准备好拉取消息的request、处理response，并且把消息转化为对调用者友好的格式。ConsumerNetworkClient负责发送请求、接收响应，也就是网络IO工作。
```
public synchronized int sendFetches() {
    this.sensors.maybeUpdateAssignment(this.subscriptions);

    // 准备好请求，然后由client执行发送
    Map<Node, FetchRequestData> fetchRequestMap = this.prepareFetchRequests();
    Iterator var2 = fetchRequestMap.entrySet().iterator();

    while(var2.hasNext()) {
        Entry<Node, FetchRequestData> entry = (Entry)var2.next();
        final Node fetchTarget = (Node)entry.getKey();
        final FetchRequestData data = (FetchRequestData)entry.getValue();
        Builder request = Builder.forConsumer(this.maxWaitMs, this.minBytes, data.toSend()).isolationLevel(this.isolationLevel).setMaxBytes(this.maxBytes).metadata(data.metadata()).toForget(data.toForget()).rackId(this.clientRackId);

        // 通过 ConsumerNetworkClient 执行发送
        RequestFuture<ClientResponse> future = this.client.send(fetchTarget, request);

        this.nodesWithPendingFetchRequests.add(((Node)entry.getKey()).id());
        future.addListener(new RequestFutureListener<ClientResponse>() {
            public void onSuccess(ClientResponse resp) {
                synchronized(Fetcher.this) {
                    try {
                        FetchResponse<Records> response = (FetchResponse)resp.responseBody();

                        ......

                        Set<TopicPartition> partitions = new HashSet(response.responseData().keySet());
                        Fetcher.FetchResponseMetricAggregator metricAggregator = new Fetcher.FetchResponseMetricAggregator(Fetcher.this.sensors, partitions);
                        Iterator var7 = response.responseData().entrySet().iterator();

                        while(var7.hasNext()) {
                            Entry<TopicPartition, PartitionData<Records>> entry = (Entry)var7.next();
                            TopicPartition partition = (TopicPartition)entry.getKey();
                            org.apache.kafka.common.requests.FetchRequest.PartitionData requestData = (org.apache.kafka.common.requests.FetchRequest.PartitionData)data.sessionPartitions().get(partition);

                            ......

                            long fetchOffset = requestData.fetchOffset;
                            PartitionData<Records> partitionData = (PartitionData)entry.getValue();
                            
                            Iterator<? extends RecordBatch> batches = ((Records)partitionData.records()).batches().iterator();
                            short responseVersion = resp.requestHeader().apiVersion();

                            //将取回的消息放入到 completedFetches
                            Fetcher.this.completedFetches.add(Fetcher.this.new CompletedFetch(partition, partitionData, metricAggregator, batches, fetchOffset, responseVersion));
                        }

                        Fetcher.this.sensors.fetchLatency.record((double)resp.requestLatencyMs());
                    } finally {
                        Fetcher.this.nodesWithPendingFetchRequests.remove(fetchTarget.id());
                    }

                }
            }

            public void onFailure(RuntimeException e) {
                ......
            }
        });
    }

    return fetchRequestMap.size();
}
```
在 prepareFetchRequests() 方法中，会遍历 nextInLineRecords 和 completedFetches 看是否包含当前请求的topicPartition信息，如果没有则准备好相应的请求。其中：
- <B>completedFetches</B>：每个FetchResponse首先会转换成CompletedFetch对象进入此队列缓存，此时并未解析消息。
- <B>nextInLineRecords</B>：保存了FetchResponse解析之后的结果集。

此时我们可以再回过头去看 fetcher.fetchedRecords() 的过程：
```
public Map<TopicPartition, List<ConsumerRecord<K, V>>> fetchedRecords() {
    Map<TopicPartition, List<ConsumerRecord<K, V>>> fetched = new HashMap();
    Queue<Fetcher<K, V>.CompletedFetch> pausedCompletedFetches = new ArrayDeque();
    int recordsRemaining = this.maxPollRecords;

    try {
        while(recordsRemaining > 0) {
            if (this.nextInLineFetch != null && !this.nextInLineFetch.isConsumed) {
                if (this.subscriptions.isPaused(this.nextInLineFetch.partition)) {
                    this.log.debug("Skipping fetching records for assigned partition {} because it is paused", this.nextInLineFetch.partition);
                    pausedCompletedFetches.add(this.nextInLineFetch);
                    this.nextInLineFetch = null;
                } else {
                    List<ConsumerRecord<K, V>> records = this.fetchRecords(this.nextInLineFetch, recordsRemaining);
                    if (!records.isEmpty()) {
                        TopicPartition partition = this.nextInLineFetch.partition;
                        List<ConsumerRecord<K, V>> currentRecords = (List)fetched.get(partition);
                        if (currentRecords == null) {
                            fetched.put(partition, records);
                        } else {
                            List<ConsumerRecord<K, V>> newRecords = new ArrayList(records.size() + currentRecords.size());
                            newRecords.addAll(currentRecords);
                            newRecords.addAll(records);
                            fetched.put(partition, newRecords);
                        }

                        recordsRemaining -= records.size();
                    }
                }
            } else {
                Fetcher<K, V>.CompletedFetch records = (Fetcher.CompletedFetch)this.completedFetches.peek();
                if (records == null) {
                    break;
                }

                if (records.notInitialized()) {
                    try {
                        this.nextInLineFetch = this.initializeCompletedFetch(records);
                    } catch (Exception var12) {
                        PartitionData<Records> partition = records.partitionData;
                        if (fetched.isEmpty() && (partition.records() == null || ((Records)partition.records()).sizeInBytes() == 0)) {
                            this.completedFetches.poll();
                        }

                        throw var12;
                    }
                } else {
                    this.nextInLineFetch = records;
                }

                this.completedFetches.poll();
            }
        }
    } catch (KafkaException var13) {
        if (fetched.isEmpty()) {
            throw var13;
        }
    } finally {
        this.completedFetches.addAll(pausedCompletedFetches);
    }

    return fetched;
}
```
可以看到 fetchedRecords() 先会从 nextInLineRecords 取消息，没有的话再从 completedFetches 取消息并加工处理。


### 4.2.5 close()
如果设置了 ``enable.auto.commit = true``，那么在 ``close`` 的时候会自动提交所有已消费但未commit的offset。

```
public void close(Timer timer) {
    this.client.disableWakeups();

    try {
        this.maybeAutoCommitOffsetsSync(timer);
        ......
    } finally {
        super.close(timer);
    }
}

private void maybeAutoCommitOffsetsSync(Timer timer) {
    if (this.autoCommitEnabled) {
        Map allConsumedOffsets = this.subscriptions.allConsumed();
        ......
    }
}
```
