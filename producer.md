# 聊聊kafka-3：Producer源码解析
* [三、Producer源码解析](#3)
    * [3.1 核心参数](#3.1)
    * [3.2 KafkaProducer()](#3.2)
    * [3.3 send()](#3.3)
    * [3.4 事务](#3.4)
        * [3.4.1 相关参数](#3.4.1)
        * [3.4.2 状态机](#3.4.2)



```
基于kafka-2.8.0
```

<h1 id="3">三、Producer源码解析</h1>

<h2 id="3.1">3.1 核心参数</h2>  

**acks**  

用于控制Producer生产消息的持久性。

当 producer 发送一条消息给 Kafka 集群时，这条消息会被发送到指定 topic 分区 leader 所在的 broker 上，producer 等待从该 leader broker 返回消息的写入结果（有超时时间）以确定消息被成功提交。

显然，leader broker 何时返回写入结果给 producer 就是需要仔细考虑的问题了，这会直接影响消息的持久性和 producer 端的吞吐量。

``acks`` 指定了在给 producer 发送响应前， leader broker 必须要确保己成功写入该消息的副本数 。
- acks=0
生产者不会等待kafka的响应。由于不接收发送结果，因此在这种情况下 producer.send 的回调也就完全失去了作用，即用户无法通过回调机制感知任何发送过程中的失败，所以 acks=0 时 producer 并不保证消息会被成功发送。
- acks=1
这个配置意味着leader broker把这条消息写到本地日志文件后就返回响应，不会等待集群中其他机器的成功响应。
- acks=all
这个配置意味着leader会等待所有的follower同步完成（写入各自的本地日志）。这个确保消息不会丢失，除非kafka集群中所有机器挂掉。这是最强的可用性保证。

**retries**  

配置为大于0的值的话，客户端会在消息发送失败时重新发送。

**max.in.flight.requests.per.connection**  

指定了producer收到服务器响应之前可以发送多少个消息。它的值越高，将会消耗更多的内存，不过也会提升吞吐量。
设置为1，可以保证消息是按照发送的顺序写入服务器（即使发生了重试）。

**特别需要注意以上两个参数之间的相互影响，如下：**
```
kafka可以保证一个分区内的消息是有序的，如果生产者按照一定的顺序发送消息，那么broker会按照这个顺序将他们写到分区中，消费者也会按照同样的顺序消费他们。

但是，如果设置了retries大于1，而设置了max.in.flight.requests.per.connection也是大于1的数（比如是2），那么。当消息批次1发送之后，尚未收到服务器的响应，此时消息批次2也被发送。但是，消息批次1失败了，消息批次2成功了，那么此时由于retries设置了大于1的数，所以出发了重试机制，那么消息批次1开始进行重试发送，此时假设消息批次1发送成功了，那么这样的话，尽管消息发送的顺序是：消息批次1 -> 消息批次2，但是最终服务端的顺序确实消息批次2 -> 消息批次1。顺序被打乱了。

所以如果对于顺序有着严格要求，最好将 max.in.flight.requests.per.connection 设置为1，将retries设置大于1的数。这样即使发生重试，也不会打乱消息的先后顺序。
```  

**buffer.memory**  

kafka设计为异步发送架构：通过KafkaProducer发送出去的消息都是先进入到客户端本地的内存缓冲里，然后把很多消息收集成一个一个的Batch，再发送到Broker。
此参数用于控制客户端缓存未发送消息的总的内存大小。当达到最大值时，producer将会阻塞后续的发送请求，直到``max.block.ms``超时后抛出异常。

**batch.size**  

为了提升吞吐量，当多条消息需要发送到同一个topic分区时，生产者会尝试合并网络请求，到达设置的batch大小时一起发送。

**linger.ms**  

控制消息发送延时。
- 0：到了时间就发出去，不管有没有到batch.size
- 大于0：延迟指定时间后再发送

**以上两个参数相互影响，如下：**
```
同时设置 batch.size 和 linger.ms，哪个条件先满足就都会将消息发送出去。
需要考虑高吞吐量与及时性的平衡。
```

**max.request.size**  

该设置将限制生产者将在单个请求中发送的batch数，以避免发送大请求。 这实际上也是最大未压缩 producerBatch 大小的上限。

**通过以下 精简的Producer发送过程 有助于理解上面的参数：**
![](https://github.com/cyfonly/kafka-read/blob/main/pictures/producerflow.png)


<h2 id="3.2">3.2 KafkaProducer()</h2>

![](https://github.com/cyfonly/kafka-read/blob/main/pictures/kafkaProducer.png)  

![](https://github.com/cyfonly/kafka-read/blob/main/pictures/ProducerClient.png)



创建 KafkaProducer 时，如果没有配置 ``client.id`` 属性，则会自动设置一个值：
``ProducerConfig.java``
```
private void maybeOverrideClientId(Map<String, Object> configs) {
    boolean userConfiguredClientId = this.originals().containsKey("client.id");
    String refinedClientId;
    if (userConfiguredClientId) {
            refinedClientId = this.getString("client.id");
    } else {
        String transactionalId = this.getString("transactional.id");
        efinedClientId = "producer-" + (transactionalId != null ? transactionalId : PRODUCER_CLIENT_ID_SEQUENCE.getAndIncrement());
    }

    configs.put("client.id", refinedClientId);
}
```
可以看到，如果在进程内创建多个 KafkaProducer，``client.id``会以 ``producer-`` 加上递增的数字做区分。但是仅限进程内，如果在相同机器上使用不同进程启动多个 kafkaProducer，会造成混淆，因为 ``client.id`` 都是 ``producer-1``。因此，  <font color='red'>强烈建议显式设置client.id</font>。

接着我们来看看kafka分区器：
``KafkaProducer.java``
```
this.partitioner = (Partitioner)config.getConfiguredInstance("partitioner.class", Partitioner.class, Collections.singletonMap("client.id", this.clientId));
```
默认使用 ``DefaultPartitioner``，也可以通过实现``Partitioner`` 接口自定义分区规则。
``DefaultPartitioner`` 的分区规则如下：
- 指定了分区key，则对key值进行hash后基于``分区总数``取余
- 未指定分区key，则采用粘性分区算法：通过一个随机数对``可用分区数``或者``分区总数``取余（具体往下看源码说明），并缓存，确保该Producer在运行期间发送消息到同一个分区

**注意：取余的基数是不同的（分区总数、可用分区数），请仔细思考效果差别，以及为什么这么设计。**

``DefaultPartitioner.java``
```
public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster, int numPartitions) {
    return keyBytes == null ? this.stickyPartitionCache.partition(topic, cluster) : Utils.toPositive(Utils.murmur2(keyBytes)) % numPartitions;
}
```
``StickyPartitionCache.java``
```
public int partition(String topic, Cluster cluster) {
    // 优先从缓存中读取分区号，保持粘性
    Integer part = (Integer)this.indexCache.get(topic);
    return part == null ? this.nextPartition(topic, cluster, -1) : part;
}

public int nextPartition(String topic, Cluster cluster, int prevPartition) {
    // 获取指定topic的分区列表
    List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
    Integer oldPart = (Integer)this.indexCache.get(topic);
    Integer newPart = oldPart;
    if (oldPart != null && oldPart != prevPartition) {
        return (Integer)this.indexCache.get(topic);
    } else {

        // 获取指定topic的可用分区列表
        List<PartitionInfo> availablePartitions = cluster.availablePartitionsForTopic(topic);
        if (availablePartitions.size() < 1) {

            // 如果当前可用分区列表为空，则取随机数对分区总数取余
            Integer random = Utils.toPositive(ThreadLocalRandom.current().nextInt());
            newPart = random % partitions.size();
        } else if (availablePartitions.size() == 1) {
            newPart = ((PartitionInfo)availablePartitions.get(0)).partition();
        } else {

            // 如果多于1个可用分区，则取随机数对可用分区数取余
            while(newPart == null || newPart.equals(oldPart)) {
                int random = Utils.toPositive(ThreadLocalRandom.current().nextInt());
                newPart = ((PartitionInfo)availablePartitions.get(random % availablePartitions.size())).partition();
            }
        }

        // 更新缓存
        if (oldPart == null) {
            this.indexCache.putIfAbsent(topic, newPart);
        } else {
            this.indexCache.replace(topic, prevPartition, newPart);
        }

        return (Integer)this.indexCache.get(topic);
    }
}
```

KafkaProducer会创建一个 RecordAccumulator，相当于客户端的缓冲队列，与 ``batch.size`` 、 ``buffer.memory`` 和 ``linger.ms`` 等参数相关。
```
this.accumulator = new RecordAccumulator(logContext, config.getInt("batch.size"), this.compressionType, lingerMs(config), retryBackoffMs, deliveryTimeoutMs, this.metrics, "producer-metrics", time, this.apiVersions, this.transactionManager, new BufferPool(this.totalMemorySize, config.getInt("batch.size"), this.metrics, time, "producer-metrics"));
```

接着，实例化Metadata，用来管理 kafka cluster 元信息。
```
this.metadata = new ProducerMetadata(retryBackoffMs, config.getLong("metadata.max.age.ms"), config.getLong("metadata.max.idle.ms"), logContext, clusterResourceListeners, Time.SYSTEM);
```


最后，启动 kafkaThread：
```
this.sender = this.newSender(logContext, kafkaClient, this.metadata);
String ioThreadName = "kafka-producer-network-thread | " + this.clientId;
this.ioThread = new KafkaThread(ioThreadName, this.sender, true);
this.ioThread.start();
```
实际的 Runnable 就是这里的 sender。继续看 sender 的 ``run()`` 方法。

![](https://github.com/cyfonly/kafka-read/blob/main/pictures/SenderRun.png)

``
Sender.java
``
```
public void run() {
    // 启动 Kafka producer I/O thread
    while(this.running) {
        try {
            this.runOnce();
        } catch (Exception var5) {
            this.log.error("Uncaught error in kafka producer I/O thread: ", var5);
        }
    }

    // 开始关闭Kafka producer I/O 线程, 发送存留的消息
     while(!this.forceClose && (this.accumulator.hasUndrained() || this.client.inFlightRequestCount() > 0 || this.hasPendingTransactionalRequests())) {
        try {
            this.runOnce();
        } catch (Exception var4) {
            this.log.error("Uncaught error in kafka producer I/O thread: ", var4);
        }
    }

    // 处理正在进行的事务
    while(!this.forceClose && this.transactionManager != null && this.transactionManager.hasOngoingTransaction()) {
        if (!this.transactionManager.isCompleting()) {
            this.log.info("Aborting incomplete transaction due to shutdown");
            this.transactionManager.beginAbort();
        }

        try {
            this.runOnce();
        } catch (Exception var3) {
            this.log.error("Uncaught error in kafka producer I/O thread: ", var3);
        }
    }

    // 强制关闭
    if (this.forceClose) {
        if (this.transactionManager != null) {
            this.log.debug("Aborting incomplete transactional requests due to forced shutdown");
            this.transactionManager.close();
        }

        this.log.debug("Aborting incomplete batches due to forced shutdown");
        this.accumulator.abortIncompleteBatches();
    }

    // 执行关闭
    try {
        this.client.close();
    } catch (Exception var2) {
        this.log.error("Failed to close network client", var2);
    }

    this.log.debug("Shutdown of Kafka producer I/O thread has completed.");
}
```
可以看到，kafka实现了优雅关闭，在关闭之前如果客户端缓冲区的还有未发送消息、或还有正在执行的事务，kafka客户端继续执行完成。  

接下来看看具体的执行方法 ``runOnce()`` ：
``Sender.java``
```
void runOnce() {
    ......
    long currentTimeMs = this.time.milliseconds();
    
    // 发送消息
    long  pollTimeout = this.sendProducerData(currentTimeMs);

    // Selector.poll()方法承担着I/O读写、建立连接等工作。
    this.client.poll(pollTimeout, currentTimeMs);
}

private long sendProducerData(long now) {
    Cluster cluster = this.metadata.fetch();

    // 获取 RecordAccumulator 中已经达到发送条件的topic分区（见下面具体说明）
    ReadyCheckResult result = this.accumulator.ready(cluster, now);
    Iterator iter;

    // 如果未找到路由信息，则触发更新metadata
    if (!result.unknownLeaderTopics.isEmpty()) {
        iter = result.unknownLeaderTopics.iterator();

        while(iter.hasNext()) {
            String topic = (String)iter.next();
            this.metadata.add(topic, now);
        }

        this.log.debug("Requesting metadata update due to unknown leader topics from the batched records: {}", result.unknownLeaderTopics);
        this.metadata.requestUpdate();
    }

    iter = result.readyNodes.iterator();
    long notReadyTimeout = 9223372036854775807L;

    // 移除在网络层面未准备好的topic分区，并计算在接下来多久时间内该topic分区都将处于未准备状态
    while(iter.hasNext()) {
        Node node = (Node)iter.next();
        if (!this.client.ready(node, now)) {
            iter.remove();
            notReadyTimeout = Math.min(notReadyTimeout, this.client.pollDelayMs(node, now));
        }
    }

    //  从已准备好的topic分区中抽取待发送Batch，按照node.id : List 来组织。（已经抽取的ProducerBatch将不能再追加消息）
    Map<Integer, List<ProducerBatch>> batches = this.accumulator.drain(cluster, result.readyNodes, this.maxRequestSize, now);

    // 将消息ProducerBatch加入InFlightBatches数据结构中。Map<TopicPartition,List<ProducerBatch>>
        this.addToInflightBatches(batches);

    // 处理已超时的ProducerBatch，通知发送消息失败
    List expiredBatches;
    Iterator var11;
    ProducerBatch expiredBatch;
    if (this.guaranteeMessageOrder) {
        Iterator var9 = batches.values().iterator();

        while(var9.hasNext()) {
            expiredBatches = (List)var9.next();
            var11 = expiredBatches.iterator();

            while(var11.hasNext()) {
                expiredBatch = (ProducerBatch)var11.next();
                this.accumulator.mutePartition(expiredBatch.topicPartition);
            }
        }
    }

    this.accumulator.resetNextBatchExpiryTime();
    List<ProducerBatch> expiredInflightBatches = this.getExpiredInflightBatches(now);
    expiredBatches = this.accumulator.expiredBatches(now);
    expiredBatches.addAll(expiredInflightBatches);
    if (!expiredBatches.isEmpty()) {
        this.log.trace("Expired {} batches in accumulator", expiredBatches.size());
    }

    var11 = expiredBatches.iterator();

    while(var11.hasNext()) {
        expiredBatch = (ProducerBatch)var11.next();
        String errorMessage = "Expiring " + expiredBatch.recordCount + " record(s) for " + expiredBatch.topicPartition + ":" + (now - expiredBatch.createdMs) + " ms has passed since batch creation";
        this.failBatch(expiredBatch, -1L, -1L, new TimeoutException(errorMessage), false);
        if (this.transactionManager != null && expiredBatch.inRetry()) {
            this.transactionManager.markSequenceUnresolved(expiredBatch);
        }
    }

     this.sensors.updateProduceRequestMetrics(batches);

    ......

    // 发送请求
    this.sendProduceRequests(batches, now);
    return pollTimeout;
}
```

针对每个 ``broker.leader.id`` 分别构建发送请求，即将一个分区的多个ProducerBatch一起封装成一个请求发送。<font color='red'>注意这里只是构建请求，最终会通过 NetworkClient.send() 方法，将该批数据设置到 NetworkClient 的待发送数据中，此时并没有触发真正的网络调用。</font>

``Sender.java``
```
private void sendProduceRequests(Map<Integer, List<ProducerBatch>> collated, long now) {
    Iterator var4 = collated.entrySet().iterator();

    while(var4.hasNext()) {
        Entry<Integer, List<ProducerBatch>> entry = (Entry)var4.next();
        this.sendProduceRequest(now, (Integer)entry.getKey(), this.acks, this.requestTimeoutMs, (List)entry.getValue());
    }
}



private void sendProduceRequest(long now, int destination, short acks, int timeout, List<ProducerBatch> batches) {
    if (!batches.isEmpty()) {
        ......

        TopicProduceDataCollection tpd = new TopicProduceDataCollection();
        Iterator var16 = batches.iterator();

        while(var16.hasNext()) {
            ......

            TopicProduceData tpData = tpd.find(tp.topic());
            if (tpData == null) {
                tpData = (new TopicProduceData()).setName(tp.topic());
                tpd.add(tpData);
            }

            tpData.partitionData().add((new PartitionProduceData()).setIndex(tp.partition()).setRecords(records));
            recordsByPartition.put(tp, batch);
        }

        ......

        org.apache.kafka.common.requests.ProduceRequest.Builder requestBuilder = ProduceRequest.forMagic(minUsedMagic, (new ProduceRequestData()).setAcks(acks).setTimeoutMs(timeout).setTransactionalId(transactionalId).setTopicData(tpd));
        RequestCompletionHandler callback = (response) -> {
            this.handleProduceResponse(response, recordsByPartition, this.time.milliseconds());
        };
        String nodeId = Integer.toString(destination);
        ClientRequest clientRequest = this.client.newClientRequest(nodeId, requestBuilder, now, acks != 0, this.requestTimeoutMs, callback);
        this.client.send(clientRequest, now);
    }
}
``` 

``NetworkClient.java``
```
private void doSend(ClientRequest clientRequest, boolean isInternalRequest, long now, AbstractRequest request) {
    String destination = clientRequest.destination();
    RequestHeader header = clientRequest.makeHeader(request.version());
    if (this.log.isDebugEnabled()) {
        this.log.debug("Sending {} request with header {} and timeout {} to node {}: {}", new Object[]{clientRequest.apiKey(), header, clientRequest.requestTimeoutMs(), destination, request});
    }

    Send send = request.toSend(header);
    NetworkClient.InFlightRequest inFlightRequest = new NetworkClient.InFlightRequest(clientRequest, header, isInternalRequest, request, send, now);
    this.inFlightRequests.add(inFlightRequest);
    this.selector.send(new NetworkSend(clientRequest.destination(), send));
}
```
``Selector.java``
```
// 它代表一个发送数据到指定的目的地（即KafkaChannel）的一个模型
public void send(NetworkSend send) {
    String connectionId = send.destinationId();
    KafkaChannel channel = this.openOrClosingChannelOrFail(connectionId);
    if (this.closingChannels.containsKey(connectionId)) {
        this.failedSends.add(connectionId);
    } else {
        try {
            channel.setSend(send);
         } catch (Exception var5) {
            channel.state(ChannelState.FAILED_SEND);
            this.failedSends.add(connectionId);
            this.close(channel, Selector.CloseMode.DISCARD_NO_NOTIFY);
         }
    }
}

// 设置send属性，然后监听SelectionKey.OP_WRITE事件。
public void setSend(NetworkSend send) {
    if (this.send != null) {
        throw new IllegalStateException("Attempt to begin a send operation with prior send operation still in progress, connection id is " + this.id);
    } else {
        this.send = send;
        this.transportLayer.addInterestOps(SelectionKey.OP_WRITE);
    }
}
```

Kafka定义的 Selector 是 Kafka 对于 java 原生的 Selector 的功能增强，用于满足 Kafka 的具体需求。核心是利用 NetworkSend、NetworkReceive 与 KafkaChannel 这些 Kafka 定义的模型，完成 I/O 读写操作。归根结底，使用 nio 的Channel 与 ByteBuffer 交互完成更底层的读写操作。


<h2 id="3.3">3.3 send()</h3>

![](https://github.com/cyfonly/kafka-read/blob/main/pictures/producerSend.png)

``KafkaProducer.java``
```
public Future<RecordMetadata> send(ProducerRecord<K, V> record, Callback callback) {
    // 遍历注册的拦截器对待发送消息执行拦截修改
    ProducerRecord<K, V> interceptedRecord = this.interceptors.onSend(record);
    return this.doSend(interceptedRecord, callback);
}

private Future<RecordMetadata> doSend(ProducerRecord<K, V> record, Callback callback) {
    TopicPartition tp = null;

    try {
        this.throwIfProducerClosed();
        long nowMs = this.time.milliseconds();

        // 首先确认该topic的metadata是可用的
        KafkaProducer.ClusterAndWaitTime clusterAndWaitTime;
        try {
            // 1、获取kafka集群metadata，如果当前请求的是新topic，或者指定的分区超过已知的分区范围，则会触发更新集群metadata
            clusterAndWaitTime = this.waitOnMetadata(record.topic(), record.partition(), nowMs, this.maxBlockTimeMs);
        } catch (KafkaException var22) {
            ......
        }

        nowMs += clusterAndWaitTime.waitedOnMetadataMs;
        long remainingWaitMs = Math.max(0L, this.maxBlockTimeMs - clusterAndWaitTime.waitedOnMetadataMs);
        Cluster cluster = clusterAndWaitTime.cluster;

        // 2、基于注册的KeySerializer对key执行序列化
        byte[] serializedKey;
         try {
            serializedKey = this.keySerializer.serialize(record.topic(), record.headers(), record.key());
        } catch (ClassCastException var21) {
            ......
        }

        // 3、基于注册的ValueSerializer对key执行序列化
        byte[] serializedValue;
        try {
            serializedValue = this.valueSerializer.serialize(record.topic(), record.headers(), record.value());
        } catch (ClassCastException var20) {
            ......
        }

        // 4、计算待发往的分区
        int partition = this.partition(record, serializedKey, serializedValue, cluster);
        tp = new TopicPartition(record.topic(), partition);
        this.setReadOnly(record.headers());

        //5、将消息追加到RecordAccumulator
        Header[] headers = record.headers().toArray();
        // 计算当前消息大小，校验消息是否过大
        int serializedSize = AbstractRecords.estimateSizeInBytesUpperBound(this.apiVersions.maxUsableProduceMagic(), this.compressionType, serializedKey, serializedValue, headers);
        this.ensureValidRecordSize(serializedSize);
        long timestamp = record.timestamp() == null ? nowMs : record.timestamp();
        if (this.log.isTraceEnabled()) {
            this.log.trace("Attempting to append record {} with callback {} to topic {} partition {}", new Object[]{record, callback, record.topic(), partition});
        }

        Callback interceptCallback = new KafkaProducer.InterceptorCallback(callback, this.interceptors, tp);
        if (this.transactionManager != null && this.transactionManager.isTransactional()) {
            this.transactionManager.failIfNotReadyForSend();
        }

        // 追加到RecordAccumulator
        RecordAppendResult result = this.accumulator.append(tp, timestamp, serializedKey, serializedValue, headers, interceptCallback, remainingWaitMs, true, nowMs);
        if (result.abortForNewBatch) {
            int prevPartition = partition;
            this.partitioner.onNewBatch(record.topic(), cluster, partition);
            partition = this.partition(record, serializedKey, serializedValue, cluster);
            tp = new TopicPartition(record.topic(), partition);
            if (this.log.isTraceEnabled()) {
                this.log.trace("Retrying append due to new batch creation for topic {} partition {}. The old partition was {}", new Object[]{record.topic(), partition, prevPartition});
            }

            interceptCallback = new KafkaProducer.InterceptorCallback(callback, this.interceptors, tp);
            result = this.accumulator.append(tp, timestamp, serializedKey, serializedValue, headers, interceptCallback, remainingWaitMs, false, nowMs);
        }

        if (this.transactionManager != null && this.transactionManager.isTransactional()) {
            this.transactionManager.maybeAddPartitionToTransaction(tp);
        }

        // 6、条件性唤醒消息发送线程（队列中不止一个RecordBatch，或者最后一个RecordBatch满了，或者有新创建的RecordBatch）
        if (result.batchIsFull || result.newBatchCreated) {
            this.log.trace("Waking up the sender since topic {} partition {} is either full or getting a new batch", record.topic(), partition);
            this.sender.wakeup();
        }

        return result.future;
    } 
    ......
}


// 获取集群metadata，如果感知到本地缓存的集群元数据信息已经过期，则通知Sender线程进行更新
private KafkaProducer.ClusterAndWaitTime waitOnMetadata(String topic, Integer partition, long nowMs, long maxWaitMs) throws InterruptedException {
    Cluster cluster = this.metadata.fetch();
    if (cluster.invalidTopics().contains(topic)) {
        throw new InvalidTopicException(topic);
    } else {

        // 添加topic到集合中，如果是新topic，则标记需要更新集群元数据信息（即把metadata中的needPartialUpdata设置未true）
        this.metadata.add(topic, nowMs);
        Integer partitionsCount = cluster.partitionCountForTopic(topic);

        // 如果参数未指定分区，或者指定的分区在当前记录的分区范围内，则返回历史集群信息
        if (partitionsCount != null && (partition == null || partition < partitionsCount)) {
            return new KafkaProducer.ClusterAndWaitTime(cluster, 0L);
        } else {
            // 否则，当前缓存的集群元数据信息可能已经过期，需要进行更新
            long remainingWaitMs = maxWaitMs;
            long elapsed = 0L;

            do {
                do {
                    if (partition != null) {
                        this.log.trace("Requesting metadata update for partition {} of topic {}.", partition, topic);
                    } else {
                        this.log.trace("Requesting metadata update for topic {}.", topic);
                    }

                    this.metadata.add(topic, nowMs + elapsed);
                    int version = this.metadata.requestUpdateForTopic(topic);

                    // 唤醒Sender线程进行元数据信息更新
                    this.sender.wakeup();
                    try {
                        //等待元数据更新完成
                        this.metadata.awaitUpdate(version, remainingWaitMs);
                    } catch (TimeoutException var15) {
                            ......
                    }

                    // 获取更新后的集群信息
                    cluster = this.metadata.fetch();
                    elapsed = this.time.milliseconds() - nowMs;
                    if (elapsed >= maxWaitMs) {
                        throw new TimeoutException(partitionsCount == null ? String.format("Topic %s not present in metadata after %d ms.", topic, maxWaitMs) : String.format("Partition %d of topic %s with partition count %d is not present in metadata after %d ms.", partition, topic, partitionsCount, maxWaitMs));
                    }

                    this.metadata.maybeThrowExceptionForTopic(topic);
                    remainingWaitMs = maxWaitMs - elapsed;

                    // 获取指定topic的分区数
                    partitionsCount = cluster.partitionCountForTopic(topic);
                } while(partitionsCount == null);
            } while(partition != null && partition >= partitionsCount);

            return new KafkaProducer.ClusterAndWaitTime(cluster, elapsed);
        }
    }
}
```
整体流程：
- 首先会获取kafka集群metadata，如果当前请求的是新topic，或者指定的分区超过已知的分区范围，则会触发更新集群metadata
- 对key和value进行序列化
- 基于实例化的Partitioner计算发往的分区
- 将消息追加到RecordAccumulator
- 最后条件性唤醒Sender执行发送过程

接下来看看将消息追加到RecordAccumulator的过程：

``RecordAccumulator.java``
```
public RecordAccumulator.RecordAppendResult append(TopicPartition tp, long timestamp, byte[] key, byte[] value, Header[] headers, Callback callback, long maxTimeToBlock, boolean abortOnNewBatch, long nowMs) throws InterruptedException {

    // 记录正在向accumulator追加消息的线程数
    this.appendsInProgress.incrementAndGet();
    ByteBuffer buffer = null;
    if (headers == null) {
        headers = Record.EMPTY_HEADERS;
    }

    RecordAccumulator.RecordAppendResult var22;
    try {

        // 获取当前topic分区对应的Deque，如果不存在则创建一个
        Deque<ProducerBatch> dq = this.getOrCreateDeque(tp);
        synchronized(dq) {
            if (this.closed) {
                throw new KafkaException("Producer closed while send in progress");
            }

            // 向Deque中的最后一个RecordBatch追加Record。如果追加失败，一般是因为该RecordBatch没有足够的空间
            RecordAccumulator.RecordAppendResult appendResult = this.tryAppend(timestamp, key, value, headers, callback, dq, nowMs);
            if (appendResult != null) {
                RecordAccumulator.RecordAppendResult var17 = appendResult;
                return var17;
            }
        }

        if (abortOnNewBatch) {
            RecordAccumulator.RecordAppendResult var31 = new RecordAccumulator.RecordAppendResult((FutureRecordMetadata)null, false, false, true);
            return var31;
        }

        byte maxUsableMagic = this.apiVersions.maxUsableProduceMagic();
        // 追加Record失败，尝试申请新的buffer
        int size = Math.max(this.batchSize, AbstractRecords.estimateSizeInBytesUpperBound(maxUsableMagic, this.compression, key, value, headers));
        this.log.trace("Allocating a new {} byte message buffer for topic {} partition {} with remaining timeout {}ms", new Object[]{size, tp.topic(), tp.partition(), maxTimeToBlock});

        // 申请新的buffer
        buffer = this.free.allocate(size, maxTimeToBlock);
        nowMs = this.time.milliseconds();
        synchronized(dq) {
            if (this.closed) {
                throw new KafkaException("Producer closed while send in progress");
            }

            // 可能有空间的RecordBatch了，所以再次尝试向Deque中的最后一个RecordBatch追加Record
            RecordAccumulator.RecordAppendResult appendResult = this.tryAppend(timestamp, key, value, headers, callback, dq, nowMs);
            if (appendResult != null) {
                // 如果追加成功则返回，同时在finally中归还之前申请的buffer
                RecordAccumulator.RecordAppendResult var33 = appendResult;
                return var33;
            }

            // 仍然追加失败，创建一个新的RecordBatch进行追加
            MemoryRecordsBuilder recordsBuilder = this.recordsBuilder(buffer, maxUsableMagic);
            ProducerBatch batch = new ProducerBatch(tp, recordsBuilder, nowMs);
            FutureRecordMetadata future = (FutureRecordMetadata)Objects.requireNonNull(batch.tryAppend(timestamp, key, value, headers, callback, nowMs));
            dq.addLast(batch);
            this.incomplete.add(batch);
            buffer = null;
            var22 = new RecordAccumulator.RecordAppendResult(future, dq.size() > 1 || batch.isFull(), true, false);
        }
    } finally {
        // 归还之前申请的buffer
        if (buffer != null) {
            this.free.deallocate(buffer);
        }

        this.appendsInProgress.decrementAndGet();
    }

    return var22;
}
```

上面多次调用 ``RecordAccumulator.tryAppend()`` 方法，来看一下：

``RecordAccumulator.java``
```
private RecordAccumulator.RecordAppendResult tryAppend(long timestamp, byte[] key, byte[] value, Header[] headers, Callback callback, Deque<ProducerBatch> deque, long nowMs) {

    // 获取deque的最后一个ProducerBatch
    ProducerBatch last = (ProducerBatch)deque.peekLast();
    if (last != null) {

        // 尝试往该Batch末尾追加数据
        FutureRecordMetadata future = last.tryAppend(timestamp, key, value, headers, callback, nowMs);
        if (future != null) {
            return new RecordAccumulator.RecordAppendResult(future, deque.size() > 1 || last.isFull(), false, false);
        }
        last.closeForRecordAppends();
    }
    return null;
}
```

``ProducerBatch.java``
```
public FutureRecordMetadata tryAppend(long timestamp, byte[] key, byte[] value, Header[] headers, Callback callback, long now) {
    if (!this.recordsBuilder.hasRoomFor(timestamp, key, value, headers)) {
        return null;
    } else {
        Long checksum = this.recordsBuilder.append(timestamp, key, value, headers);
        this.maxRecordSize = Math.max(this.maxRecordSize, AbstractRecords.estimateSizeInBytesUpperBound(this.magic(), this.recordsBuilder.compressionType(), key, value, headers));
        this.lastAppendTime = now;
        FutureRecordMetadata future = new FutureRecordMetadata(this.produceFuture, (long)this.recordCount, timestamp, checksum, key == null ? -1 : key.length, value == null ? -1 : value.length, Time.SYSTEM);
        this.thunks.add(new ProducerBatch.Thunk(callback, future));
        ++this.recordCount;
        return future;
    }
}
```

如上，追加到RecordAccumulator的流程：
- 通过 TopicPartition 在 batches 里查找是否有 Deque，如果有就返回，没有就创建一个并添加进去
- 使用内置锁加锁(synchronized)确保线程线程，调用 tryAppend() 方法尝试把消息追加到 Deque 最后一个 ProducerBatch 当中，如果失败关闭这个添加操作，成功则返回这个 ProducerBatch 是否已经满了
- 添加成功就直接返回。如果没有成功，内置锁解锁，分配一个新的 ByteBuffer
- 继续使用内置锁加锁 和第二步过程一样
- 把 TopicPartition 刚刚分配的 byteBuffer 封装成 ProducerBatch
- 把 batch 存入 Deque 的末尾
- 把 batch 存入未发送的队列里，若 sender 线程把发送后会从中移除
- 完成这一系列操作后 finally 块会释放ByteBuffer



<h2 id="3.4">3.4 事务</h2>
kafka支持事务，在 ``kafkaProducer``构造方法中就可以看到实例化了一个 transactionManager：  

```
this.transactionManager = this.configureTransactionState(config, logContext);
```

kafka事务主要应用在以下两种场景中：
- 跨主题/分区的消息原子写功能
- 先消费一个topic，处理后发到另一个topic，要求同时成功或失败


<h3 id="3.4.1">3.4.1 相关参数</h3>

在Producer中，与事务相关的参数如下：

**enable.idempotence**  

非必须，但是需要注意：
- 如果未显式设定值，则必须显式设定``transactional.id``的值，此时``enable.idempotenc``值被设置为 true
- 如果显式设定值，则值必须为 true

**transactional.id**  

事务ID

**transaction.timeout.ms**  

事务超时时间

**retry.backoff.ms**  

事务重试退避时间


<h3 id="3.4.2">3.4.2 状态机</h3>

Producer 调用 initTransactions() 方法，开始初始化事务相关的内容，比如发送 InitProducerIdRequest 请求，状态从 UNINITIALIZED 转换成 INITIALIZING：
```
synchronized TransactionalRequestResult initializeTransactions(ProducerIdAndEpoch producerIdAndEpoch) {
    boolean isEpochBump = producerIdAndEpoch != ProducerIdAndEpoch.NONE;
    return this.handleCachedTransactionRequestResult(() -> {
        if (!isEpochBump) {
             this.transitionTo(TransactionManager.State.INITIALIZING);
            this.log.info("Invoking InitProducerId for the first time in order to acquire a producer ID");
        } else {
            this.log.info("Invoking InitProducerId with current producer ID and epoch {} in order to bump the epoch", producerIdAndEpoch);
        }

        InitProducerIdRequestData requestData = (new InitProducerIdRequestData()).setTransactionalId(this.transactionalId).setTransactionTimeoutMs(this.transactionTimeoutMs).setProducerId(producerIdAndEpoch.producerId).setProducerEpoch(producerIdAndEpoch.epoch);
        TransactionManager.InitProducerIdHandler handler = new TransactionManager.InitProducerIdHandler(new Builder(requestData), isEpochBump, (SyntheticClass_1)null);
        this.enqueueRequest(handler);
         return handler.result;
    }, TransactionManager.State.INITIALIZING);
}
```
在上面的代码中也可以看到 Producer 向server端请求 ProducerId 和 Epoch 信息。

由于同一个 Producer 使用一个 transactionId，那么在 Producer 前后进行多个事务时是如何区分的呢？
这就需要用上 ProducerId 和 Epoch 信息了。这两个信息主要用于标识不同的会话，同一个会话 ProducerId 相同，但有可能有多个任期。ProducerID 仅在会话切换时改变，而 Epoch 会在每次新的事物初始化时被更新。这样，同一个 TransactionalID 就能作为跨会话的多个独立事务的标识。

<font color='red'>事务对应的事务元数据信息存储在 ZooKeeper 的特殊主题 ``__transaction_state`` 上（详见 ``Broker架构-ZooKeeper节点信息``  章节）。</font>


Producer 收到 InitProducerIdResponse 后，其状态会从 INITIALIZING 转换成 READY（对于已有事务，则是事务完成后置为 READY）：
```
public void handleResponse(AbstractResponse response) {
    InitProducerIdResponse initProducerIdResponse = (InitProducerIdResponse)response;
    Errors error = initProducerIdResponse.error();
    if (error == Errors.NONE) {
        ProducerIdAndEpoch producerIdAndEpoch = new ProducerIdAndEpoch(initProducerIdResponse.data().producerId(), initProducerIdResponse.data().producerEpoch());
        TransactionManager.this.setProducerIdAndEpoch(producerIdAndEpoch);
        TransactionManager.this.transitionTo(TransactionManager.State.READY);
        TransactionManager.this.lastError = null;
        if (this.isEpochBump) {
            TransactionManager.this.resetSequenceNumbers();
        }

        this.result.done();

        ......
```


Producer 调用 beginTransaction() 方法，开始一个事务，状态从 READY 转换成 IN_TRANSACTION：
```
public synchronized void beginTransaction() {
    this.ensureTransactional();
    this.maybeFailWithError();
    this.transitionTo(TransactionManager.State.IN_TRANSACTION);
}
```

Producer 调用 commitTransaction() 方法提交事务，状态从 IN_TRANSACTION 转换成 COMMITTING_TRANSACTION：
```
public synchronized TransactionalRequestResult beginCommit() {
    return this.handleCachedTransactionRequestResult(() -> {
        this.maybeFailWithError();
        this.transitionTo(TransactionManager.State.COMMITTING_TRANSACTION);
        return this.beginCompletingTransaction(TransactionResult.COMMIT);
    }, TransactionManager.State.COMMITTING_TRANSACTION);
}
```

Producer 调用 abortTransaction() 方法取消事务，状态从 IN_TRANSACTION 转换成 ABORTING_TRANSACTION：
```
public synchronized TransactionalRequestResult beginAbort() {
    return this.handleCachedTransactionRequestResult(() -> {
        if (this.currentState != TransactionManager.State.ABORTABLE_ERROR) {
            this.maybeFailWithError();
        }

        this.transitionTo(TransactionManager.State.ABORTING_TRANSACTION);
        this.newPartitionsInTransaction.clear();
        return this.beginCompletingTransaction(TransactionResult.ABORT);
    }, TransactionManager.State.ABORTING_TRANSACTION);
}
```

状态流转如下图所示：  

![](https://github.com/cyfonly/kafka-read/blob/main/pictures/txnstatus.png)

