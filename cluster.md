# 聊聊kafka-1：集群部署
* [一、集群部署](#1)
    * [1.1 下载安装](#1.1)
    * [1.2 核心配置](#1.2)
    * [1.3 运维工具](#1.3)


```
基于kafka-2.8.0
```


<h1 id="1">一、集群部署</h1>
<h2 id="1.1">1.1 下载安装</h2>  

首先从kafka官网下载安装文件，下载地址：[http://kafka.apache.org/downloads](http://kafka.apache.org/downloads)（<font color='red'>注意不要下载带 src 的源码版本</font>）

因为kafka依赖ZooKeeper，所以还需要下载ZooKeeper：[https://mirrors.tuna.tsinghua.edu.cn/apache/zookeeper/](https://mirrors.tuna.tsinghua.edu.cn/apache/zookeeper/)（<font color='red'>注意下载带 bin 的版本</font>）

对于kafka，选择三台主机进行部署，本文基于以下设定进行说明：
- 主机： xx.xx.xx.001、xx.xx.xx.002、xx.xx.xx.003 

后台启动kafka：
```
cd $KAFKA_HOME/bin
./kafka-server-start.sh -daemon ../config/server.properties
```

<h2 id="1.2">1.2 核心配置</h2>  

分别对三个kafka实例修改配置文件 ``/root/kafka/config//server.properties`` ，以其中一个为例。
 
**broker.id** 

必须设置的参数，且实例之间的数值必须是不同的。

-------------------------------- 系统设置 --------------------------------

**listeners / advertised.listeners**  

hostname、port都会广播给producer、consumer。
如果你没有配置了这个属性的话，则使用listeners的值。
如果listeners的值也没有配置的话，则使用 ``java.net.InetAddress,getCanonicalHostName()`` 返回值（这里也就是返回``localhost``了），<font color='red'>所以一定要显式修改成 ip:port</font>。

advertised_listeners 监听器会注册在 ZooKeeper 中。
当我们对 ``172.17.0.10:9092`` 请求建立连接，kafka 服务器会通过 ZooKeeper 中注册的监听器，找到 INSIDE 监听器，然后通过 listeners 中找到对应的 通讯 ip 和 端口；
同理，当我们对 ``<公网 ip>:端口`` 请求建立连接，kafka 服务器会通过 ZooKeeper 中注册的监听器，找到 OUTSIDE 监听器，然后通过 listeners 中找到对应的 通讯 ip 和 端口 172.17.0.10:9094；

**总结：advertised.listeners 是对外暴露的服务端口，真正建立连接用的是 listeners。**

示例：
```
listeners=INSIDE://172.17.0.10:9092,OUTSIDE://<公网 ip>:端口
advertised.listeners=INSIDE://172.17.0.10:9092,OUTSIDE://<公网 ip>:端口
listener.security.protocol.map=INSIDE:SASL_PLAINTEXT,OUTSIDE:SASL_PLAINTEXT
inter.broker.listener.name=INSIDE
```

**num.network.threads**

Broker接收/响应网络请求的线程数

**num.io.threads**

broker处理请求（包括磁盘I/O）的线程

**socket.send.buffer.bytes**

socket的发送缓冲区，socket的调优参数SO_SNDBUFF

**socket.receive.buffer.bytes**

socket的接收缓冲区，socket的调优参数SO_RCVBUFF

-------------------------------- 数据文件设置 --------------------------------

**log.dir**

kafka数据文件的存放地址，注意不要与日志文件放在一起

**num.partitions**

topic分区数

**log.flush.interval.messages / log.flush.interval.ms**

log文件``sync``到磁盘之前累积的消息条数 / 时间间隔。
因为磁盘IO操作是一个慢操作，但又是一个“数据可靠性”的必要手段，所以此参数的设置，需要在“数据可靠性”与“性能”之间做必要的权衡。如果此值过大,将会导致每次``fsync``的时间较长（IO阻塞）；如果此值过小，将会导致``fsync``的次数较多，这也意味着整体的client请求有一定的延迟。

**PS：物理server故障，将会导致没有fsync的消息丢失。**

**log.retention.hours**

数据文件保留时间，超过这个时间文件将被删除，Consumer将无法再消费到。

**log.retention.bytes**

基于大小的日志保留策略，作用在partition上，当partition大小超过这个值得时候，会将segment从日志文件中删除直到小于这个值

**log.segment.bytes**

topic的分区是以一堆segment文件存储的，这个控制每个segment的大小。


-------------------------------- zookeeper设置 --------------------------------

**zookeeper.connect**

ZooKeeper集群地址，如：xx.xx.xx.001:2181,xx.xx.xx.002:2181,xx.xx.xx.001:2181。


<h2 id="1.3">1.3 运维工具</h2>

**查看topic列表**

```
cd $KAFKA_HOME/bin
./kafka-topics.sh  --zookeeper 10.177.114.203:2181 --list
```
![](https://github.com/cyfonly/kafka-read/blob/main/pictures/topiclist.png)


**查看topic信息**
```
cd $KAFKA_HOME/bin
./kafka-topics.sh  --zookeeper 10.177.114.203:2181 --topic mq-kafka-demo-1 --describe
```
![](https://github.com/cyfonly/kafka-read/blob/main/pictures/topicdescribe.png)

解释：
- ReplicationFactor：kafka分区副本数，当值为3时，表示一共有3份数据（其中2个为副本），如果此时有3个broker，则每个broker上都有3个分区的1份数据，如下：
```
borker0 partition0 partition1 partition2
borker1 partition1 partition2 partition0
borker2 partition2 partition0 partition1
```
- Leader：该分区负责读写的节点broker.id
- Replicas：该分区所有副本所在的节点borker.id，如果有多个，则为 ```0，1，2```
- Isr：该分区已同步的节点broker.id集合，这个集合中的所有节点都是存活状态，并且跟Leader同步


**查看当前正在消费的consumer列表**

```
cd $KAFKA_HOME/bin
./kafka-consumer-groups.sh --bootstrap-server 10.177.114.203:9092 --list
```
![](https://github.com/cyfonly/kafka-read/blob/main/pictures/consumerlist.png)


**查看consumer信息**

```
cd $KAFKA_HOME/bin
./kafka-consumer-groups.sh --bootstrap-server 10.177.114.203:9092 --describe --group group-1
```
![](https://github.com/cyfonly/kafka-read/blob/main/pictures/consumerdescribe.png)

解释：
- current-offset：consumer group 最后一次提交的offset
- log-end-offser：最后一次提交的生产消息offset
- lag：当前未提交消费的offset数


**查看消费组成员**

```
cd $KAFKA_HOME/bin
./kafka-consumer-groups.sh --bootstrap-server 10.177.114.203:9092 --describe --group group-1 --members
```
![](https://github.com/cyfonly/kafka-read/blob/main/pictures/groupmember.png)
