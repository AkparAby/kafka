### kafka 安装入门实践

#### Kafka 是一个 高吞吐、可持久化、分布式的消息队列系统，主要用于：

* 异步解耦（服务之间不直接调用）

* 削峰填谷（缓冲流量）

* 事件驱动架构

* 日志采集与流式计算

## Introduction(官网说的)
Apache Kafka是 一个分布式流处理平台。

流处理平台有以下三种特性:

1. 可以让你发布和订阅流式的记录。这一方面与消息队列或者企业消息系统类似。
2. 可以储存流式的记录，并且有较好的容错性。
3. 可以在流式记录产生时就进行处理。


Kafka可以用于两大类别的应用:

1. 构造实时流数据管道，它可以在系统或应用之间可靠地获取数据。 (相当于message queue)
2. 构建实时流式应用程序，对这些流数据进行转换或者影响。 (就是流处理，通过kafka stream topic和topic之间内部进行变化)

一些概念:

* Kafka作为一个集群，运行在一台或者多台服务器上.
* Kafka 通过 topic 对存储的流数据进行分类。
* 每条记录中包含一个key，一个value和一个timestamp（时间戳）。
* 在Kafka中，客户端和服务器使用```TCP协议```。

Kafka有四个核心的API:

* The Producer API 允许一个应用程序发布一串流式的数据到一个或者多个Kafka topic。
* The Consumer API 允许一个应用程序订阅一个或多个 topic ，并且对发布给他们的流式数据进行处理。
* The Streams API 允许一个应用程序作为一个流处理器，消费一个或者多个topic产生的输入流，然后生产一个输出流到一个或多个topic中去，在输入输出流中进行有效的转换。
* The Connector API 允许构建并运行可重用的生产者或者消费者，将Kafka topics连接到已存在的应用程序或者数据系统。比如，连接到一个关系型数据库，捕捉表（table）的所有变更内容。

## 核心概念（举例，我理解的）
### 1. Topic（主题）

#### Kafka 中的“消息分类”机制。

就像邮箱的文件夹、MySQL 的表名、Log 的分类，所有消息都是按 Topic 分类发送和接收的。

举例：<br>
有一个订单系统，可以设置多个 topic：

* order_created：下单成功事件

* order_paid：支付完成事件

* order_canceled：订单取消事件

### 2. Partition（分区）
#### 一个 Topic 可以分成多个 Partition（逻辑分片），消息会被写入不同 Partition，用来实现高吞吐和并发消费。

特性：
* 每个 Partition 内的消息是有序的

* 多个 Partition 可以被多个消费者并发消费，提升性能

* Partition 决定了消息的并行性和消费能力上限

举例：<br>
给 order_created topic 设置了 3 个 Partition，Kafka 会根据 key（如用户ID）决定把消息路由到哪一个 Partition。

### 3. Producer（生产者）
#### 程序中负责发送消息到 Kafka 的部分。

可以理解成  “谁发消息、发什么主题”  。

举例：<br>
当用户在系统中成功下单，Java 后端代码会调用：

``` java
kafkaTemplate.send("order_created", orderId, orderJson);
```
这就是扮演生产者角色的代码，主动往 order_created 主题发消息。

### 4. Consumer（消费者）
#### 负责从 Kafka 的 Topic 中接收消息并处理的部分。

可以理解成“谁监听消息、怎么处理” 。

举例：<br>
假如有另一个服务是发优惠券的，用来监听用户下单成功事件，逻辑如下：

```java
@KafkaListener(topics = "order_created", groupId = "coupon_service")
public void onMessage(String orderJson) {
    // 解析订单，发优惠券
    System.out.println("用户下单成功，开始发优惠券！");
}
```
这就是“消费者”代码。