# supercode-infra-websocket

本文档介绍如何使用WebSocket与`infra-websocket`服务进行通信。WebSocket是一种基于TCP的通信协议，提供了全双工、实时的双向通信能力。与HTTP不同，WebSocket允许服务器主动向客户端推送消息，而不需要客户端明确地发送请求。



### 架构及流程设计

![Architecture](./doc/supercode-infra-websocket.drawio.png)





## 建立连接&订阅

#### 单订阅

> ws[s]://host:port/**ws**/[streamName]

是指连接建立后一次只能订阅一个stream流，在建立连接时单订阅通过 ***/ws/[streamName]*** 的path进行。可通过**查看属性**接口的返回值combined查看，`fasle` 表示单订阅。

#### private订阅

> ws[s]://host:port/**private**

是指私有订阅，需要提前登录获取token,建立连接时,设置token到header **x-token**,单个用户只能同时存在一个client订阅, 连接后可以发起subscribe请求进行订阅其它channel。



#### 组合订阅

> ws[s]://host:port/**stream**[?streams=<streamName1>/<streamName2>/<streamName3>]

是指一次连接建立后可以订阅多个stream流，组合订阅通过 ***/stream[?streams=streamName1/streamName2/....]*** 的path进行。可通过**查看属性**接口返回值combined查看，true 表示组合订阅。

在数据返回方面，单订阅会将当前订阅频道的数据流（raw data）直接返回给客户端，组合订阅会将数据按以下格式进行包装和发送。需要订阅客户端根据自己订阅的方式自行进行数据处理。

```json
组合订阅返回数据流格式
{
	"stream": "streamName",
	"data": "raw data"
}
```

**注意：**

1. ~~每个链接有效期不超过24小时~~，请妥善处理断线重连。
2. 每3分钟，服务端会发送ping帧，客户端应当在10分钟内回复pong帧，否则服务端会主动断开链接。(允许客户端发送不成对的 pong 帧，即客户端可以以高于10分钟每次的频率发送 pong 帧保持链接)
3. stream名称:8到64个字符的字符串，其中字符可以是字母数字字符（a-z，A-Z，0-9），也可以是特殊字符（@，!，-）



#### 订阅

```json
# 订阅请求数据格式
{
	"method": "string",
	"params": ["string"],
	"id": long
}
```

| **参数** | **描述**                                   |
| -------- | ------------------------------------------ |
| method   | 固定参数 ***SUBSCRIBE***                   |
| params   | 数据流名称列表，校验格式 *^[\w@!-]{8,64}$* |
| id       | 无符号整数，作为往来信息的唯一标识         |

```json
# 数据返回格式
{
    "id": long
}
```

不管是单订阅还是组合订阅模式，都可以在建立连接后继续发送需要订阅的频道。

需要注意的是，*如果以单订阅方式创的建连接只能订阅一个频道，如果继续发送订阅请求，将继续以单订阅的模式返回数据，用户可以通过**设置属性**模块将当前连接升级为组合订阅模式。*如果以组合订阅方式创建的连接最多只能订阅200个频道，超出后服务端将会断开连接。



#### 订阅列表

用户可根据此接口查询当前连接已经订阅的频道信息

```json
查询已订阅频道请求数据格式
{
	"method": "string",
	"id": long
}
```

| **参数** | **描述**                           |
| -------- | ---------------------------------- |
| method   | 固定参数 ***LIST_SUBSCRIPTIONS***  |
| id       | 无符号整数，作为往来信息的唯一标识 |

```json
# 数据返回格式
{
    "id": long,
    "result": ["string","string"]
}
```





#### 取消订阅

```json
# 取消订阅请求数据格式
{
	"method": "string",
	"params": ["string"],
	"id": long
}
```

| **参数** | **描述**                                   |
| -------- | ------------------------------------------ |
| method   | 固定参数 ***UNSUBSCRIBE***                 |
| params   | 数据流名称列表，校验格式 *^[\w@!-]{8,64}$* |
| id       | 无符号整数，作为往来信息的唯一标识         |

```json
# 数据返回格式
{
    "id": long
}
```





#### 查看属性

当前仅支持 ***combined*** 属性的查看

```json
属性查看请求数据格式
{
	"method": "GET_PROPERTY",
	"params": ["combined"],
	"id": long
}
```

| **参数** | **描述**                                 |
| -------- | ---------------------------------------- |
| method   | 固定参数 ***GET_PROPERTY***              |
| params   | 属性列表，当前仅支持 combined 属性的查看 |
| id       | 无符号整数，作为往来信息的唯一标识       |

```json
# 数据返回格式
{
    "id": long,
    "result": bool
}
```



#### 设置属性

当前，唯一可以设置的属性是设置是否启用组合信息流模式 ***combined***。

当使用`/ws/`("单订阅模式")进行连接时，combined属性默认设置为false，使用 `/stream/`进行连接时combined属性模式设置为true。可以通过**查看属性**接口查看当前连接的属性。

```json
# 设置订阅属性请求数据格式
{
    "method": "SET_PROPERTY",
    "params": [
        "combined",
        bool
    ],
    "id": long
}
```

| **参数** | **描述**                                                     |
| -------- | ------------------------------------------------------------ |
| method   | 固定参数 ***SET_PROPERTY***                                  |
| params   | 固定两个参数，第一个参数当前仅支持 combined，第二个参数布尔值 |
| id       | 无符号整数，作为往来信息的唯一标识                           |

```json
# 数据返回格式
{
    "id": long
}
```





## 数据发送方

websocket服务通过监听kafak topic消息，进行消息格式的简单转换封装发送给监听相应channel或用户的client。

```java
@Data
public class PushMessageRequest {
    /**
     * 事件类型
     * SESSION: 按用户的方式推送
     * CHANNEL: 按渠道的方式推送
     */
    private PushMessageType eventType;
    /**
     * 目标ID
     */
    private String wssTargetId;
    /**
     * 推送详细内容
     */
    private String detail;
}
```

**eventType：**

推送事件类型，目前只有[1,2]两种类型。

1. 按照用户的方式进行推送【1】，比如当前消息属于特定用户可以接受到的推送，可以选择这种模式。
2. 按照渠道的方式进行推送【2】，一种类型的订阅就属于一个渠道，比如： `btcusdt@depth`、`btcusdt@aggTrade`等。



**wssTargetId：**

推送的目标ID，如果按用户模式进行推送，这里的目标ID就是用户的ID。如果按照渠道进行推送，这里就是渠道代码如 `btcusdt@depth`、`btcusdt@aggTrade`等。

 

**detail：**

推送给client的具体内容，这里需要推送方和接收方共同指定内容格式。

一般来说，单订阅的模式会将该信息直接推送给client。

combine模式会将数据按照`{"stream": "streamName","data": "raw data"}`的格式包装后推送给client。





## 错误信息

| **Code** | **Msg**                                                      | **Desc**                                         |
| -------- | ------------------------------------------------------------ | ------------------------------------------------ |
| 0        | Unknown property                                             | `SET_PROPERTY` 或 `GET_PROPERTY`中应用的参数无效 |
| 1        | Invalid value type: expected Boolean                         | 仅接受`true`或 `false`                           |
| 1        | Invalid value type: expected String                          | 仅接受`string`                                   |
| 2        | Invalid request: property name must be a string              | 提供的属性名无效                                 |
| 2        | Invalid request: request ID must be an unsigned integer      | 参数`id`未提供或`id`值是无效类型                 |
| 2        | Invalid request: unknown method, expected one of SUBSCRIBE, UNSUBSCRIBE, LIST_SUBSCRIPTIONS, SET_PROPERTY, GET_PROPERTY | 错字提醒，或提供的值不是预期类型                 |
| 2        | Invalid request: invalid number of parameters                | 参数数值类型无效                                 |
| 2        | Invalid request: missing field method                        | 数据未提供`method`                               |
| 3        | Invalid json                                                 | Json语法错误                                     |




