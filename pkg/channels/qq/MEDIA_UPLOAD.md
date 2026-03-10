# QQ Channel Media Upload

QQ channel 现在支持上传文件、图片和视频，包括 URL 和本地文件两种方式。

## 功能特性

### 支持的媒体类型
- **图片** (image): FileType=1
- **视频** (video): FileType=2
- **音频** (audio): FileType=3
- **文件** (file): FileType=4

### 上传方式

#### 1. URL 上传
直接使用 HTTP/HTTPS URL 上传媒体文件：

```go
msg := bus.OutboundMediaMessage{
    ChatID: "user_open_id",
    Parts: []bus.MediaPart{
        {
            Type: "image",
            Ref:  "https://example.com/image.jpg",
        },
    },
}
channel.SendMedia(ctx, msg)
```

#### 2. 本地文件上传
通过 base64 编码上传本地文件（最大 5MB）：

```go
msg := bus.OutboundMediaMessage{
    ChatID: "user_open_id",
    Parts: []bus.MediaPart{
        {
            Type: "image",
            Ref:  "/path/to/local/image.jpg",
        },
    },
}
channel.SendMedia(ctx, msg)
```

## 实现细节

### 两步上传流程

1. **上传媒体获取 file_info**
   - URL 方式: 使用 `RichMediaMessage` API (SrvSendMsg=false)
   - 本地文件: 使用 base64 编码通过 `/files` API 上传

2. **发送富媒体消息**
   - 使用获取的 `file_info` 发送 MsgType=7 的消息

### API 端点

- C2C 上传: `POST /v2/users/{user_id}/files`
- C2C 发送: `POST /v2/users/{user_id}/messages`
- 群组上传: `POST /v2/groups/{group_id}/files`
- 群组发送: `POST /v2/groups/{group_id}/messages`

### 文件大小限制

- **URL 上传**: 由 QQ 服务器限制（通常 20MB）
- **Base64 上传**: 5MB（编码后约 6.65MB）

### 文件名规范化

本地文件上传时，文件名会自动规范化：
- Unicode NFC 标准化（macOS NFD → NFC）
- 移除 ASCII 控制字符
- URI 解码 percent-encoded 文件名
- 去除首尾空白

## 示例代码

### 发送图片

```go
// URL 图片
channel.SendMedia(ctx, bus.OutboundMediaMessage{
    ChatID: chatID,
    Parts: []bus.MediaPart{
        {Type: "image", Ref: "https://example.com/photo.jpg"},
    },
})

// 本地图片
channel.SendMedia(ctx, bus.OutboundMediaMessage{
    ChatID: chatID,
    Parts: []bus.MediaPart{
        {Type: "image", Ref: "/Users/marco/Pictures/photo.jpg"},
    },
})
```

### 发送视频

```go
// URL 视频
channel.SendMedia(ctx, bus.OutboundMediaMessage{
    ChatID: chatID,
    Parts: []bus.MediaPart{
        {Type: "video", Ref: "https://example.com/video.mp4"},
    },
})

// 本地视频
channel.SendMedia(ctx, bus.OutboundMediaMessage{
    ChatID: chatID,
    Parts: []bus.MediaPart{
        {Type: "video", Ref: "/Users/marco/Videos/demo.mp4"},
    },
})
```

### 发送文件

```go
// 本地文件（会保留文件名）
channel.SendMedia(ctx, bus.OutboundMediaMessage{
    ChatID: chatID,
    Parts: []bus.MediaPart{
        {Type: "file", Ref: "/Users/marco/Documents/report.pdf"},
    },
})
```

### 批量发送

```go
channel.SendMedia(ctx, bus.OutboundMediaMessage{
    ChatID: chatID,
    Parts: []bus.MediaPart{
        {Type: "image", Ref: "https://example.com/image1.jpg"},
        {Type: "image", Ref: "/path/to/image2.jpg"},
        {Type: "video", Ref: "https://example.com/video.mp4"},
    },
})
```

## 错误处理

- 文件不存在: 跳过并记录错误日志
- 文件过大: 跳过并记录错误（>5MB for base64）
- 上传失败: 返回 `channels.ErrTemporary`
- 网络错误: 返回 `channels.ErrTemporary`

## 注意事项

1. **群消息 URL 处理**: 群消息中的 URL 会自动转换���名中的点为全角句号（。）以避免 QQ 黑名单
2. **被动回复**: 使用最后接收消息的 `msg_id` 作为被动回复上下文
3. **消息序号**: 多条回复使用递增的 `msg_seq` 保证顺序
4. **音频格式**: 音频仅支持 silk 格式
5. **并发安全**: 所有方法都是并发安全的

## 参考

实现参考了 [gogogodoge/qqbot](https://github.com/GoGoGoDoge/qqbot) 的媒体上传功能。
