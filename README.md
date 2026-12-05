# Amoo Gateway

![Amoo Gateway · STEPX Neo × Magpie](assets/amoo-gateway-banner.jpg)

在 Mac 上通过 Magpie 调用 STEPX Neo 手机里的原生 Amoo。一个实测场景是从电脑询问手机电量，Amoo 在真机读取电量后，把答案沿原路返回。

```mermaid
flowchart LR
    subgraph Desktop["电脑"]
        Client["桌面客户端"] <-->|OpenAI 兼容请求| Magpie["Magpie"]
        Magpie <-->|自定义供应商| Gateway["Amoo Gateway"]
    end
    subgraph Phone["STEPX Neo"]
        Amoo["原生 Amoo"] <-->|手机能力调用| Battery["读取电量"]
    end
    Gateway <-->|已授权的 ADB 连接| Amoo
```

## 我们怎么做到的

最早做 STEPX Use，是想让 Amoo 借 Android Bridge 操作手机 App。真机验证了手动开启一次会话后，Amoo 能连续派发测试指令并读回执行回执。到了闲鱼实操，Bridge 能读取无障碍节点，但没完成搜索控件定位。那条线交付了测试 APK，真实搜索和停止行为仍待验收。

后来我们换了调用方向，研究了手机上原生 Amoo 的 AgentBus 接口。通过已授权的 ADB 连接，Python 网关把桌面请求映射到 Amoo 会话，等待回复后封装成 OpenAI 兼容响应。Magpie 通过自定义供应商接入，负责转发与计量，无需改代码。

2026-11-24 的真机测试覆盖了普通对话、同会话多轮记忆、手机电量读取和 Magpie 端到端调用。普通接口对话约 3 秒，读取电量约 10 秒。这些数字来自当时的单机验证。

## 本地运行

准备 Python 3.9+ 和 Android Platform Tools。手机上的 Amoo 需已登录并在线。用 USB 连接自己的 STEPX Neo，开启 USB 调试，在手机上授权这台电脑。

```sh
adb devices
python3 amoo_gateway.py --selftest
export AMOO_GATEWAY_TOKEN="$(openssl rand -hex 24)"
python3 amoo_gateway.py
```

运行在 `127.0.0.1:18800`。在 Magpie 添加 OpenAI 兼容自定义供应商，供应商名填 `amoo`，Base URL 填 `http://127.0.0.1:18800/v1`，API Key 填本次生成的网关令牌，模型填 `amoo`。保存后选择 `amoo/amoo`，发送「请告诉我这台手机当前的电量」。

## 已知限制

- 调用使用手机账号的 Amoo 额度。手机断线或云连接不可用时，请求会失败。
- 支持文本对话和 Amoo 自身已有能力。桌面客户端传入的 OpenAI function calling 工具未接入。
- 流式响应在 Amoo 完成任务后分段发送。系统升级后，先用自检确认协议仍然兼容。
- 这是独立实验项目。公开仓库只包含网关脚本和说明。
