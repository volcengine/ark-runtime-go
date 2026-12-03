# 沙箱到期回收策略

创建时通过 `ExpirationPolicy` 选择业务 TTL 到期后的动作。省略或 `pause` 默认暂停并保留文件；`delete` 删除实例及共享文件，无法恢复。该字段创建后不可修改。旧客户端省略字段保持原有行为。

```go
request := &sandboxinstance.CreateSandboxInstanceRequest{
    Name: "idle-cleanup",
    EnvironmentID: sandboxinstance.NewOptString("env-example"),
    TTLSeconds: sandboxinstance.NewOptInt64(3600),
    ExpirationPolicy: sandboxinstance.NewOptExpirationPolicy(sandboxinstance.ExpirationPolicyDelete),
}
```

`TTLSeconds` 沿用连续空闲阈值；底层物理安全窗口仍暂停保护，不提前删除。实例 GET/List/Create 和快照恢复返回均支持读取 `ExpirationPolicy`；旧服务响应缺少字段时 optional 包装保持未设置。
