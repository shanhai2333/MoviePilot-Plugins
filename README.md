MoviePilot-Plugins 
=============
----------------------
MoviePilot三方插件市场：https://github.com/shanhai2333/MoviePilot-Plugins
## 插件新增 
1. pushplus [根据cheng大佬的插件修改](https://github.com/cheng/MoviePilot-Plugins)
2. ani-strm增强 [根据honue大佬的ani插件修改](https://github.com/honue/MoviePilot-Plugins)
3. 路径关键字重命名
4. QB速度调度
5. QB流量统计
6. 自定义媒体扩展名

## 版本适配

| MoviePilot 版本 | 插件目录 | 市场索引 |
|---|---|---|
| V2 | `plugins/`、`plugins.v2/` | `package.json`、`package.v2.json` |
| V3 | `plugins.v3/` | `package.v3.json` |

V3 的插件 API 迁移到了 `app.sdk.*`，`_PluginBase` 由 `app.sdk.plugin` 提供，
下载器配置改为读取 `SystemConfigKey.Downloaders`，通知类型 `NotificationType` 改为 `MessageType`。
V3 版插件同时兼容 V2（基类导入带 `try/except ModuleNotFoundError` 回退）。

